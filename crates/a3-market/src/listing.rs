//! Steam Community Market listing, single-shot orderbook pricing, and exact 2FA confirmation
//! for Traymon World (AppID 5045040).
//!
//! Safety invariants:
//! - `read_order_book` is invoked as a single-shot check immediately before `submit_sell_item`.
//! - Dynamic wallet currency/step/fee verification; never mixes currencies; `sellitem` strictly
//!   sends seller net proceeds (`seller_fen`).
//! - Never retries `sellitem` or `ajaxop` on unknown/timeout/remote-429 outcomes.
//! - 2FA confirmation ONLY approves the unique entry where `type == 3 && creator_id == listing_id`.
//! - All community + Steam Web API (`ITwoFactorService/QueryTime`) calls route exclusively over
//!   the account's bound `ProxySpec` and `SteamRequestGate`.

use std::time::Duration;

use a3_proxy::{AccountHttpClient, ProxySpec};
use base64::Engine as _;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};
use thiserror::Error;
use url::{form_urlencoded, Url};

use crate::community::{
    community_request, community_request_with_session, is_non_empty_digits, is_valid_steam_id_17,
    val_i64, CommunityError, CommunitySessionKind, SteamMarketListingRecord, SteamRequestGate,
    SteamWalletProfile, COMMUNITY_USER_AGENT,
};
use crate::{is_supported_market_app_id, A3_STEAM_APP_ID};

type HmacSha1 = Hmac<Sha1>;

pub const STEAM_WEB_API_ORIGIN: &str = "https://api.steampowered.com";
pub const ORDERBOOK_MAX_AGE_MS: i64 = 300_000;
pub const ORDERBOOK_MAX_FUTURE_SKEW_MS: i64 = 5_000;
pub const MARKET_CONFIRMATION_TYPE_LISTING: i64 = 3;

#[derive(Debug, Error)]
pub enum ListingError {
    #[error("MARKET_WALLET_UNVERIFIED: {0}")]
    WalletUnverified(String),
    #[error("MARKET_FEE_UNVERIFIED: {0}")]
    FeeUnverified(String),
    #[error("MARKET_CURRENCY_MISMATCH: {0}")]
    CurrencyMismatch(String),
    #[error("MARKET_MINIMUM_PRICE: 售价低于 Steam 最低挂单金额")]
    BelowMinimumPrice,
    #[error("MARKET_MAXIMUM_PRICE: 售价超过 Steam 市场上限")]
    AboveMaximumPrice,
    #[error("ORDERBOOK_QUOTE_INVALID: {0}")]
    InvalidQuote(String),
    #[error("MARKET_PRICE_BELOW_FLOOR: 目标买家价 {buyer_fen} 低于保护底价 {floor_fen}")]
    BelowFloor { buyer_fen: i64, floor_fen: i64 },
    #[error("MARKET_CONFIRMATION_INVALID: {0}")]
    InvalidConfirmation(String),
    #[error("MARKET_COMMUNITY_ERROR: {0}")]
    Community(#[from] CommunityError),
}

pub type ListingResult<T> = std::result::Result<T, ListingError>;

/// Parses comma-separated `currency_id=min_buyer_minor` rules (e.g. `"1=5,8=300,23=35"`).
/// Validates Steam currency IDs (`1..=47`), positive bounded minor units (`1..=10_000_000`),
/// and rejects duplicate currency entries (fail-closed).
pub fn parse_currency_min_floors(raw: &str) -> std::result::Result<std::collections::BTreeMap<i64, i64>, String> {
    let mut out = std::collections::BTreeMap::new();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(out);
    }
    for part in trimmed.split(',') {
        let entry = part.trim();
        if entry.is_empty() {
            return Err(format!("invalid empty entry in currency_min_floors {raw:?}"));
        }
        let (cur_raw, floor_raw) = entry.split_once('=').ok_or_else(|| {
            format!("invalid currency_min_floor entry {entry:?}: expected <currency_id>=<min_buyer_minor>")
        })?;
        let parsed_cur = cur_raw
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|id| (1..=47).contains(id))
            .ok_or_else(|| {
                format!("invalid currency_id {cur_raw:?} in currency_min_floors (expected 1..=47)")
            })?;
        let floor = floor_raw.trim().parse::<i64>().map_err(|_| {
            format!("invalid min_buyer_minor {floor_raw:?} for currency {parsed_cur}")
        })?;
        if !(1..=10_000_000).contains(&floor) {
            return Err(format!(
                "min_buyer_minor {floor} for currency {parsed_cur} out of bounds (1..=10000000)"
            ));
        }
        if out.insert(parsed_cur, floor).is_some() {
            return Err(format!(
                "duplicate currency_id {parsed_cur} in currency_min_floors"
            ));
        }
    }
    Ok(out)
}

/// Computes the Steam-minimum valid buyer price in minor units for `wallet`.
pub fn wallet_min_valid_buyer_minor(wallet: &VerifiedListingWallet) -> i64 {
    let min_valid = wallet
        .market_minimum
        .saturating_add(if wallet.steam_fee_percent > 0.0 {
            wallet.market_minimum
        } else {
            0
        })
        .saturating_add(if wallet.publisher_fee_percent > 0.0 {
            wallet.market_minimum
        } else {
            0
        });
    min_valid.max(1)
}

/// Resolves the effective minimum buyer floor (in the wallet's exact currency minor units):
/// 1. If `expected_currency` is set and disagrees with `wallet.currency`, fails closed.
/// 2. If `explicit_floors` contains `wallet.currency`, uses that exact floor.
/// 3. Otherwise, if `require_explicit_currency_floor` is true (multi-account batch mode),
///    fails closed with `UNCONFIGURED_CURRENCY_FLOOR` so a USD/CNY integer can NEVER be applied
///    to a JPY/RUB/KRW wallet by mistake.
/// 4. Otherwise falls back to `single_account_floor` (single-account manual mode), always bounded
///    above `wallet_min_valid_buyer_minor(wallet)` and rounded up to `wallet.currency_increment`.
pub fn resolve_effective_min_buyer_minor(
    wallet: &VerifiedListingWallet,
    explicit_floors: &std::collections::BTreeMap<i64, i64>,
    single_account_floor: Option<i64>,
    expected_currency: Option<i64>,
    require_explicit_currency_floor: bool,
) -> ListingResult<i64> {
    if let Some(exp) = expected_currency {
        let norm = currency_id(exp).ok_or_else(|| {
            ListingError::CurrencyMismatch(format!("expected_currency {exp} 无效"))
        })?;
        if norm != wallet.currency {
            return Err(ListingError::CurrencyMismatch(format!(
                "WALLET_CURRENCY_MISMATCH: 期望钱包币种 {norm}，实际账号币种 {}",
                wallet.currency
            )));
        }
    }

    let raw_floor = if let Some(&f) = explicit_floors.get(&wallet.currency) {
        f
    } else if require_explicit_currency_floor {
        return Err(ListingError::CurrencyMismatch(format!(
            "UNCONFIGURED_CURRENCY_FLOOR: 钱包币种 {} 未配置保护底价，拒绝跨币种自动挂单（请通过 --currency-min-floor {}=<minor> 显式配置）",
            wallet.currency, wallet.currency
        )));
    } else {
        single_account_floor.ok_or_else(|| {
            ListingError::CurrencyMismatch(format!(
                "UNCONFIGURED_CURRENCY_FLOOR: 钱包币种 {} 缺少最低保护价",
                wallet.currency
            ))
        })?
    };

    if !(1..=10_000_000).contains(&raw_floor) {
        return Err(ListingError::InvalidQuote(format!(
            "min_buyer_minor {raw_floor} 超出有效范围 (1..=10000000)"
        )));
    }
    let min_valid = wallet_min_valid_buyer_minor(wallet);
    let base = raw_floor.max(min_valid);
    let inc = wallet.currency_increment.max(1);
    let aligned = if base % inc == 0 {
        base
    } else {
        ((base / inc).saturating_add(1)).saturating_mul(inc)
    };
    Ok(aligned)
}

#[cfg(test)]
mod currency_floor_tests {
    use super::*;

    fn wallet_for(currency: i64, market_minimum: i64, increment: i64) -> VerifiedListingWallet {
        VerifiedListingWallet {
            steam_id: "76561198000011001".into(),
            currency,
            steam_fee_percent: 0.05,
            publisher_fee_percent: 0.10,
            app_publisher_rate_verified: true,
            market_minimum,
            currency_increment: increment,
            trade_max_balance: 200_000,
        }
    }

    #[test]
    fn parse_currency_min_floors_validates_bounds_and_duplicates() {
        let m = parse_currency_min_floors("1=5, 8=300, 23=35").unwrap();
        assert_eq!(m.get(&1), Some(&5));
        assert_eq!(m.get(&8), Some(&300));
        assert_eq!(m.get(&23), Some(&35));
        assert!(parse_currency_min_floors("1=5,1=10").is_err());
        assert!(parse_currency_min_floors("999=5").is_err());
        assert!(parse_currency_min_floors("2008=300").is_err());
        assert!(parse_currency_min_floors("1=0").is_err());
        assert!(parse_currency_min_floors("bad").is_err());
    }

    #[test]
    fn resolve_floor_fails_closed_on_unconfigured_batch_currency_and_aligns_jpy_increment() {
        let usd = wallet_for(1, 1, 1);
        let jpy = wallet_for(8, 100, 100);
        let rub = wallet_for(5, 1, 1);
        let floors = parse_currency_min_floors("1=5,8=350").unwrap();

        assert_eq!(
            resolve_effective_min_buyer_minor(&usd, &floors, None, None, true).unwrap(),
            5
        );
        // JPY 350 rounds up to currency_increment 100 -> 400!
        assert_eq!(
            resolve_effective_min_buyer_minor(&jpy, &floors, None, None, true).unwrap(),
            400
        );
        // Unconfigured RUB MUST fail closed in multi-account batch mode!
        let err = resolve_effective_min_buyer_minor(&rub, &floors, Some(5), None, true).unwrap_err();
        assert!(err.to_string().contains("UNCONFIGURED_CURRENCY_FLOOR"));
        // Expected currency mismatch fails closed!
        let err2 =
            resolve_effective_min_buyer_minor(&jpy, &floors, Some(200), Some(1), false).unwrap_err();
        assert!(err2.to_string().contains("WALLET_CURRENCY_MISMATCH"));

        // Post-rounding fee gap proof: USD 1=22 -> fee_quote(22) yields buyer_fen=21 < 22,
        // which market_flow MUST reject against effective_min_buyer_minor (not args.min_buyer_minor=1).
        let floors_gap = parse_currency_min_floors("1=22").unwrap();
        let eff = resolve_effective_min_buyer_minor(&usd, &floors_gap, Some(1), None, true).unwrap();
        assert_eq!(eff, 22);
        let q = fee_quote(22, &usd).unwrap();
        assert_eq!(q.buyer_fen, 21);
        assert!(q.buyer_fen < eff);

        // Non-CNY undercut_minor honors multi-increment values (USD undercut 10 cents -> -10, not -1).
        let ob_usd = OrderBookQuote {
            currency: 1,
            sell_fen: Some(50),
            buy_fen: Some(30),
            buy_count: 5,
            quoted_at_ms: 1_795_500_000_000,
        };
        let rule_usd = ListingPricingRule {
            underprice_price: "0.10".into(),
            min_buyer_price: "0".into(),
            ..ListingPricingRule::default()
        };
        let dec = compute_target_buyer_fen(&ob_usd, &rule_usd, &usd, None, 1_795_500_001_000).unwrap();
        assert_eq!(dec.buyer_fen, 40);
    }
}

/// Normalizes Steam currency codes (e.g. `2023 -> 23`, `2008 -> 8`) into `1..=47`.
pub fn currency_id(raw: i64) -> Option<i64> {
    let id = if raw >= 2000 { raw - 2000 } else { raw };
    (1..=47).contains(&id).then_some(id)
}

/// Parses a non-negative decimal price string (`"0"`, `"0.00"`, `"0.01"`, `"12.34"`) into hundredths.
pub fn parse_price_minor_allow_zero(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s == "0" || s == "0.0" || s == "0.00" {
        return Some(0);
    }
    parse_positive_price_minor(s)
}

/// Parses a strictly positive decimal price string (up to 8 integer digits, 2 decimal places).
pub fn parse_positive_price_minor(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let (whole_s, frac_s) = match s.split_once('.') {
        Some((w, f)) => {
            if f.is_empty() || f.len() > 2 || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (w, f)
        }
        None => (s, ""),
    };
    if whole_s.is_empty() || whole_s.len() > 8 || !whole_s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let whole: i64 = whole_s.parse().ok()?;
    let frac: i64 = match frac_s.len() {
        0 => 0,
        1 => frac_s.parse::<i64>().ok()? * 10,
        2 => frac_s.parse::<i64>().ok()?,
        _ => return None,
    };
    let minor = whole.checked_mul(100)?.checked_add(frac)?;
    (minor >= 1).then_some(minor)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedListingWallet {
    pub steam_id: String,
    pub currency: i64,
    pub steam_fee_percent: f64,
    pub publisher_fee_percent: f64,
    pub app_publisher_rate_verified: bool,
    pub market_minimum: i64,
    pub currency_increment: i64,
    pub trade_max_balance: i64,
}

/// Overwrites sensitive key material in-place using volatile writes + compiler fence
/// so LTO/dead-store elimination cannot strip the zeroization.
fn zeroize_bytes(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned, mutable reference within `buf`.
        unsafe {
            std::ptr::write_volatile(b, 0);
        }
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

/// Validates wallet currency, fee rates, app-specific publisher fee verification, price step,
/// floor, and max balance before executing `sellitem`.
pub fn verify_wallet_for_listing(
    wallet: &SteamWalletProfile,
) -> ListingResult<VerifiedListingWallet> {
    verify_wallet_impl(wallet, true)
}

/// Pre-flight wallet validation before Stage 1/2 readiness checks when the account's Steam
/// inventory may temporarily hold 0 items for AppID 5045040 (causing Steam's inventory HTML
/// `g_rgAppContextData` to omit `"5045040"`). Still validates currency, market lock status,
/// Steam & default publisher fee rates, minimum, increment, and max balance; strict
/// AppID-5045040 verification runs again in Step 5b right after the asset is confirmed in inventory.
pub fn verify_wallet_for_preflight(
    wallet: &SteamWalletProfile,
) -> ListingResult<VerifiedListingWallet> {
    verify_wallet_impl(wallet, false)
}

fn verify_wallet_impl(
    wallet: &SteamWalletProfile,
    require_app_publisher_rate: bool,
) -> ListingResult<VerifiedListingWallet> {
    if !is_valid_steam_id_17(&wallet.steam_id) {
        return Err(ListingError::WalletUnverified(
            "钱包所属 SteamID 无效".into(),
        ));
    }
    if wallet.market_blocked {
        let msg = if wallet.market_reason.trim().is_empty() {
            "账号市场资料尚未核实，暂不能出售".to_string()
        } else {
            wallet.market_reason.clone()
        };
        return Err(ListingError::WalletUnverified(msg));
    }
    if require_app_publisher_rate && !wallet.app_publisher_rate_verified {
        return Err(ListingError::FeeUnverified(
            "未核实 AppID 5045040 专属发行商手续费率，拒绝回退到全局费率自动挂单".into(),
        ));
    }
    let currency = wallet
        .currency
        .and_then(currency_id)
        .ok_or_else(|| ListingError::WalletUnverified("账号钱包币种尚未核实".into()))?;
    let trade_max_balance = wallet
        .trade_max_balance
        .filter(|&n| n > 0)
        .ok_or_else(|| ListingError::WalletUnverified("账号市场最高售价尚未核实".into()))?;
    let steam_fee_percent = wallet
        .steam_fee_percent
        .filter(|r| r.is_finite() && (0.0..=1.0).contains(r))
        .ok_or_else(|| ListingError::FeeUnverified("缺少有效的 Steam 平台费率".into()))?;
    let publisher_fee_percent = wallet
        .publisher_fee_percent
        .filter(|r| r.is_finite() && (0.0..=1.0).contains(r))
        .ok_or_else(|| ListingError::FeeUnverified("缺少有效的发行商手续费率".into()))?;
    let market_minimum = wallet
        .market_minimum
        .filter(|&n| n >= 1)
        .ok_or_else(|| ListingError::FeeUnverified("缺少有效的 Steam 最低挂单金额".into()))?;
    let currency_increment = wallet
        .currency_increment
        .filter(|&n| n >= 1)
        .ok_or_else(|| ListingError::FeeUnverified("缺少有效的币种价格步长".into()))?;

    Ok(VerifiedListingWallet {
        steam_id: wallet.steam_id.clone(),
        currency,
        steam_fee_percent,
        publisher_fee_percent,
        app_publisher_rate_verified: wallet.app_publisher_rate_verified,
        market_minimum,
        currency_increment,
        trade_max_balance,
    })
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketFeeQuote {
    pub seller_fen: i64,
    pub buyer_fen: i64,
    pub requested_buyer_fen: i64,
    pub steam_fee_fen: i64,
    pub publisher_fee_fen: i64,
}

/// Dynamic Steam Community Market fee calculator across all wallet currencies.
pub fn fee_quote(buyer_fen: i64, wallet: &VerifiedListingWallet) -> ListingResult<MarketFeeQuote> {
    if buyer_fen < 1 {
        return Err(ListingError::FeeUnverified("目标买家价必须为正整数".into()));
    }
    if buyer_fen > wallet.trade_max_balance {
        return Err(ListingError::AboveMaximumPrice);
    }
    let floor = wallet.market_minimum;
    let inc = wallet.currency_increment;
    let steam_rate = wallet.steam_fee_percent;
    let pub_rate = wallet.publisher_fee_percent;
    if floor < 1
        || inc < 1
        || !steam_rate.is_finite()
        || !pub_rate.is_finite()
        || !(0.0..=1.0).contains(&steam_rate)
        || !(0.0..=1.0).contains(&pub_rate)
    {
        return Err(ListingError::FeeUnverified(
            "无法核对 Steam 手续费规则".into(),
        ));
    }

    let valid = |n: i64| -> i64 {
        if n <= floor {
            floor
        } else if n <= inc {
            inc
        } else if inc > 1 {
            ((n as f64 / inc as f64).round() as i64) * inc
        } else {
            n
        }
    };
    let fee = |n: i64, rate: f64| -> i64 {
        if rate > 0.0 {
            let raw = ((n as f64) * rate + 1e-8).floor() as i64;
            valid(raw)
        } else {
            0
        }
    };
    let total = |n: i64| -> i64 {
        let v = valid(n);
        v.saturating_add(fee(n, steam_rate))
            .saturating_add(fee(n, pub_rate))
    };

    let mut low: i64 = 0;
    let mut high: i64 = buyer_fen / inc;
    while low < high {
        let mid = low + (high - low + 1) / 2;
        if total(mid.saturating_mul(inc)) <= buyer_fen {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    let seller_fen = valid(low.saturating_mul(inc));
    let steam_fee_fen = fee(seller_fen, steam_rate);
    let publisher_fee_fen = fee(seller_fen, pub_rate);
    let actual_buyer_fen = seller_fen
        .saturating_add(steam_fee_fen)
        .saturating_add(publisher_fee_fen);
    if actual_buyer_fen > buyer_fen {
        return Err(ListingError::BelowMinimumPrice);
    }
    Ok(MarketFeeQuote {
        seller_fen,
        buyer_fen: actual_buyer_fen,
        requested_buyer_fen: buyer_fen,
        steam_fee_fen,
        publisher_fee_fen,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OrderBookQuote {
    pub currency: i64,
    pub sell_fen: Option<i64>,
    pub buy_fen: Option<i64>,
    pub buy_count: i64,
    pub quoted_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ListingPricingRule {
    pub underprice_price: String,
    pub buy_mode_enabled: bool,
    pub buy_mode_threshold_percent: i64,
    pub buy_mode_min_buy_count: i64,
    pub min_buyer_price: String,
    pub max_drop_percent: i64,
}

impl Default for ListingPricingRule {
    fn default() -> Self {
        Self {
            underprice_price: "0".into(),
            buy_mode_enabled: true,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_price: "0".into(),
            max_drop_percent: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TargetPriceDecision {
    pub buyer_fen: i64,
    pub method: String,
    pub lowest: i64,
    pub buy_fen: Option<i64>,
    pub buy_count: i64,
    pub floor: i64,
    pub below_floor: bool,
    pub currency: i64,
}

/// Computes target buyer price strictly in the wallet's native currency (never mixing currencies).
pub fn compute_target_buyer_fen(
    quote: &OrderBookQuote,
    rule: &ListingPricingRule,
    wallet: &VerifiedListingWallet,
    original_buyer_fen: Option<i64>,
    now_ms: i64,
) -> ListingResult<TargetPriceDecision> {
    if currency_id(quote.currency) != Some(wallet.currency) {
        return Err(ListingError::CurrencyMismatch(format!(
            "订单簿币种 {:?} 与账号钱包币种 {} 不一致，禁止换算",
            quote.currency, wallet.currency
        )));
    }
    if quote.quoted_at_ms > now_ms + ORDERBOOK_MAX_FUTURE_SKEW_MS
        || now_ms.saturating_sub(quote.quoted_at_ms) > ORDERBOOK_MAX_AGE_MS
    {
        return Err(ListingError::InvalidQuote(
            "Steam 订单簿实时报价已过期（超过 5 分钟）".into(),
        ));
    }
    let lowest = quote.sell_fen.filter(|&v| v >= 1).ok_or_else(|| {
        ListingError::InvalidQuote("缺少有效的最低在售价（orderbook 无活跃卖单）".into())
    })?;

    let (under_minor, min_buyer_minor) = if wallet.currency == 23 {
        let under = parse_price_minor_allow_zero(&rule.underprice_price)
            .ok_or_else(|| ListingError::InvalidQuote("underpricePrice 格式无效".into()))?;
        let min_b = parse_price_minor_allow_zero(&rule.min_buyer_price)
            .ok_or_else(|| ListingError::InvalidQuote("minBuyerPrice 格式无效".into()))?;
        (under, min_b)
    } else {
        let parsed_under = parse_price_minor_allow_zero(&rule.underprice_price)
            .ok_or_else(|| ListingError::InvalidQuote("underpricePrice 格式无效".into()))?;
        let parsed_min = parse_price_minor_allow_zero(&rule.min_buyer_price)
            .ok_or_else(|| ListingError::InvalidQuote("minBuyerPrice 格式无效".into()))?;
        if parsed_min > 0 {
            return Err(ListingError::CurrencyMismatch(format!(
                "非 CNY 钱包（currency={}）禁止沿用 CNY minBuyerPrice={}，请配置同币种底价或置 0",
                wallet.currency, rule.min_buyer_price
            )));
        }
        let under = if parsed_under == 0 {
            0
        } else {
            let inc = wallet.currency_increment.max(1);
            if parsed_under % inc == 0 {
                parsed_under
            } else {
                ((parsed_under / inc).saturating_add(1)).saturating_mul(inc)
            }
        };
        (under, 0)
    };

    let non_buy_target = lowest.saturating_sub(under_minor);
    let non_buy_method = if under_minor > 0 {
        "undercut".to_string()
    } else {
        "lowest".to_string()
    };
    let mut target = non_buy_target;
    let mut method = non_buy_method.clone();

    let buy_fen = quote.buy_fen.filter(|&v| v >= 1);
    let enough_orders = quote.buy_count >= rule.buy_mode_min_buy_count;
    if rule.buy_mode_enabled && enough_orders && rule.buy_mode_threshold_percent >= 0 {
        if let Some(bf) = buy_fen {
            // Exact integer spread check: (lowest - bf) / lowest <= threshold / 100
            let diff = (lowest as i128).saturating_sub(bf as i128);
            let max_diff_scaled = (lowest as i128).saturating_mul(rule.buy_mode_threshold_percent as i128);
            if diff.saturating_mul(100) <= max_diff_scaled {
                target = bf;
                method = "buyOrder".to_string();
            }
        }
    }

    let drop_floor = match original_buyer_fen.filter(|&v| v > 0) {
        Some(orig) => {
            let pct = 100 - rule.max_drop_percent.clamp(0, 100);
            ((orig as f64) * (pct as f64) / 100.0).ceil() as i64
        }
        None => 0,
    };
    let floor = min_buyer_minor.max(drop_floor);
    let min_valid_buyer = wallet
        .market_minimum
        .saturating_add(if wallet.steam_fee_percent > 0.0 {
            wallet.market_minimum
        } else {
            0
        })
        .saturating_add(if wallet.publisher_fee_percent > 0.0 {
            wallet.market_minimum
        } else {
            0
        });
    let mut buyer_fen = target.max(min_valid_buyer).max(1);
    // Floor fallback: if buyOrder picked a buy_fen below floor while lowest >= floor,
    // automatically fall back to non-buyOrder (lowest / undercut) pricing.
    if method == "buyOrder" && buyer_fen < floor && lowest >= floor {
        buyer_fen = non_buy_target.max(min_valid_buyer).max(1);
        method = non_buy_method;
    }
    let below_floor = buyer_fen < floor;
    if below_floor {
        return Err(ListingError::BelowFloor {
            buyer_fen,
            floor_fen: floor,
        });
    }

    Ok(TargetPriceDecision {
        buyer_fen,
        method,
        lowest,
        buy_fen,
        buy_count: quote.buy_count,
        floor,
        below_floor,
        currency: wallet.currency,
    })
}

/// Builds `/market/orderbook?q=Load&qp=[<app_id>,"<hash>"]`.
pub fn order_book_path_for_app(app_id: u32, market_hash_name: &str) -> ListingResult<String> {
    if !is_supported_market_app_id(app_id) {
        return Err(ListingError::InvalidQuote(format!(
            "不支持的行情 AppID: {app_id}"
        )));
    }
    let trimmed = market_hash_name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 500
        || trimmed.contains('\r')
        || trimmed.contains('\n')
    {
        return Err(ListingError::InvalidQuote("市场商品标识无效".into()));
    }
    let qp = serde_json::to_string(&(app_id, trimmed))
        .map_err(|e| ListingError::InvalidQuote(format!("序列化 orderbook 参数失败: {e}")))?;
    let query: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("q", "Load")
        .append_pair("qp", &qp)
        .finish();
    Ok(format!("/market/orderbook?{query}"))
}

/// Builds `/market/orderbook?q=Load&qp=[5045040,"<hash>"]`.
pub fn order_book_path(market_hash_name: &str) -> ListingResult<String> {
    order_book_path_for_app(A3_STEAM_APP_ID, market_hash_name)
}

/// Single-shot real-time `/market/orderbook` query over the account's bound proxy and
/// `SteamRequestGate`, strictly validating `eCurrency == expected_currency`.
pub async fn read_order_book(
    steam_id: &str,
    market_hash_name: &str,
    expected_currency: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<OrderBookQuote> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_order_book_with_session(
        session_kind,
        steam_id,
        market_hash_name,
        expected_currency,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn read_order_book_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    market_hash_name: &str,
    expected_currency: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<OrderBookQuote> {
    read_order_book_for_app_with_session(
        session_kind,
        A3_STEAM_APP_ID,
        steam_id,
        market_hash_name,
        expected_currency,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn read_order_book_for_app_with_session(
    session_kind: CommunitySessionKind,
    app_id: u32,
    steam_id: &str,
    market_hash_name: &str,
    expected_currency: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<OrderBookQuote> {
    let expected_cur = currency_id(expected_currency)
        .ok_or_else(|| ListingError::CurrencyMismatch("行情币种无效".into()))?;
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    let path = order_book_path_for_app(app_id, market_hash_name)?;
    let reply = community_request_with_session(
        session_kind,
        steam_id,
        Method::GET,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[("x-valve-request-type", "queryAction")],
        None,
    )
    .await?;
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "Steam 订单簿读取失败".into(),
        }));
    }
    let body: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidQuote("Steam 订单簿格式异常".into()))?;
    let outer_ok = body
        .pointer("/data/success")
        .and_then(Value::as_bool)
        == Some(true);
    let data = body
        .pointer("/data/data")
        .and_then(Value::as_object)
        .ok_or_else(|| ListingError::InvalidQuote("Steam 订单簿缺少 data 字段".into()))?;
    let observed_cur = data
        .get("eCurrency")
        .and_then(val_i64)
        .and_then(currency_id);
    if !outer_ok || observed_cur != Some(expected_cur) {
        return Err(ListingError::CurrencyMismatch(format!(
            "Steam 订单簿币种未确认或与账号不匹配（期望 {expected_cur}，实收 {observed_cur:?}），禁止换算"
        )));
    }
    let parse_opt_price = |field: &str| -> ListingResult<Option<i64>> {
        match data.get(field) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => match val_i64(v) {
                Some(0) => Ok(None),
                Some(n) if n > 0 => Ok(Some(n)),
                _ => Err(ListingError::InvalidQuote(format!(
                    "Steam 订单簿 {field} 金额异常"
                ))),
            },
        }
    };
    let buy_fen = parse_opt_price("amtMaxBuyOrder")?;
    let sell_fen = parse_opt_price("amtMinSellOrder")?;
    let buy_count = data
        .get("cBuyOrders")
        .and_then(val_i64)
        .filter(|&n| n >= 0)
        .ok_or_else(|| ListingError::InvalidQuote("Steam 订单簿求购数量异常".into()))?;
    if buy_fen.is_some() && buy_count == 0 {
        return Err(ListingError::InvalidQuote(
            "Steam 订单簿存在最高求购价但求购数量为 0".into(),
        ));
    }

    Ok(OrderBookQuote {
        currency: expected_cur,
        sell_fen,
        buy_fen,
        buy_count,
        quoted_at_ms: chrono::Utc::now().timestamp_millis(),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum SellItemOutcome {
    Accepted {
        listing_id: Option<String>,
        requires_confirmation: bool,
        confirmation_kind: Option<String>,
    },
    Rejected {
        message: String,
    },
    Unknown {
        reason: String,
    },
}

/// Fail-closed app/context allowlist guard for multi-game Steam Market sell dispatch.
pub fn validate_supported_sell_app_context(app_id: u32, context_id: &str) -> ListingResult<()> {
    if !is_supported_market_app_id(app_id) {
        return Err(ListingError::InvalidQuote(format!(
            "unsupported sell app_id={app_id} (supported: {:?})",
            crate::SUPPORTED_MARKET_APP_IDS
        )));
    }
    if context_id.trim() != "2" {
        return Err(ListingError::InvalidQuote(format!(
            "unsupported sell context_id={context_id} (expected 2)"
        )));
    }
    Ok(())
}

/// Submits `POST /market/sellitem/` with exact 6 form fields and strictly `price = seller_fen`.
/// Never follows POST redirects and NEVER retries unknown/timeout/remote-429 errors.
#[allow(clippy::too_many_arguments)]
pub async fn submit_sell_item(
    steam_id: &str,
    session_id: &str,
    asset_id: &str,
    seller_fen: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<SellItemOutcome> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    submit_sell_item_for_app_with_session(
        session_kind,
        A3_STEAM_APP_ID,
        "2",
        steam_id,
        session_id,
        asset_id,
        seller_fen,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn submit_sell_item_for_app_with_session(
    session_kind: CommunitySessionKind,
    app_id: u32,
    context_id: &str,
    steam_id: &str,
    session_id: &str,
    asset_id: &str,
    seller_fen: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<SellItemOutcome> {
    validate_supported_sell_app_context(app_id, context_id)?;
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    if session_id.trim().is_empty()
        || !session_id.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(ListingError::Community(CommunityError::SessionInvalid(
            "缺少有效的 sessionid".into(),
        )));
    }
    if !is_non_empty_digits(asset_id) {
        return Err(ListingError::InvalidQuote("assetid 必须为正整数".into()));
    }
    if seller_fen < 1 {
        return Err(ListingError::FeeUnverified("sellerFen 必须为正整数".into()));
    }

    let form: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .append_pair("appid", &app_id.to_string())
        .append_pair("contextid", context_id.trim())
        .append_pair("assetid", asset_id)
        .append_pair("amount", "1")
        .append_pair("price", &seller_fen.to_string())
        .finish();

    let reply = match community_request_with_session(
        session_kind,
        steam_id,
        Method::POST,
        "/market/sellitem/",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[],
        Some(&form),
    )
    .await
    {
        Ok(r) => r,
        Err(CommunityError::GateThrottled { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateThrottled {
                retry_after_ms,
            }));
        }
        Err(CommunityError::GateTimeout { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateTimeout {
                retry_after_ms,
            }));
        }
        Err(CommunityError::SessionInvalid(msg)) => {
            return Err(ListingError::Community(CommunityError::SessionInvalid(msg)));
        }
        Err(CommunityError::Cancelled(msg)) => {
            return Err(ListingError::Community(CommunityError::Cancelled(msg)));
        }
        Err(other) => {
            return Ok(SellItemOutcome::Unknown {
                reason: format!("sellitem 请求结果未知（不自动重试）: {other}"),
            });
        }
    };

    if reply.status != 200 {
        if let Ok(parsed) = serde_json::from_str::<Value>(&reply.body) {
            let explicit_false = parsed.get("success") == Some(&Value::Bool(false))
                || parsed.get("success").and_then(val_i64) == Some(0);
            if explicit_false && reply.status == 400 {
                let msg = parsed
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Steam 拒绝本次挂单")
                    .to_string();
                return Ok(SellItemOutcome::Rejected { message: msg });
            }
        }
        return Ok(SellItemOutcome::Unknown {
            reason: format!(
                "sellitem 返回非 200 状态（HTTP {}），结果待核对",
                reply.status
            ),
        });
    }

    let Ok(parsed) = serde_json::from_str::<Value>(&reply.body) else {
        return Ok(SellItemOutcome::Unknown {
            reason: "sellitem 返回非 JSON 响应，结果待核对".into(),
        });
    };

    let success_true = parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1);
    let success_false = parsed.get("success") == Some(&Value::Bool(false))
        || parsed.get("success").and_then(val_i64) == Some(0);

    if success_true {
        let req_conf = parsed
            .get("requires_confirmation")
            .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
            .unwrap_or(false);
        let needs_mobile = parsed
            .get("needs_mobile_confirmation")
            .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
            .unwrap_or(false);
        let needs_email = parsed
            .get("needs_email_confirmation")
            .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
            .unwrap_or(false);
        let listing_id = parsed
            .get("listingid")
            .or_else(|| parsed.get("sell_listingid"))
            .and_then(|v| match v {
                Value::String(s) => Some(s.trim().to_string()),
                Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                _ => None,
            })
            .filter(|s| is_non_empty_digits(s));
        let confirmation_kind = if needs_mobile {
            Some("mobile".to_string())
        } else if needs_email {
            Some("email".to_string())
        } else if req_conf {
            Some("required".to_string())
        } else {
            None
        };
        Ok(SellItemOutcome::Accepted {
            listing_id,
            requires_confirmation: req_conf || needs_mobile || needs_email,
            confirmation_kind,
        })
    } else if success_false {
        let msg = parsed
            .get("message")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("Steam 拒绝本次挂单，请在 Steam 库存页核对交易资格和售价")
            .to_string();
        Ok(SellItemOutcome::Rejected { message: msg })
    } else {
        Ok(SellItemOutcome::Unknown {
            reason: "sellitem 响应缺少明确 success 字段，结果待核对".into(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum CancelListingOutcome {
    Removed,
    Rejected { message: String },
    Unknown { reason: String },
}

/// Sends a single `POST /market/removelisting/{listing_id}` to cancel an active Steam Community Market
/// listing (used by conservative auto-reprice). Never follows 3xx redirects and NEVER retries on
/// timeout/5xx/remote-429/unknown outcomes.
#[allow(clippy::too_many_arguments)]
pub async fn submit_cancel_listing(
    steam_id: &str,
    session_id: &str,
    listing_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<CancelListingOutcome> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    if session_id.trim().is_empty()
        || !session_id.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(ListingError::Community(CommunityError::SessionInvalid(
            "缺少有效的 sessionid".into(),
        )));
    }
    let clean_lid = listing_id.trim();
    if !is_non_empty_digits(clean_lid) {
        return Err(ListingError::InvalidQuote("listing_id 必须为正整数".into()));
    }

    let path = format!("/market/removelisting/{clean_lid}");
    let form: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .finish();
    let referer = match base_origin_override {
        Some(ov) => format!("{}/market/", ov.trim_end_matches('/')),
        None => "https://steamcommunity.com/market/".to_string(),
    };
    let reply = match community_request(
        steam_id,
        Method::POST,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[("Referer", referer.as_str())],
        Some(&form),
    )
    .await
    {
        Ok(r) => r,
        Err(CommunityError::GateThrottled { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateThrottled {
                retry_after_ms,
            }));
        }
        Err(CommunityError::GateTimeout { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateTimeout {
                retry_after_ms,
            }));
        }
        Err(CommunityError::SessionInvalid(msg)) => {
            return Err(ListingError::Community(CommunityError::SessionInvalid(msg)));
        }
        Err(CommunityError::Cancelled(msg)) => {
            return Err(ListingError::Community(CommunityError::Cancelled(msg)));
        }
        Err(other) => {
            return Ok(CancelListingOutcome::Unknown {
                reason: format!("removelisting 请求结果未知（不自动重试）: {other}"),
            });
        }
    };

    if reply.status == 200 {
        let trimmed = reply.body.trim();
        // Valve's `/market/removelisting/{id}` returns HTTP 200 with `[]`, `{}`, or `{"success":true}` on success.
        if trimmed.is_empty() || trimmed == "[]" || trimmed == "{}" {
            return Ok(CancelListingOutcome::Removed);
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
            let explicit_false = parsed.get("success") == Some(&Value::Bool(false))
                || parsed.get("success").and_then(val_i64) == Some(0);
            if explicit_false {
                let msg = parsed
                    .get("message")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("Steam 拒绝取消卖单")
                    .to_string();
                return Ok(CancelListingOutcome::Rejected { message: msg });
            }
            return Ok(CancelListingOutcome::Removed);
        }
        return Ok(CancelListingOutcome::Unknown {
            reason: "removelisting 返回 200 但响应非 JSON，结果待核对".into(),
        });
    }

    if reply.status == 400 || reply.status == 404 {
        if let Ok(parsed) = serde_json::from_str::<Value>(&reply.body) {
            let msg = parsed
                .get("message")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("卖单不存在或已被拒绝取消")
                .to_string();
            return Ok(CancelListingOutcome::Rejected { message: msg });
        }
        if reply.status == 404 {
            return Ok(CancelListingOutcome::Rejected {
                message: "卖单不存在（HTTP 404），可能已成交或已取消".into(),
            });
        }
    }

    Ok(CancelListingOutcome::Unknown {
        reason: format!(
            "removelisting 返回非 200 状态（HTTP {}），结果待核对",
            reply.status
        ),
    })
}

fn default_a3_app_id() -> u32 {
    A3_STEAM_APP_ID
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExpectedListingOrder {
    #[serde(default = "default_a3_app_id")]
    pub app_id: u32,
    pub steam_id: String,
    pub asset_id: String,
    pub hash: String,
    pub amount: i64,
    pub seller_fen: i64,
    pub steam_fee_fen: i64,
    pub publisher_fee_fen: i64,
    pub currency: i64,
    pub listing_id: Option<String>,
}

/// Exact 10-field `mylistings` order verification for supported market AppIDs (context `"2"`).
pub fn matches_order(record: &SteamMarketListingRecord, expected: &ExpectedListingOrder) -> bool {
    let steam_ok = match record.steamid.as_deref() {
        Some(sid) if !sid.trim().is_empty() => sid.trim() == expected.steam_id,
        _ => true,
    };
    let expected_cur = currency_id(expected.currency);
    let record_cur = currency_id(record.currency);
    let listing_id_ok = match expected.listing_id.as_deref() {
        Some(lid) if !lid.trim().is_empty() => record.listing_id == lid.trim(),
        _ => is_non_empty_digits(&record.listing_id),
    };
    steam_ok
        && is_supported_market_app_id(expected.app_id)
        && record.appid == i64::from(expected.app_id)
        && record.contextid == "2"
        && record.assetid == expected.asset_id
        && record.hash == expected.hash
        && record.amount == expected.amount
        && record.seller_fen == expected.seller_fen
        && record.fee_fen
            == expected
                .steam_fee_fen
                .saturating_add(expected.publisher_fee_fen)
        && expected_cur.is_some()
        && record_cur == expected_cur
        && listing_id_ok
}

/// Computes the deterministic Android device ID (`android:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`)
/// from SHA-1(steam_id).
pub fn confirmation_device_id(steam_id: &str) -> ListingResult<String> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::InvalidConfirmation(
            "自动确认 SteamID 无效".into(),
        ));
    }
    let digest = Sha1::digest(steam_id.as_bytes());
    let h = hex::encode(digest);
    Ok(format!(
        "android:{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    ))
}

/// Validates that `raw` is a canonical base64-encoded 20-byte Steam Guard `identitySecret`
/// and immediately zeroizes the decoded buffer using volatile writes.
pub fn validate_identity_secret_b64(raw: &str) -> ListingResult<()> {
    let mut secret_bytes = base64::engine::general_purpose::STANDARD
        .decode(raw.trim())
        .map_err(|_| ListingError::InvalidConfirmation("identitySecret Base64 格式无效".into()))?;
    let valid_len = secret_bytes.len() == 20;
    zeroize_bytes(&mut secret_bytes);
    if !valid_len {
        return Err(ListingError::InvalidConfirmation(
            "identitySecret 解码长度必须为 20 字节".into(),
        ));
    }
    Ok(())
}

/// Builds the exact Steam Guard Mobile Confirmation query parameters (`p, a, k, t, m=react, tag`)
/// using HMAC-SHA1 over `[be64(time_secs), tag.as_bytes()]` with the decoded 20-byte `identity_secret`.
/// Decoded secret bytes are immediately zeroized via volatile writes before returning.
pub fn confirmation_query(
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    tag: &str,
) -> ListingResult<Vec<(String, String)>> {
    if !is_valid_steam_id_17(steam_id) || time_secs < 1_500_000_000 || tag.is_empty() {
        return Err(ListingError::InvalidConfirmation(
            "自动确认凭据或时间无效".into(),
        ));
    }
    let mut secret_bytes = base64::engine::general_purpose::STANDARD
        .decode(identity_secret_b64.trim())
        .map_err(|_| ListingError::InvalidConfirmation("identitySecret Base64 格式无效".into()))?;
    if secret_bytes.len() != 20 {
        zeroize_bytes(&mut secret_bytes);
        return Err(ListingError::InvalidConfirmation(
            "identitySecret 解码长度必须为 20 字节".into(),
        ));
    }

    let mut data = Vec::with_capacity(8 + tag.len());
    data.extend_from_slice(&(time_secs as u64).to_be_bytes());
    data.extend_from_slice(tag.as_bytes());

    let mut mac = HmacSha1::new_from_slice(&secret_bytes).map_err(|_| {
        zeroize_bytes(&mut secret_bytes);
        ListingError::InvalidConfirmation("HMAC-SHA1 初始化失败".into())
    })?;
    mac.update(&data);
    let sig_bytes = mac.finalize().into_bytes();
    let k = base64::engine::general_purpose::STANDARD.encode(sig_bytes);

    zeroize_bytes(&mut secret_bytes);

    let p = confirmation_device_id(steam_id)?;
    Ok(vec![
        ("p".into(), p),
        ("a".into(), steam_id.to_string()),
        ("k".into(), k),
        ("t".into(), time_secs.to_string()),
        ("m".into(), "react".into()),
        ("tag".into(), tag.to_string()),
    ])
}

const MAX_QUERY_TIME_BODY_BYTES: usize = 64 * 1024;

/// Queries Steam's `ITwoFactorService/QueryTime/v1/` over the account's bound proxy and
/// `SteamRequestGate` with a strict 64 KiB body limit, returning `server_time - local_unix_secs`.
pub async fn query_steam_time_offset(
    steam_id: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    api_origin_override: Option<&str>,
) -> ListingResult<i64> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    let (base_origin, allow_loopback) = match api_origin_override {
        Some(ov) => {
            let parsed = Url::parse(ov).map_err(|_| {
                ListingError::Community(CommunityError::Transport("invalid test api origin".into()))
            })?;
            let is_loopback = parsed.scheme() == "http"
                && matches!(parsed.host_str(), Some("127.0.0.1" | "[::1]"));
            if !is_loopback {
                return Err(ListingError::Community(CommunityError::InvalidPath(
                    "custom Steam API origin only permitted for loopback tests".into(),
                )));
            }
            (ov.trim_end_matches('/').to_string(), true)
        }
        None => (STEAM_WEB_API_ORIGIN.to_string(), false),
    };

    gate.acquire(steam_id, false).await?;

    let client =
        AccountHttpClient::new_formal(proxy.clone(), Duration::from_secs(20), allow_loopback)
            .map_err(|e| {
                ListingError::Community(CommunityError::Transport(
                    crate::community::sanitize_proxy_error(&e),
                ))
            })?;
    let mut headers = HeaderMap::new();
    headers.insert(USER_AGENT, HeaderValue::from_static(COMMUNITY_USER_AGENT));
    headers.insert(
        reqwest::header::CONTENT_LENGTH,
        HeaderValue::from_static("0"),
    );
    let url = format!("{base_origin}/ITwoFactorService/QueryTime/v1/");
    let mut resp = client
        .request(Method::POST, &url, headers, &[])
        .await
        .map_err(|e| {
            ListingError::Community(CommunityError::Transport(
                crate::community::sanitize_proxy_error(&e),
            ))
        })?;
    let status = resp.status().as_u16();
    if status == 429 {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let ra_hdr = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok());
        let parsed_ms = crate::community::parse_retry_after_ms(ra_hdr, now_ms);
        let applied = gate.penalize(parsed_ms);
        return Err(ListingError::Community(CommunityError::Throttled {
            retry_after_ms: applied,
        }));
    }
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| {
        ListingError::Community(CommunityError::Transport("query_time_body_read_error".into()))
    })? {
        if buf.len().saturating_add(chunk.len()) > MAX_QUERY_TIME_BODY_BYTES {
            return Err(ListingError::Community(CommunityError::Integrity(
                "Steam QueryTime response exceeded 64 KiB limit".into(),
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    let body = String::from_utf8_lossy(&buf);
    if status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status,
            detail: "Steam QueryTime 校时请求失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&body)
        .map_err(|_| ListingError::InvalidConfirmation("Steam QueryTime 响应格式异常".into()))?;
    let server_time = parsed
        .pointer("/response/server_time")
        .and_then(val_i64)
        .filter(|&t| t >= 1_500_000_000)
        .ok_or_else(|| ListingError::InvalidConfirmation("无法核对 Steam 服务器时间".into()))?;
    let local_secs = chrono::Utc::now().timestamp();
    Ok(server_time - local_secs)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MobileConfirmationItem {
    pub id: String,
    pub nonce: String,
    pub conf_type: i64,
    pub creator_id: Option<String>,
    pub headline: String,
    pub summary: Vec<String>,
    pub timestamp_ms: Option<i64>,
}

/// Fetches the account's pending mobile confirmations via `GET /mobileconf/getlist`.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_mobile_confirmations(
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<Vec<MobileConfirmationItem>> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    fetch_mobile_confirmations_with_session(
        session_kind,
        steam_id,
        identity_secret_b64,
        time_secs,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn fetch_mobile_confirmations_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<Vec<MobileConfirmationItem>> {
    let path = {
        let params = confirmation_query(steam_id, identity_secret_b64, time_secs, "list")?;
        let mut ser = form_urlencoded::Serializer::new(String::new());
        for (k, v) in &params {
            ser.append_pair(k, v);
        }
        format!("/mobileconf/getlist?{}", ser.finish())
    };
    let reply = community_request_with_session(
        session_kind,
        steam_id,
        Method::GET,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[],
        None,
    )
    .await?;
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "读取 Steam 令牌确认列表失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidConfirmation("确认列表返回非 JSON 格式".into()))?;
    let ok = parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1);
    if !ok {
        let msg = parsed
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Steam 令牌确认列表返回未成功，可能需要重新连接账号或核对 identitySecret");
        return Err(ListingError::InvalidConfirmation(msg.to_string()));
    }
    let mut out = Vec::new();
    if let Some(arr) = parsed.get("conf").and_then(Value::as_array) {
        for c in arr {
            let id = c
                .get("id")
                .and_then(|v| match v {
                    Value::String(s) => Some(s.trim().to_string()),
                    Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                    _ => None,
                })
                .unwrap_or_default();
            let nonce = c
                .get("nonce")
                .and_then(|v| match v {
                    Value::String(s) => Some(s.trim().to_string()),
                    Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                    _ => None,
                })
                .unwrap_or_default();
            let conf_type = c.get("type").and_then(val_i64).unwrap_or(-1);
            let creator_id = c
                .get("creator_id")
                .and_then(|v| match v {
                    Value::String(s) => Some(s.trim().to_string()),
                    Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                    _ => None,
                })
                .filter(|s| !s.is_empty());
            // Keep any type=3 confirmation (even if id/nonce is malformed or missing) so
            // `select_unique_market_confirmation` counts ALL matching entries and fails closed
            // on duplicates rather than silently dropping a malformed duplicate!
            if conf_type != MARKET_CONFIRMATION_TYPE_LISTING
                && (!is_non_empty_digits(&id) || !is_non_empty_digits(&nonce))
            {
                continue;
            }
            let headline = c
                .get("headline")
                .and_then(Value::as_str)
                .unwrap_or("市场卖单确认")
                .to_string();
            let summary = c
                .get("summary")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .take(4)
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default();
            let timestamp_ms = c
                .get("creation_time")
                .or_else(|| c.get("timestamp"))
                .and_then(val_i64)
                .filter(|&t| t > 0)
                .map(|t| t.saturating_mul(1000));
            out.push(MobileConfirmationItem {
                id,
                nonce,
                conf_type,
                creator_id,
                headline,
                summary,
                timestamp_ms,
            });
        }
    }
    Ok(out)
}

/// Strict exact-match selector — ONLY approves the unique confirmation where
/// `conf_type == 3` (market listing) AND `creator_id == expected_listing_id`.
/// Trade offers (`type == 2`) and all unrelated entries are unconditionally rejected.
pub fn select_unique_market_confirmation<'a>(
    confirmations: &'a [MobileConfirmationItem],
    expected_listing_id: &str,
) -> ListingResult<&'a MobileConfirmationItem> {
    if !is_non_empty_digits(expected_listing_id) {
        return Err(ListingError::InvalidConfirmation(
            "待确认 listingId 必须为正整数".into(),
        ));
    }
    let matches: Vec<&MobileConfirmationItem> = confirmations
        .iter()
        .filter(|c| {
            c.conf_type == MARKET_CONFIRMATION_TYPE_LISTING
                && c.creator_id.as_deref() == Some(expected_listing_id)
        })
        .collect();
    match matches.as_slice() {
        [only] => {
            if !is_non_empty_digits(&only.id) || !is_non_empty_digits(&only.nonce) {
                return Err(ListingError::InvalidConfirmation(format!(
                    "唯一匹配的 type=3 市场卖单确认项缺少有效的 id 或 nonce（listingId={expected_listing_id}）"
                )));
            }
            Ok(*only)
        }
        [] => Err(ListingError::InvalidConfirmation(format!(
            "未找到唯一匹配的 type=3 市场卖单确认项（listingId={expected_listing_id}，拒绝批准非匹配或 type!=3 确认）"
        ))),
        _ => Err(ListingError::InvalidConfirmation(format!(
            "发现多条重复的 type=3 市场卖单确认项（listingId={expected_listing_id}，count={}），fail-closed 拒绝自动批准",
            matches.len()
        ))),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum ApproveConfirmationOutcome {
    Accepted,
    Unknown { reason: String },
}

/// Sends a single `GET /mobileconf/ajaxop?op=allow&cid=...&ck=...` ONLY after verifying the
/// full `confirmations` list contains a unique `type == 3 && creator_id == expected_listing_id`
/// entry via `select_unique_market_confirmation`.
/// Never follows 3xx redirects and never retries unknown/timeout/remote-429 errors.
#[allow(clippy::too_many_arguments)]
pub async fn approve_mobile_confirmation(
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    confirmations: &[MobileConfirmationItem],
    expected_listing_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<ApproveConfirmationOutcome> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    approve_mobile_confirmation_with_session(
        session_kind,
        steam_id,
        identity_secret_b64,
        time_secs,
        confirmations,
        expected_listing_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn approve_mobile_confirmation_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    confirmations: &[MobileConfirmationItem],
    expected_listing_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<ApproveConfirmationOutcome> {
    let confirmation = select_unique_market_confirmation(confirmations, expected_listing_id)?;

    let path = {
        let params = confirmation_query(steam_id, identity_secret_b64, time_secs, "allow")?;
        let mut ser = form_urlencoded::Serializer::new(String::new());
        for (k, v) in &params {
            ser.append_pair(k, v);
        }
        ser.append_pair("op", "allow");
        ser.append_pair("cid", &confirmation.id);
        ser.append_pair("ck", &confirmation.nonce);
        format!("/mobileconf/ajaxop?{}", ser.finish())
    };

    let reply = match community_request_with_session(
        session_kind,
        steam_id,
        Method::GET,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[],
        None,
    )
    .await
    {
        Ok(r) => r,
        Err(CommunityError::GateThrottled { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateThrottled {
                retry_after_ms,
            }));
        }
        Err(CommunityError::GateTimeout { retry_after_ms }) => {
            return Err(ListingError::Community(CommunityError::GateTimeout {
                retry_after_ms,
            }));
        }
        Err(CommunityError::SessionInvalid(msg)) => {
            return Err(ListingError::Community(CommunityError::SessionInvalid(msg)));
        }
        Err(CommunityError::Cancelled(msg)) => {
            return Err(ListingError::Community(CommunityError::Cancelled(msg)));
        }
        Err(other) => {
            return Ok(ApproveConfirmationOutcome::Unknown {
                reason: format!("ajaxop 确认结果未知（不自动重试）: {other}"),
            });
        }
    };

    if reply.status != 200 {
        return Ok(ApproveConfirmationOutcome::Unknown {
            reason: format!("ajaxop 返回 HTTP {}，请只读回查 mylistings", reply.status),
        });
    }
    let Ok(parsed) = serde_json::from_str::<Value>(&reply.body) else {
        return Ok(ApproveConfirmationOutcome::Unknown {
            reason: "ajaxop 返回非 JSON，请只读回查 mylistings".into(),
        });
    };
    let ok = parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1);
    if ok {
        Ok(ApproveConfirmationOutcome::Accepted)
    } else {
        Ok(ApproveConfirmationOutcome::Unknown {
            reason: format!(
                "ajaxop 未返回明确 success=true（{}），不自动重试，请回查 mylistings",
                parsed
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn cny_wallet() -> VerifiedListingWallet {
        VerifiedListingWallet {
            steam_id: "76561198000011004".into(),
            currency: 23,
            steam_fee_percent: 0.05,
            publisher_fee_percent: 0.10,
            app_publisher_rate_verified: true,
            market_minimum: 1,
            currency_increment: 1,
            trade_max_balance: 1_800_000,
        }
    }

    fn jpy_wallet() -> VerifiedListingWallet {
        VerifiedListingWallet {
            steam_id: "76561198000011004".into(),
            currency: 8,
            steam_fee_percent: 0.05,
            publisher_fee_percent: 0.10,
            app_publisher_rate_verified: true,
            market_minimum: 200,
            currency_increment: 100,
            trade_max_balance: 27_000_000,
        }
    }

    #[test]
    fn fee_quote_and_target_price_multi_currency_precision() {
        let w_cny = cny_wallet();
        let q = fee_quote(30, &w_cny).unwrap();
        assert_eq!(q.seller_fen, 27);
        assert_eq!(q.steam_fee_fen, 1);
        assert_eq!(q.publisher_fee_fen, 2);
        assert_eq!(q.buyer_fen, 30);

        assert!(matches!(fee_quote(2, &w_cny), Err(ListingError::BelowMinimumPrice)));

        let w_jpy = jpy_wallet();
        let q_jpy = fee_quote(1000, &w_jpy).unwrap();
        assert_eq!(q_jpy.seller_fen, 600);
        assert_eq!(q_jpy.steam_fee_fen, 200);
        assert_eq!(q_jpy.publisher_fee_fen, 200);
        assert_eq!(q_jpy.buyer_fen, 1000);

        assert!(matches!(fee_quote(500, &w_jpy), Err(ListingError::BelowMinimumPrice)));

        let now = 1_795_500_000_000i64;
        let ob_jpy = OrderBookQuote {
            currency: 8,
            sell_fen: Some(1000),
            buy_fen: Some(800),
            buy_count: 5,
            quoted_at_ms: now - 1000,
        };
        let rule_cny_floor = ListingPricingRule {
            underprice_price: "0.01".into(),
            min_buyer_price: "50.00".into(),
            ..ListingPricingRule::default()
        };
        // Non-zero CNY floor on a foreign JPY wallet MUST fail closed with CurrencyMismatch!
        assert!(matches!(
            compute_target_buyer_fen(&ob_jpy, &rule_cny_floor, &w_jpy, None, now),
            Err(ListingError::CurrencyMismatch(_))
        ));

        let rule_jpy_ok = ListingPricingRule {
            underprice_price: "0.01".into(),
            min_buyer_price: "0".into(),
            buy_mode_enabled: false,
            ..ListingPricingRule::default()
        };
        let dec = compute_target_buyer_fen(&ob_jpy, &rule_jpy_ok, &w_jpy, None, now).unwrap();
        assert_eq!(dec.buyer_fen, 900);
        assert_eq!(dec.method, "undercut");

        // Currency mismatch in orderbook fails closed
        let ob_cny = OrderBookQuote {
            currency: 23,
            ..ob_jpy
        };
        assert!(matches!(
            compute_target_buyer_fen(&ob_cny, &rule_jpy_ok, &w_jpy, None, now),
            Err(ListingError::CurrencyMismatch(_))
        ));

        // verify_wallet_for_listing rejects unverified app publisher fee rate
        let unverified_wallet = SteamWalletProfile {
            steam_id: "76561198000011004".into(),
            currency: Some(23),
            balance_minor: Some(500),
            balance_fen: Some(500),
            delayed_balance_minor: None,
            steam_fee_percent: Some(0.05),
            publisher_fee_percent: Some(0.10),
            app_publisher_rate_verified: false,
            market_minimum: Some(1),
            currency_increment: Some(1),
            trade_max_balance: Some(1_800_000),
            market_blocked: false,
            market_reason: String::new(),
            checked_at: now,
        };
        assert!(matches!(
            verify_wallet_for_listing(&unverified_wallet),
            Err(ListingError::FeeUnverified(_))
        ));
    }

    #[test]
    fn unified_buy_order_10pct_and_lowest_fallback_pricing_rules() {
        let w = cny_wallet();
        let now = 1_795_500_000_000i64;
        let def = ListingPricingRule::default();
        assert_eq!(def.underprice_price, "0");
        assert!(def.buy_mode_enabled);
        assert_eq!(def.buy_mode_threshold_percent, 20);
        assert_eq!(def.buy_mode_min_buy_count, 1);

        // 1. Exact 20% spread (100 -> 80) with buy_count >= 1 -> buyOrder @ 80.
        let ob_20pct = OrderBookQuote {
            currency: 23,
            sell_fen: Some(100),
            buy_fen: Some(80),
            buy_count: 1,
            quoted_at_ms: now - 1000,
        };
        let d1 = compute_target_buyer_fen(&ob_20pct, &def, &w, None, now).unwrap();
        assert_eq!(d1.method, "buyOrder");
        assert_eq!(d1.buyer_fen, 80);

        // 2. Spread > 20% (100 -> 79, 21%) -> matches lowest @ 100 with default undercut=0.
        let ob_21pct = OrderBookQuote {
            buy_fen: Some(79),
            ..ob_20pct.clone()
        };
        let d2 = compute_target_buyer_fen(&ob_21pct, &def, &w, None, now).unwrap();
        assert_eq!(d2.method, "lowest");
        assert_eq!(d2.buyer_fen, 100);

        // 3. buy_count below min_buy_count -> falls back to lowest.
        let rule_min3 = ListingPricingRule {
            buy_mode_min_buy_count: 3,
            ..def.clone()
        };
        let d3 = compute_target_buyer_fen(&ob_20pct, &rule_min3, &w, None, now).unwrap();
        assert_eq!(d3.method, "lowest");
        assert_eq!(d3.buyer_fen, 100);

        // 4. Floor fallback: buy_fen (80) < floor (95) while lowest (100) >= 95 -> fallback to lowest (100).
        let ob_10pct = OrderBookQuote {
            buy_fen: Some(90),
            ..ob_20pct.clone()
        };
        let rule_floor95 = ListingPricingRule {
            min_buyer_price: "0.95".into(),
            ..def.clone()
        };
        let d4 = compute_target_buyer_fen(&ob_10pct, &rule_floor95, &w, None, now).unwrap();
        assert_eq!(d4.method, "lowest");
        assert_eq!(d4.buyer_fen, 100);

        // 5. Both buy_fen (90) and lowest (100) below floor (105) -> fail-closed BelowFloor.
        let rule_floor105 = ListingPricingRule {
            min_buyer_price: "1.05".into(),
            ..def
        };
        assert!(matches!(
            compute_target_buyer_fen(&ob_10pct, &rule_floor105, &w, None, now),
            Err(ListingError::BelowFloor {
                buyer_fen: 90,
                floor_fen: 105
            })
        ));
    }

    #[test]
    fn hmac_confirmation_query_and_strict_type3_matching() {
        let secret_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 20]);
        validate_identity_secret_b64(&secret_b64).unwrap();
        let params =
            confirmation_query("76561198000011004", &secret_b64, 1_795_500_000, "list").unwrap();
        assert_eq!(params.len(), 6);
        assert!(params[0].1.starts_with("android:"));
        assert_eq!(params[1], ("a".into(), "76561198000011004".into()));
        assert_eq!(params[5], ("tag".into(), "list".into()));

        let short_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 19]);
        assert!(validate_identity_secret_b64(&short_b64).is_err());

        let trade_offer_conf = MobileConfirmationItem {
            id: "1001".into(),
            nonce: "9001".into(),
            conf_type: 2,
            creator_id: Some("777777".into()),
            headline: "Trade Offer".into(),
            summary: vec![],
            timestamp_ms: None,
        };
        let exact_listing_conf = MobileConfirmationItem {
            id: "1003".into(),
            nonce: "9003".into(),
            conf_type: 3,
            creator_id: Some("777777".into()),
            headline: "Traymon Golden Box".into(),
            summary: vec![],
            timestamp_ms: None,
        };
        assert!(select_unique_market_confirmation(&[trade_offer_conf.clone()], "777777").is_err());
        let confs = [trade_offer_conf, exact_listing_conf.clone()];
        let picked = select_unique_market_confirmation(&confs, "777777").unwrap();
        assert_eq!(picked.id, "1003");

        // Duplicate type=3 with same creator_id where one is missing nonce MUST still fail closed!
        let missing_nonce_dup = MobileConfirmationItem {
            id: "1004".into(),
            nonce: String::new(),
            conf_type: 3,
            creator_id: Some("777777".into()),
            headline: "Duplicate Without Nonce".into(),
            summary: vec![],
            timestamp_ms: None,
        };
        let dup_confs = [exact_listing_conf, missing_nonce_dup];
        assert!(matches!(
            select_unique_market_confirmation(&dup_confs, "777777"),
            Err(ListingError::InvalidConfirmation(_))
        ));
    }

    #[tokio::test]
    async fn loopback_orderbook_sellitem_and_2fa_confirmation_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let sell_calls = Arc::new(AtomicUsize::new(0));
        let ajax_calls = Arc::new(AtomicUsize::new(0));
        let sell_calls_srv = sell_calls.clone();
        let ajax_calls_srv = ajax_calls.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sell_c = sell_calls_srv.clone();
                let ajax_c = ajax_calls_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, extra_hdr, body) = if path.starts_with("/ITwoFactorService/QueryTime/v1/") {
                        assert!(req.to_ascii_lowercase().contains("content-length: 0"));
                        ("200 OK", "", r#"{"response":{"server_time":"1795501700"}}"#.to_string())
                    } else if path.starts_with("/market/orderbook?") {
                        assert!(path.contains("5045040"));
                        ("200 OK", "", r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":350,"amtMaxBuyOrder":320,"cBuyOrders":4}}}"#.to_string())
                    } else if path == "/market/sellitem/" {
                        let idx = sell_c.fetch_add(1, Ordering::SeqCst);
                        if idx == 0 {
                            assert!(req.contains("appid=5045040"));
                            assert!(req.contains("price=300"));
                            ("200 OK", "", r#"{"success":true,"requires_confirmation":1,"needs_mobile_confirmation":true,"listingid":"555001"}"#.to_string())
                        } else {
                            ("502 Bad Gateway", "", "<html>502</html>".to_string())
                        }
                    } else if path.starts_with("/mobileconf/getlist?") {
                        ("200 OK", "", r#"{"success":true,"conf":[{"id":"900","nonce":"111","type":2,"creator_id":"555001","headline":"Trade Offer"},{"id":"901","nonce":"222","type":3,"creator_id":"555001","headline":"Traymon Golden Box"}]}"#.to_string())
                    } else if path.starts_with("/mobileconf/ajaxop?") {
                        let idx = ajax_c.fetch_add(1, Ordering::SeqCst);
                        if idx == 0 {
                            assert!(path.contains("op=allow") && path.contains("cid=901") && path.contains("ck=222"));
                            ("200 OK", "", r#"{"success":true}"#.to_string())
                        } else if idx == 1 {
                            ("502 Bad Gateway", "", "<html>502</html>".to_string())
                        } else {
                            // 302 redirect on ajaxop MUST NOT be followed!
                            ("302 Found", "Location: /mobileconf/ajaxop?op=allow&cid=901\r\n", String::new())
                        }
                    } else {
                        ("404 Not Found", "", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{extra_hdr}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let steam_id = "76561198000011004";
        let cookie = "sessionid=abc1234567890def; steamLoginSecure=76561198000011004%7C%7Ctok";
        let secret_b64 = base64::engine::general_purpose::STANDARD.encode([0x55u8; 20]);

        let ob = read_order_book(
            steam_id,
            "Traymon Golden Box",
            23,
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(ob.currency, 23);
        assert_eq!(ob.sell_fen, Some(350));

        let res1 = submit_sell_item(
            steam_id,
            "abc1234567890def",
            "519763784268269595",
            300,
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(
            res1,
            SellItemOutcome::Accepted {
                listing_id: Some("555001".into()),
                requires_confirmation: true,
                confirmation_kind: Some("mobile".into()),
            }
        );

        let res2 = submit_sell_item(
            steam_id,
            "abc1234567890def",
            "519763784268269595",
            300,
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert!(matches!(res2, SellItemOutcome::Unknown { .. }));
        assert_eq!(sell_calls.load(Ordering::SeqCst), 2);

        let _offset = query_steam_time_offset(steam_id, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        let confs = fetch_mobile_confirmations(
            steam_id,
            &secret_b64,
            1_795_501_700,
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        let picked = select_unique_market_confirmation(&confs, "555001").unwrap();
        assert_eq!(picked.id, "901");

        let ap1 = approve_mobile_confirmation(
            steam_id,
            &secret_b64,
            1_795_501_701,
            &confs,
            "555001",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(ap1, ApproveConfirmationOutcome::Accepted);

        let ap2 = approve_mobile_confirmation(
            steam_id,
            &secret_b64,
            1_795_501_702,
            &confs,
            "555001",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert!(matches!(ap2, ApproveConfirmationOutcome::Unknown { .. }));

        // 302 redirect on ajaxop MUST NOT be followed (single call only -> Unknown)
        let ap3 = approve_mobile_confirmation(
            steam_id,
            &secret_b64,
            1_795_501_703,
            &confs,
            "555001",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert!(matches!(ap3, ApproveConfirmationOutcome::Unknown { .. }));
        assert_eq!(ajax_calls.load(Ordering::SeqCst), 3);

        server.abort();
    }

    #[tokio::test]
    async fn submit_cancel_listing_handles_200_400_500_single_shot() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let calls = Arc::new(AtomicUsize::new(0));
        let c1 = calls.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let c_srv = c1.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let n = c_srv.fetch_add(1, Ordering::SeqCst);
                    let (status, body) = match n {
                        0 => ("200 OK", "[]"),
                        1 => (
                            "400 Bad Request",
                            r#"{"success":false,"message":"listing not found"}"#,
                        ),
                        _ => ("500 Internal Server Error", "oops"),
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let gate = SteamRequestGate::new(0, 0, 0, 100);
        let sid = "76561198000000041";
        let cookie = "sessionid=abc123; steamLoginSecure=tok";

        let r1 = submit_cancel_listing(
            sid,
            "abc123",
            "888001",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(r1, CancelListingOutcome::Removed);

        let r2 = submit_cancel_listing(
            sid,
            "abc123",
            "888002",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert!(matches!(r2, CancelListingOutcome::Rejected { .. }));

        let r3 = submit_cancel_listing(
            sid,
            "abc123",
            "888003",
            cookie,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert!(matches!(r3, CancelListingOutcome::Unknown { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        server.abort();
    }

    #[test]
    fn validate_supported_sell_app_context_supports_a3_and_bos_and_rejects_others() {
        assert!(validate_supported_sell_app_context(A3_STEAM_APP_ID, "2").is_ok());
        assert!(validate_supported_sell_app_context(crate::BOS_STEAM_APP_ID, "2").is_ok());
        assert!(validate_supported_sell_app_context(3_678_970, "2").is_err());
        assert!(validate_supported_sell_app_context(730, "2").is_err());
        assert!(validate_supported_sell_app_context(570, "2").is_err());
        assert!(validate_supported_sell_app_context(A3_STEAM_APP_ID, "6").is_err());
        assert!(validate_supported_sell_app_context(crate::BOS_STEAM_APP_ID, "6").is_err());

        // Multi-AppID order matching enforces exact app_id binding (no cross-game confusion).
        let bos_rec = SteamMarketListingRecord {
            listing_id: "991122".into(),
            state: "listed".into(),
            steamid: Some("76561198000000101".into()),
            appid: i64::from(crate::BOS_STEAM_APP_ID),
            contextid: "2".into(),
            assetid: "445566".into(),
            classid: "9".into(),
            instanceid: "0".into(),
            name: "Iron Sword".into(),
            hash: "Iron Sword".into(),
            created_at: 1_796_800_000_000,
            amount: 1,
            seller_fen: 100,
            fee_fen: 15,
            currency: 23,
        };
        let bos_expected = ExpectedListingOrder {
            app_id: crate::BOS_STEAM_APP_ID,
            steam_id: "76561198000000101".into(),
            asset_id: "445566".into(),
            hash: "Iron Sword".into(),
            amount: 1,
            seller_fen: 100,
            steam_fee_fen: 5,
            publisher_fee_fen: 10,
            currency: 23,
            listing_id: Some("991122".into()),
        };
        assert!(matches_order(&bos_rec, &bos_expected));

        let mut wrong_app = bos_expected.clone();
        wrong_app.app_id = A3_STEAM_APP_ID;
        assert!(!matches_order(&bos_rec, &wrong_app));

        // Readonly community path allowlist accepts BoS 5367810/2 and still blocks TBH/CS2.
        let sid = "76561198000000101";
        assert!(crate::validate_readonly_community_path(
            &format!("/inventory/{sid}/5367810/2?l=english&count=2000"),
            sid
        )
        .is_ok());
        assert!(crate::build_price_overview_path_for_app(crate::BOS_STEAM_APP_ID, 23, "Iron Sword")
            .and_then(|p| crate::validate_readonly_community_path(&p, sid))
            .is_ok());
        assert!(crate::validate_readonly_community_path(
            &format!("/inventory/{sid}/730/2?l=english&count=2000"),
            sid
        )
        .is_err());
        assert_eq!(
            crate::market_prices_db_filename_for_app(A3_STEAM_APP_ID),
            "market-prices.sqlite"
        );
        assert_eq!(
            crate::market_prices_db_filename_for_app(crate::BOS_STEAM_APP_ID),
            "market-prices-5367810.sqlite"
        );
    }
}
