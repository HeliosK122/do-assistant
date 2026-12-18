use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

fn val_i64(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| value.as_str()?.parse().ok())
}

pub const ORDERBOOK_MAX_AGE_MS: i64 = 300_000;
pub const ORDERBOOK_MAX_FUTURE_SKEW_MS: i64 = 5_000;

#[derive(Debug, Error)]
pub enum ListingError {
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
}

pub type ListingResult<T> = std::result::Result<T, ListingError>;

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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketFeeQuote {
    pub seller_fen: i64,
    pub buyer_fen: i64,
    pub requested_buyer_fen: i64,
    pub steam_fee_fen: i64,
    pub publisher_fee_fen: i64,
}

/// M4: Dynamic Steam Community Market fee calculator matching Cyber `market-money.mjs` (`feeQuote`)
/// and Steam `economy_common.js` (`ToValidMarketPrice` / `CalculateFee`) 1:1 across all currencies.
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
            underprice_price: "0.01".into(),
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 5,
            buy_mode_min_buy_count: 1,
            min_buyer_price: "0".into(),
            max_drop_percent: 0,
        }
    }
}

impl ListingPricingRule {
    pub fn from_policy_value(policy: Option<&Value>) -> Self {
        let mut out = Self::default();
        let Some(pricing) = policy
            .and_then(|p| p.get("pricing").or(Some(p)))
            .and_then(Value::as_object)
        else {
            return out;
        };
        if let Some(s) = pricing.get("underpricePrice").and_then(Value::as_str) {
            if parse_price_minor_allow_zero(s).is_some() {
                out.underprice_price = s.trim().to_string();
            }
        }
        if let Some(b) = pricing.get("buyModeEnabled").and_then(Value::as_bool) {
            out.buy_mode_enabled = b;
        }
        if let Some(v) = pricing.get("buyModeThresholdPercent").and_then(val_i64) {
            out.buy_mode_threshold_percent = v.clamp(0, 100);
        }
        if let Some(v) = pricing.get("buyModeMinBuyCount").and_then(val_i64) {
            out.buy_mode_min_buy_count = v.max(1);
        }
        if let Some(s) = pricing.get("minBuyerPrice").and_then(Value::as_str) {
            if parse_price_minor_allow_zero(s).is_some() {
                out.min_buyer_price = s.trim().to_string();
            }
        }
        if let Some(v) = pricing.get("maxDropPercent").and_then(val_i64) {
            out.max_drop_percent = v.clamp(0, 100);
        }
        out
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

/// M5 + RC-03: Cyber `targetFen` + `nativeRule` parity (zero threshold markup; foreign wallets
/// strictly use their own `currency_increment` instead of CNY fen rules).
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

    // Cyber `nativeRule`: foreign currencies NEVER inherit CNY fen underprice/minBuyerPrice.
    let (under_minor, min_buyer_minor) = if wallet.currency == 23 {
        let under = parse_price_minor_allow_zero(&rule.underprice_price)
            .ok_or_else(|| ListingError::InvalidQuote("underpricePrice 格式无效".into()))?;
        let min_b = parse_price_minor_allow_zero(&rule.min_buyer_price)
            .ok_or_else(|| ListingError::InvalidQuote("minBuyerPrice 格式无效".into()))?;
        (under, min_b)
    } else {
        (wallet.currency_increment, 0)
    };

    let mut target = lowest.saturating_sub(under_minor);
    let mut method = if under_minor > 0 {
        "undercut".to_string()
    } else {
        "lowest".to_string()
    };

    let buy_fen = quote.buy_fen.filter(|&v| v >= 1);
    let enough_orders = quote.buy_count >= rule.buy_mode_min_buy_count;
    if rule.buy_mode_enabled && enough_orders {
        if let Some(bf) = buy_fen {
            let gap_percent = ((lowest - bf) as f64) * 100.0 / (lowest as f64);
            if gap_percent <= (rule.buy_mode_threshold_percent as f64) {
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
    // Align with minimum valid currency step so `fee_quote` receives a clean positive amount.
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
    let buyer_fen = target.max(min_valid_buyer).max(1);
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
