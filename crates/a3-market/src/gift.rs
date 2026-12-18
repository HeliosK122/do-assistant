//! Steam Community Market batch purchase (TF2 Mann Co. Key / Steam Sack of Gems)
//! and one-way Trade Offer gifting protocol primitives.
//!
//! Safety invariants:
//! - Whitelist strictly limited to `(440, "2", "Mann Co. Supply Crate Key")` and
//!   `(753, "6", "753-Sack of Gems")`.
//! - All HTTP calls travel exclusively through `ProxySpec` + `SteamRequestGate`.
//! - Write endpoints (`createbuyorder`, `cancelbuyorder`, `tradeoffer/new/send`) never follow
//!   3xx redirects and never auto-retry unknown outcomes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use a3_proxy::{AccountHttpClient, ProxySpec};
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::{form_urlencoded, Url};

use crate::community::{
    community_request, extract_assigned_json, parse_retry_after_ms, parse_ssr_route_data_queries,
    sanitize_proxy_error, CommunityError, SteamRequestGate, COMMUNITY_USER_AGENT,
};
use crate::listing::{
    confirmation_query, currency_id, parse_price_minor_allow_zero, ApproveConfirmationOutcome,
    ListingError, ListingResult, MobileConfirmationItem,
};

pub const STEAM_WEB_API_ORIGIN: &str = "https://api.steampowered.com";
pub const STEAM_ID64_BASE: u64 = 76_561_197_960_265_728;
pub const MARKET_CONFIRMATION_TYPE_TRADE_OFFER: i64 = 2;
pub const MARKET_CONFIRMATION_TYPE_BUY_ORDER: i64 = 12;

const MAX_GIFT_INVENTORY_PAGES: usize = 30;
/// Process-wide live marker set once Steam returns HTTP 404 on retired `/market/userbillinginfo`
/// (only consulted when `base_origin_override.is_none()` so loopback fixtures stay deterministic).
static LIVE_USERBILLINGINFO_RETIRED: AtomicBool = AtomicBool::new(false);
const MAX_GIFT_HISTORY_PAGES: usize = 5;
const MAX_ECON_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GiftProduct {
    Key,
    Gems,
}

impl GiftProduct {
    pub fn parse(raw: &str) -> ListingResult<Self> {
        match raw.trim() {
            "key" => Ok(Self::Key),
            "gems" => Ok(Self::Gems),
            _ => Err(ListingError::InvalidQuote("请选择钥匙或一袋宝石".into())),
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Gems => "gems",
        }
    }

    pub fn appid(self) -> u32 {
        match self {
            Self::Key => 440,
            Self::Gems => 753,
        }
    }

    pub fn contextid(self) -> &'static str {
        match self {
            Self::Key => "2",
            Self::Gems => "6",
        }
    }

    pub fn market_hash_name(self) -> &'static str {
        match self {
            Self::Key => "Mann Co. Supply Crate Key",
            Self::Gems => "753-Sack of Gems",
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Key => "曼恩公司供应商钥匙",
            Self::Gems => "一袋宝石",
        }
    }

    pub fn all() -> [Self; 2] {
        [Self::Key, Self::Gems]
    }
}

pub fn is_valid_numeric_id(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    (1..=20).contains(&bytes.len())
        && bytes[0].is_ascii_digit()
        && bytes[0] != b'0'
        && bytes.iter().all(|b| b.is_ascii_digit())
}

pub fn is_valid_steam_id_17(raw: &str) -> bool {
    raw.len() == 17 && raw.starts_with("7656119") && raw.bytes().all(|b| b.is_ascii_digit())
}

pub fn is_valid_session_id(raw: &str) -> bool {
    (12..=64).contains(&raw.len()) && raw.bytes().all(|b| b.is_ascii_alphanumeric())
}

fn val_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn val_id_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => {
            let t = s.trim();
            is_valid_numeric_id(t).then(|| t.to_string())
        }
        Value::Number(n) => n
            .as_u64()
            .filter(|&u| u > 0)
            .map(|u| u.to_string())
            .filter(|s| is_valid_numeric_id(s)),
        _ => None,
    }
}

/// Sanitizes Steam response messages to prevent leaking cookies, tokens, or JWTs.
pub fn sanitize_gift_message(raw: &str) -> String {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("steamloginsecure")
        || lower.contains("sessionid")
        || lower.contains("identity_secret")
        || lower.contains("identitysecret")
        || lower.contains("access_token")
        || lower.contains("refresh_token")
        || lower.contains("bearer ")
        || lower.contains("eyjhbgcioi")
    {
        return "Steam 错误详情包含会话数据，已隐藏".into();
    }
    let mut out = String::with_capacity(raw.len().min(400));
    let mut in_tag = false;
    for ch in raw.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            c if !in_tag => {
                if c.is_control() {
                    out.push(' ');
                } else {
                    out.push(c);
                }
            }
            _ => {}
        }
        if out.chars().count() >= 400 {
            break;
        }
    }
    out.trim().to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ParsedTradeLink {
    pub steamid: String,
    pub partner: String,
    pub token: String,
}

pub fn parse_trade_link(raw: &str) -> ListingResult<ParsedTradeLink> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return Err(ListingError::InvalidQuote("请输入有效的 Steam 交易链接".into()));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|_| ListingError::InvalidQuote("请输入 Steam 交易链接".into()))?;
    if parsed.scheme() != "https"
        || parsed.host_str() != Some("steamcommunity.com")
        || parsed.port().is_some()
        || parsed.path() != "/tradeoffer/new/"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ListingError::InvalidQuote("交易链接格式无效".into()));
    }
    let pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
    keys.sort_unstable();
    if keys != ["partner", "token"] {
        return Err(ListingError::InvalidQuote("交易链接格式无效".into()));
    }
    let partner = pairs
        .iter()
        .find(|(k, _)| k == "partner")
        .map(|(_, v)| v.as_str())
        .unwrap_or("");
    let token = pairs
        .iter()
        .find(|(k, _)| k == "token")
        .map(|(_, v)| v.as_str())
        .unwrap_or("");
    let partner_u64 = partner
        .parse::<u64>()
        .ok()
        .filter(|&n| (1..=4_294_967_295).contains(&n) && partner.as_bytes()[0] != b'0')
        .ok_or_else(|| ListingError::InvalidQuote("交易链接的账号无效".into()))?;
    if !(6..=64).contains(&token.len())
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(ListingError::InvalidQuote("交易链接的 token 无效".into()));
    }
    let steamid = (STEAM_ID64_BASE + partner_u64).to_string();
    Ok(ParsedTradeLink {
        steamid,
        partner: partner.to_string(),
        token: token.to_string(),
    })
}

pub fn extract_steam_access_token(cookies_header: &str, expected_steam_id: &str) -> ListingResult<String> {
    for part in cookies_header.split(';') {
        let trimmed = part.trim();
        let Some((name, val)) = trimmed.split_once('=') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("steamLoginSecure") {
            let decoded = url::form_urlencoded::parse(format!("v={}", val.trim()).as_bytes())
                .next()
                .map(|(_, v)| v.into_owned())
                .unwrap_or_else(|| val.trim().to_string());
            let Some((sid, tok)) = decoded.split_once("||") else {
                return Err(ListingError::Community(CommunityError::SessionInvalid(
                    "交易会话缺少有效的 access_token".into(),
                )));
            };
            if sid != expected_steam_id {
                return Err(ListingError::Community(CommunityError::SessionInvalid(
                    "交易会话 SteamID 与目标账号不一致".into(),
                )));
            }
            if !(8..=8192).contains(&tok.len())
                || !tok
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            {
                return Err(ListingError::Community(CommunityError::SessionInvalid(
                    "交易会话 access_token 格式无效".into(),
                )));
            }
            return Ok(tok.to_string());
        }
    }
    Err(ListingError::Community(CommunityError::SessionInvalid(
        "交易会话不可用（缺少 steamLoginSecure）".into(),
    )))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftWalletInfo {
    pub steamid: String,
    pub currency: i64,
    pub balance_fen: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delayed_balance_fen: Option<i64>,
    pub increment: i64,
    pub minimum: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_country: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftBillingInfo {
    pub country: String,
    pub currency: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftOrderBookQuote {
    pub unit_fen: i64,
    pub available: i64,
    pub currency: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftInventoryItem {
    pub steamid: String,
    pub product: String,
    pub appid: u32,
    pub contextid: String,
    pub assetid: String,
    pub hash: String,
    pub name: String,
    pub amount: i64,
    pub tradable: bool,
    pub restriction: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tradable_after_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenBuyOrder {
    pub buy_orderid: String,
    pub appid: u32,
    pub hash: String,
    pub price: Option<i64>,
    pub quantity: Option<i64>,
    pub quantity_remaining: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftResponseSummary {
    pub status: u16,
    pub format: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub need_confirmation: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub challenge_id: Option<String>,
}

impl GiftResponseSummary {
    pub fn from_json(data: &Value, status: u16) -> Self {
        let result = match data.get("success") {
            Some(Value::Bool(true)) => Some(1),
            Some(Value::Bool(false)) => Some(0),
            Some(v) => val_i64(v).filter(|&n| (0..=1000).contains(&n)),
            None => None,
        };
        let message = data
            .get("message")
            .and_then(Value::as_str)
            .map(sanitize_gift_message)
            .filter(|s| !s.is_empty());
        let order_id = data.get("buy_orderid").and_then(val_id_string);
        let need_confirmation = data
            .get("need_confirmation")
            .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
            .unwrap_or(false);
        let challenge_id = data
            .pointer("/confirmation/confirmation_id")
            .and_then(val_id_string);
        Self {
            status,
            format: "json".into(),
            result,
            message,
            order_id,
            need_confirmation,
            challenge_id,
        }
    }

    pub fn is_purchase_challenge(&self) -> bool {
        self.status == 406
            && self.result == Some(22)
            && self.need_confirmation
            && self
                .challenge_id
                .as_deref()
                .is_some_and(is_valid_numeric_id)
    }

    /// True when Steam returned an explicit JSON rejection indicating the recipient already
    /// reached Steam's pending incoming trade offer cap (still requires read-only GetTradeOffers
    /// verification before transitioning from `unknown` to `held`).
    pub fn is_recipient_pending_offer_limit(&self) -> bool {
        if self.status < 400 || self.format != "json" {
            return false;
        }
        let Some(msg) = self.message.as_deref() else {
            return false;
        };
        let low = msg.to_ascii_lowercase();
        (low.contains("too many") && low.contains("pending") && low.contains("offer"))
            || (low.contains("maximum number") && low.contains("trade offer"))
            || (low.contains("max number") && low.contains("trade offer"))
            || (low.contains("exceeded the maximum number of") && low.contains("offer"))
    }

    /// True when transport failed strictly BEFORE dispatching the HTTP request (`reqwest::Error::is_connect()`
    /// -> `http_connect_error`, or `pre_dispatch_io_error`). Never matches timeouts, mid-stream resets, or
    /// HTTP responses; still requires full non-truncated read-only `GetTradeOffers` verification before
    /// transitioning a gift row from `unknown` to `held`.
    pub fn is_connect_before_send(&self) -> bool {
        if self.status != 0 || self.format != "network" {
            return false;
        }
        let Some(msg) = self.message.as_deref() else {
            return false;
        };
        let low = msg.to_ascii_lowercase();
        low.contains("http_connect_error") || low.contains("pre_dispatch_io_error")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PurchasedReceipt {
    pub assetid: String,
    pub amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BuyOrderStatusReply {
    pub success_code: i64,
    pub receipts: Option<Vec<PurchasedReceipt>>,
    pub filled_quantity: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftPurchaseHistoryEntry {
    pub purchase_id: String,
    pub listing_id: String,
    pub assetid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_assetid: Option<String>,
    pub amount: i64,
    pub spent_fen: i64,
    pub currency: i64,
    pub sold_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftPurchaseHistoryProof {
    pub quantity: i64,
    pub spent_fen: i64,
    pub receipts: Vec<PurchasedReceipt>,
    pub entries: Vec<GiftPurchaseHistoryEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftTargetIdentity {
    pub steamid: String,
    pub name: String,
    pub escrow_days: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GiftOfferAsset {
    pub product: String,
    pub appid: u32,
    pub contextid: String,
    pub assetid: String,
    pub amount: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub inventory_amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CreateBuyOrderOutcome {
    Created {
        order_id: String,
        summary: GiftResponseSummary,
    },
    NeedConfirmation {
        challenge_id: String,
        summary: GiftResponseSummary,
    },
    Rejected {
        summary: GiftResponseSummary,
    },
    Unknown {
        summary: GiftResponseSummary,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SendGiftOfferOutcome {
    Sent {
        offer_id: String,
        needs_mobile_confirmation: bool,
        needs_email_confirmation: bool,
    },
    Unknown {
        summary: GiftResponseSummary,
    },
}

pub fn parse_gift_reserve_minor(raw: &str, increment: i64) -> ListingResult<i64> {
    let t = raw.trim();
    let amount = if t.is_empty() || t == "0" || t == "0.0" || t == "0.00" {
        0
    } else {
        parse_price_minor_allow_zero(t)
            .ok_or_else(|| ListingError::InvalidQuote("保留余额格式无效".into()))?
    };
    if increment < 1 || amount % increment != 0 {
        return Err(ListingError::InvalidQuote(
            "保留余额不符合该钱包币种的金额步长".into(),
        ));
    }
    Ok(amount)
}

pub fn compute_gift_affordable(balance_fen: i64, unit_fen: i64, reserve_fen: i64) -> ListingResult<(i64, i64)> {
    if reserve_fen < 0 || unit_fen < 1 {
        return Err(ListingError::InvalidQuote("采购金额无效".into()));
    }
    let available = balance_fen.saturating_sub(reserve_fen).max(0);
    let quantity = (available / unit_fen).min(100);
    let total_fen = quantity
        .checked_mul(unit_fen)
        .ok_or_else(|| ListingError::InvalidQuote("采购金额溢出".into()))?;
    Ok((quantity, total_fen))
}

pub fn assert_gift_quote_matches_wallet(quote: &GiftOrderBookQuote, wallet: &GiftWalletInfo) -> ListingResult<()> {
    if quote.currency != wallet.currency
        || quote.unit_fen < wallet.minimum
        || quote.unit_fen % wallet.increment != 0
    {
        return Err(ListingError::InvalidQuote(
            "最低卖价币种或价格步长与钱包不一致".into(),
        ));
    }
    Ok(())
}

pub fn select_unique_confirmation_by_type<'a>(
    confirmations: &'a [MobileConfirmationItem],
    expected_type: i64,
    expected_creator_id: &str,
) -> ListingResult<Option<&'a MobileConfirmationItem>> {
    if !is_valid_numeric_id(expected_creator_id) {
        return Err(ListingError::InvalidConfirmation("确认目标编号无效".into()));
    }
    let matches: Vec<&MobileConfirmationItem> = confirmations
        .iter()
        .filter(|c| {
            c.conf_type == expected_type
                && c.creator_id.as_deref() == Some(expected_creator_id)
                && is_valid_numeric_id(&c.id)
                && !c.nonce.trim().is_empty()
        })
        .collect();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(Some(matches[0])),
        _ => Err(ListingError::InvalidConfirmation("对应确认事项不唯一".into())),
    }
}

/// Reads live Steam wallet info via `/market/userbillinginfo` with read-only fallback to `/my/inventory/`.
pub async fn read_gift_wallet(
    steam_id: &str,
    expected_currency: Option<i64>,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftWalletInfo> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    let mut wallet_val: Option<Value> = None;
    let mut verified_billing_country: Option<String> = None;
    let skip_retired_billing =
        base_origin_override.is_none() && LIVE_USERBILLINGINFO_RETIRED.load(Ordering::Relaxed);
    let mut billing_endpoint_404 = skip_retired_billing;
    let mut last_detail = Vec::new();
    let probes: &[(&str, &str)] = if skip_retired_billing {
        &[("inventory", "/my/inventory/")]
    } else {
        &[
            ("billing", "/market/userbillinginfo"),
            ("inventory", "/my/inventory/"),
        ]
    };
    for &(source, path) in probes {
        let reply = match community_request(
            steam_id,
            Method::GET,
            path,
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
            Err(e @ CommunityError::Throttled { .. })
            | Err(e @ CommunityError::GateThrottled { .. })
            | Err(e @ CommunityError::Cancelled(_))
            | Err(e @ CommunityError::SessionInvalid(_)) => {
                return Err(ListingError::Community(e));
            }
            Err(_) => {
                last_detail.push(format!(
                    "{}网络请求失败",
                    if source == "billing" { "账单接口" } else { "库存页面" }
                ));
                continue;
            }
        };
        if reply.status != 200 {
            if source == "billing" && reply.status == 404 {
                billing_endpoint_404 = true;
                if base_origin_override.is_none() {
                    LIVE_USERBILLINGINFO_RETIRED.store(true, Ordering::Relaxed);
                }
            }
            last_detail.push(format!(
                "{} HTTP {}",
                if source == "billing" { "账单接口" } else { "库存页面" },
                reply.status
            ));
            continue;
        }
        let parsed_billing_doc = if source == "billing" {
            serde_json::from_str::<Value>(&reply.body).ok()
        } else {
            None
        };
        let candidate = if source == "billing" {
            parsed_billing_doc
                .as_ref()
                .and_then(|v| v.get("wallet_info").cloned())
        } else {
            extract_assigned_json(&reply.body, "g_rgWalletInfo")
        };
        if let Some(c) = candidate.filter(|v| v.is_object()) {
            let has_cur = c.get("wallet_currency").and_then(val_i64).is_some();
            let has_bal = c
                .get("wallet_balance_cents")
                .or_else(|| c.get("wallet_balance"))
                .and_then(val_i64)
                .is_some();
            if has_cur && has_bal {
                if let Some(raw_cur) = c.get("wallet_currency").and_then(val_i64).and_then(currency_id)
                {
                    if source == "billing" {
                        if let Some(doc) = parsed_billing_doc.as_ref() {
                            if let Ok(info) = parse_billing_from_userbillinginfo(doc, raw_cur) {
                                verified_billing_country = Some(info.country);
                            }
                        }
                    } else if billing_endpoint_404 {
                        // Reuse the just-fetched `/my/inventory/` HTML when `/market/userbillinginfo` returned 404.
                        if let Ok(info) = parse_billing_from_wallet_html(&reply.body, raw_cur) {
                            verified_billing_country = Some(info.country);
                        }
                    }
                }
                wallet_val = Some(c);
                break;
            }
        }
        last_detail.push(format!(
            "{}缺少钱包数据",
            if source == "billing" { "账单接口" } else { "库存页面" }
        ));
    }
    let w = wallet_val.ok_or_else(|| {
        ListingError::WalletUnverified(format!(
            "采购钱包读取失败（{}），请检查账号连接与网络后重试",
            last_detail.join("，")
        ))
    })?;
    let raw_cur = w
        .get("wallet_currency")
        .and_then(val_i64)
        .ok_or_else(|| ListingError::WalletUnverified("缺少钱包币种".into()))?;
    let currency = currency_id(raw_cur)
        .ok_or_else(|| ListingError::WalletUnverified("钱包币种无效".into()))?;
    if expected_currency.is_some_and(|exp| exp != currency) {
        return Err(ListingError::WalletUnverified(
            "钱包币种发生变化或余额无法核实".into(),
        ));
    }
    let balance_fen = w
        .get("wallet_balance_cents")
        .or_else(|| w.get("wallet_balance"))
        .and_then(val_i64)
        .filter(|&n| n >= 0)
        .ok_or_else(|| ListingError::WalletUnverified("钱包余额无法核实".into()))?;
    let delayed_balance_fen = w
        .get("wallet_delayed_balance_cents")
        .and_then(val_i64)
        .filter(|&n| n >= 0)
        .or_else(|| {
            w.get("wallet_delayed_balance")
                .and_then(val_i64)
                .filter(|&n| n >= 0)
        });
    // Older CNY responses omit denomination fields; foreign currencies must always report explicit rules.
    let increment = w
        .get("wallet_currency_increment")
        .and_then(val_i64)
        .or(if currency == 23 { Some(1) } else { None })
        .filter(|&n| n >= 1)
        .ok_or_else(|| ListingError::WalletUnverified("该币种的 Steam 价格步长尚未核实".into()))?;
    let minimum = w
        .get("wallet_market_minimum")
        .and_then(val_i64)
        .or(if currency == 23 { Some(1) } else { None })
        .filter(|&n| n >= 1)
        .ok_or_else(|| ListingError::WalletUnverified("该币种的 Steam 最低金额尚未核实".into()))?;
    Ok(GiftWalletInfo {
        steamid: steam_id.to_string(),
        currency,
        balance_fen,
        delayed_balance_fen,
        increment,
        minimum,
        billing_country: verified_billing_country,
    })
}

fn is_valid_iso_country(country: &str) -> bool {
    country.len() == 2 && country.bytes().all(|b| b.is_ascii_uppercase())
}

fn parse_billing_from_userbillinginfo(
    parsed: &Value,
    expected_currency: i64,
) -> ListingResult<GiftBillingInfo> {
    let req_billing = parsed.get("require_billing_info").and_then(Value::as_bool);
    let wcur = parsed
        .pointer("/wallet_info/wallet_currency")
        .and_then(val_i64);
    let country = parsed
        .get("country_code")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let add_tax = parsed
        .pointer("/tax_rate/tradefee_addtax")
        .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
        .unwrap_or(false);
    let tax_rate = parsed
        .pointer("/tax_rate/tradefee_taxrate")
        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .unwrap_or(0.0);
    if req_billing != Some(false)
        || wcur != Some(expected_currency)
        || !is_valid_iso_country(country)
        || (add_tax && tax_rate != 0.0)
    {
        return Err(ListingError::WalletUnverified(
            "采购账单币种不一致，或需在 Steam 补充资料 / 处理额外税费".into(),
        ));
    }
    Ok(GiftBillingInfo {
        country: country.to_string(),
        currency: expected_currency,
    })
}

/// Fallback parser when Steam's `/market/userbillinginfo` endpoint returns HTTP 404.
/// Extracts `wallet_country` & `wallet_currency` from embedded `g_rgWalletInfo` HTML.
fn parse_billing_from_wallet_html(
    html: &str,
    expected_currency: i64,
) -> ListingResult<GiftBillingInfo> {
    if html.contains("g_bRequireBillingInfo = true")
        || html.contains("g_bRequireBillingInfo=true")
    {
        return Err(ListingError::WalletUnverified(
            "采购账单币种不一致，或需在 Steam 补充资料 / 处理额外税费".into(),
        ));
    }
    let w = extract_assigned_json(html, "g_rgWalletInfo")
        .filter(|v| v.is_object())
        .ok_or_else(|| ListingError::WalletUnverified("采购账单页面缺少 g_rgWalletInfo".into()))?;
    let wcur = w.get("wallet_currency").and_then(val_i64);
    let country = w
        .get("wallet_country")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if wcur != Some(expected_currency) || !is_valid_iso_country(country) {
        return Err(ListingError::WalletUnverified(
            "采购账单币种不一致，或钱包国家代码无法核实".into(),
        ));
    }
    Ok(GiftBillingInfo {
        country: country.to_string(),
        currency: expected_currency,
    })
}

pub async fn read_gift_billing(
    steam_id: &str,
    expected_currency: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftBillingInfo> {
    let skip_retired_billing =
        base_origin_override.is_none() && LIVE_USERBILLINGINFO_RETIRED.load(Ordering::Relaxed);
    let billing_status = if skip_retired_billing {
        404
    } else {
        let reply = community_request(
            steam_id,
            Method::GET,
            "/market/userbillinginfo",
            cookies_header,
            proxy,
            gate,
            base_origin_override,
            false,
            &[],
            None,
        )
        .await?;
        if reply.status == 200 {
            let parsed: Value = serde_json::from_str(&reply.body)
                .map_err(|_| ListingError::WalletUnverified("采购账单响应非 JSON".into()))?;
            return parse_billing_from_userbillinginfo(&parsed, expected_currency);
        }
        if reply.status == 404 && base_origin_override.is_none() {
            LIVE_USERBILLINGINFO_RETIRED.store(true, Ordering::Relaxed);
        }
        reply.status
    };
    // Steam retired `/market/userbillinginfo` with HTTP 404; fall back to `g_rgWalletInfo` HTML.
    if billing_status == 404 {
        let mut last_err = None;
        for fallback_path in ["/my/inventory/", "/market/"] {
            let fb = community_request(
                steam_id,
                Method::GET,
                fallback_path,
                cookies_header,
                proxy,
                gate,
                base_origin_override,
                false,
                &[],
                None,
            )
            .await?;
            if fb.status != 200 {
                last_err = Some(ListingError::Community(CommunityError::HttpStatus {
                    status: fb.status,
                    detail: "采购账单回退页面读取失败".into(),
                }));
                continue;
            }
            match parse_billing_from_wallet_html(&fb.body, expected_currency) {
                Ok(info) => return Ok(info),
                Err(e) => last_err = Some(e),
            }
        }
        return Err(last_err.unwrap_or_else(|| {
            ListingError::Community(CommunityError::HttpStatus {
                status: 404,
                detail: "采购账单信息读取失败".into(),
            })
        }));
    }
    Err(ListingError::Community(CommunityError::HttpStatus {
        status: billing_status,
        detail: "采购账单信息读取失败".into(),
    }))
}

pub fn build_gift_orderbook_path(product: GiftProduct) -> String {
    let qp = json!([product.appid(), product.market_hash_name()]).to_string();
    let qs: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("q", "Load")
        .append_pair("qp", &qp)
        .finish();
    format!("/market/orderbook?{qs}")
}

/// Parses Steam `/market/orderbook?q=Load&qp=[appid,hash]` including flat `rgCompactSellOrders` pairs.
pub async fn read_gift_orderbook(
    steam_id: &str,
    product: GiftProduct,
    expected_currency: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftOrderBookQuote> {
    let path = build_gift_orderbook_path(product);
    let reply = community_request(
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
            detail: "市场订单簿读取失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidQuote("订单簿返回非 JSON 数据".into()))?;
    parse_gift_orderbook_json(&parsed, expected_currency)
}

pub fn parse_gift_orderbook_json(parsed: &Value, expected_currency: i64) -> ListingResult<GiftOrderBookQuote> {
    let ok = parsed.pointer("/data/success").and_then(Value::as_bool) == Some(true);
    let data = parsed
        .pointer("/data/data")
        .filter(|v| v.is_object())
        .ok_or_else(|| ListingError::InvalidQuote("最低卖价或钱包原币报价无法核实".into()))?;
    let cur = data.get("eCurrency").and_then(val_i64);
    let min_sell = data.get("amtMinSellOrder").and_then(val_i64).filter(|&n| n > 0);
    if !ok || cur != Some(expected_currency) || min_sell.is_none() {
        return Err(ListingError::InvalidQuote(
            "最低卖价或钱包原币报价无法核实".into(),
        ));
    }
    let min_sell = min_sell.unwrap();

    // Steam sends flat [price, qty, price, qty, ...] pairs in rgCompactSellOrders; never silently fall back on malformed data.
    let mut orders: Vec<(i64, i64)> = Vec::new();
    if let Some(compact_val) = data.get("rgCompactSellOrders") {
        let compact = compact_val.as_array().ok_or_else(|| {
            ListingError::InvalidQuote("最低卖价的压缩价档或数量无法核实".into())
        })?;
        if compact.is_empty() || compact.len() % 2 != 0 {
            return Err(ListingError::InvalidQuote(
                "最低卖价的压缩价档或数量无法核实".into(),
            ));
        }
        let mut prev_price = 0i64;
        for pair in compact.chunks_exact(2) {
            let Some(price) = val_i64(&pair[0]).filter(|&p| p >= min_sell && p >= prev_price) else {
                return Err(ListingError::InvalidQuote(
                    "最低卖价的压缩价档或数量无法核实".into(),
                ));
            };
            let Some(qty) = val_i64(&pair[1]).filter(|&q| q >= 1) else {
                return Err(ListingError::InvalidQuote(
                    "最低卖价的压缩价档或数量无法核实".into(),
                ));
            };
            prev_price = price;
            orders.push((price, qty));
        }
    } else if let Some(arr) = data.get("rgSellOrders").and_then(Value::as_array) {
        for item in arr {
            if let (Some(p), Some(q)) = (
                item.get("price").and_then(val_i64),
                item.get("quantity").and_then(val_i64).filter(|&q| q > 0),
            ) {
                orders.push((p, q));
            }
        }
    }

    let depth: i64 = orders
        .iter()
        .filter(|(p, _)| *p == min_sell)
        .map(|(_, q)| *q)
        .sum();
    if let Some(c_sell) = data.get("cSellOrders") {
        let Some(total_sell) = val_i64(c_sell).filter(|&n| n > 0) else {
            return Err(ListingError::InvalidQuote(
                "卖单总数量与最低价档无法核实".into(),
            ));
        };
        if depth > total_sell {
            return Err(ListingError::InvalidQuote(
                "卖单总数量与最低价档无法核实".into(),
            ));
        }
    }
    if depth < 1 {
        return Err(ListingError::InvalidQuote(
            "最低卖价的可售数量无法核实".into(),
        ));
    }
    Ok(GiftOrderBookQuote {
        unit_fen: min_sell,
        available: depth,
        currency: expected_currency,
    })
}

fn parse_ssr_open_buy_orders_page(
    page: &Value,
    require_strict_fields: bool,
    rows: &mut Vec<OpenBuyOrder>,
) -> ListingResult<(Option<usize>, usize)> {
    let er = if require_strict_fields {
        page.get("eResult").and_then(val_i64).unwrap_or(0)
    } else {
        page.get("eResult")
            .or_else(|| page.get("eresult"))
            .and_then(val_i64)
            .unwrap_or(0)
    };
    if er != 1 {
        return Err(ListingError::InvalidQuote("SSR 现有买单无法核实".into()));
    }
    let total_opt = page
        .get("cTotal")
        .and_then(val_i64)
        .filter(|&n| n >= 0)
        .map(|n| n as usize);
    let arr_opt = if require_strict_fields {
        page.get("rgItems").and_then(Value::as_array)
    } else {
        page.get("rgItems")
            .or_else(|| page.get("buy_orders"))
            .and_then(Value::as_array)
    };
    if require_strict_fields && (total_opt.is_none() || arr_opt.is_none()) {
        return Err(ListingError::InvalidQuote(
            "SSR 现有买单响应缺少 cTotal 或 rgItems 数组".into(),
        ));
    }
    let Some(arr) = arr_opt else {
        return Ok((total_opt, 0));
    };
    for item in arr {
        let o = item.get("order").unwrap_or(item);
        let desc = item.get("description").unwrap_or(&Value::Null);
        let Some(buy_orderid) = o.get("buy_orderid").and_then(val_id_string) else {
            return Err(ListingError::InvalidQuote("SSR 现有买单字段不完整".into()));
        };
        let Some(appid) = o
            .get("appid")
            .or_else(|| desc.get("appid"))
            .and_then(val_i64)
            .and_then(|v| u32::try_from(v).ok())
            .filter(|&a| a > 0)
        else {
            return Err(ListingError::InvalidQuote("SSR 现有买单字段不完整".into()));
        };
        let Some(hash) = desc
            .get("market_hash_name")
            .or_else(|| o.get("market_hash_name"))
            .or_else(|| o.get("hash_name"))
            .and_then(Value::as_str)
        else {
            return Err(ListingError::InvalidQuote("SSR 现有买单字段不完整".into()));
        };
        rows.push(OpenBuyOrder {
            buy_orderid,
            appid,
            hash: hash.to_string(),
            price: o.get("price").and_then(val_i64),
            quantity: o.get("quantity").and_then(val_i64),
            quantity_remaining: o.get("quantity_remaining").and_then(val_i64),
        });
    }
    Ok((total_opt, arr.len()))
}

fn parse_ssr_open_buy_orders_from_route_data_page(
    body: &str,
    steam_id: &str,
) -> ListingResult<(Vec<OpenBuyOrder>, Option<usize>, bool, bool)> {
    let queries = parse_ssr_route_data_queries(body, steam_id)?;
    let mut saw_buy_orders = false;
    let mut used_legacy_pages = false;
    let mut legacy_has_more = false;
    let mut total_expected: Option<usize> = None;
    let mut rows = Vec::new();
    for q in &queries {
        let Some(qk) = q.get("queryKey").and_then(Value::as_array) else {
            continue;
        };
        if !matches!(qk.first().and_then(Value::as_str), Some("buyorders" | "buy_orders")) {
            continue;
        }
        if qk
            .get(1)
            .and_then(|v| v.get("bCountOnly"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            continue;
        }
        let Some(data) = q.pointer("/state/data") else {
            continue;
        };
        if let Some(pages) = data.get("pages").and_then(Value::as_array) {
            used_legacy_pages = true;
            for page in pages {
                if page.get("more").and_then(Value::as_bool) == Some(true) {
                    legacy_has_more = true;
                }
                let (tot_opt, _) = parse_ssr_open_buy_orders_page(page, false, &mut rows)?;
                if let Some(tot) = tot_opt {
                    total_expected = Some(tot);
                }
                saw_buy_orders = true;
            }
        } else if data.is_object() {
            let (tot_opt, _) = parse_ssr_open_buy_orders_page(data, true, &mut rows)?;
            if let Some(tot) = tot_opt {
                total_expected = Some(tot);
            }
            saw_buy_orders = true;
        }
    }
    if !saw_buy_orders {
        return Err(ListingError::InvalidQuote("SSR 现有买单数据集缺失".into()));
    }
    Ok((rows, total_expected, used_legacy_pages, legacy_has_more))
}

#[cfg(test)]
fn parse_ssr_open_buy_orders_from_route_data(
    body: &str,
    steam_id: &str,
) -> ListingResult<Vec<OpenBuyOrder>> {
    let (rows, _, _, _) = parse_ssr_open_buy_orders_from_route_data_page(body, steam_id)?;
    Ok(rows)
}

async fn read_open_buy_orders_via_ssr(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<Vec<OpenBuyOrder>> {
    crate::community::verify_steam_login_cookie_owner(cookies_header, steam_id)?;
    const MAX_PAGES: usize = 10;
    let mut rows = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut total_expected: Option<usize> = None;
    let mut fallback_activelistings = false;

    for page_num in 1..=MAX_PAGES {
        let path = if page_num == 1 {
            "/market/buyorders".to_string()
        } else {
            format!("/market/buyorders?p={page_num}")
        };
        let reply = community_request(
            steam_id,
            Method::GET,
            &path,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
            false,
            &[
                ("Referer", "https://steamcommunity.com/market/"),
                ("x-valve-request-type", "routeData"),
            ],
            None,
        )
        .await?;
        if reply.status == 404 && base_origin_override.is_some() && page_num == 1 {
            fallback_activelistings = true;
            break;
        }
        if reply.status != 200 {
            return Err(ListingError::Community(CommunityError::HttpStatus {
                status: reply.status,
                detail: "现有买单读取失败".into(),
            }));
        }
        let (page_rows, tot_opt, used_legacy_pages, legacy_has_more) =
            parse_ssr_open_buy_orders_from_route_data_page(&reply.body, steam_id)?;
        let page_cnt = page_rows.len();
        for r in page_rows {
            if seen_ids.insert(r.buy_orderid.clone()) {
                rows.push(r);
            }
        }
        if used_legacy_pages {
            if legacy_has_more || tot_opt.is_some_and(|tot| rows.len() != tot) {
                return Err(ListingError::InvalidQuote("SSR 现有买单未完整读取".into()));
            }
            return Ok(rows);
        }
        let tot = tot_opt
            .ok_or_else(|| ListingError::InvalidQuote("SSR buyorders 缺少 cTotal".into()))?;
        if let Some(prev) = total_expected {
            if prev != tot {
                return Err(ListingError::InvalidQuote("SSR 现有买单总数变化".into()));
            }
        } else {
            total_expected = Some(tot);
        }
        if rows.len() >= tot || page_cnt == 0 {
            if rows.len() != tot {
                return Err(ListingError::InvalidQuote("SSR 现有买单未完整读取".into()));
            }
            return Ok(rows);
        }
        if page_num == MAX_PAGES {
            return Err(ListingError::InvalidQuote("SSR 现有买单分页超限".into()));
        }
    }

    if !fallback_activelistings {
        return Ok(rows);
    }

    let reply = community_request(
        steam_id,
        Method::GET,
        "/market/activelistings",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[
            ("Referer", "https://steamcommunity.com/market/"),
            ("x-valve-request-type", "routeData"),
        ],
        None,
    )
    .await?;
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "现有买单读取失败".into(),
        }));
    }
    let (legacy_rows, legacy_tot, _, legacy_has_more) =
        parse_ssr_open_buy_orders_from_route_data_page(&reply.body, steam_id)?;
    let mut legacy_unique = Vec::new();
    let mut legacy_seen = HashSet::new();
    for r in legacy_rows {
        if legacy_seen.insert(r.buy_orderid.clone()) {
            legacy_unique.push(r);
        }
    }
    if legacy_has_more || legacy_tot.is_some_and(|tot| legacy_unique.len() != tot) {
        return Err(ListingError::InvalidQuote("SSR 现有买单未完整读取".into()));
    }
    Ok(legacy_unique)
}

pub async fn read_open_buy_orders(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<Vec<OpenBuyOrder>> {
    if base_origin_override.is_none() {
        return read_open_buy_orders_via_ssr(
            steam_id,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }
    let reply = community_request(
        steam_id,
        Method::GET,
        "/market/mylistings/?start=0&count=100&norender=1",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[],
        None,
    )
    .await?;
    if reply.status == 404 {
        return read_open_buy_orders_via_ssr(
            steam_id,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "现有买单读取失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidQuote("现有买单响应非 JSON".into()))?;
    let ok = parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1);
    let arr = parsed
        .get("buy_orders")
        .and_then(Value::as_array)
        .ok_or_else(|| ListingError::InvalidQuote("现有买单无法核实".into()))?;
    if !ok {
        return Err(ListingError::InvalidQuote("现有买单无法核实".into()));
    }
    let mut rows = Vec::with_capacity(arr.len());
    for o in arr {
        let Some(buy_orderid) = o.get("buy_orderid").and_then(val_id_string) else {
            return Err(ListingError::InvalidQuote("现有买单字段不完整".into()));
        };
        let Some(appid) = o
            .get("appid")
            .and_then(val_i64)
            .and_then(|v| u32::try_from(v).ok())
            .filter(|&a| a > 0)
        else {
            return Err(ListingError::InvalidQuote("现有买单字段不完整".into()));
        };
        let Some(hash) = o
            .get("market_hash_name")
            .or_else(|| o.get("hash_name"))
            .and_then(Value::as_str)
        else {
            return Err(ListingError::InvalidQuote("现有买单字段不完整".into()));
        };
        rows.push(OpenBuyOrder {
            buy_orderid,
            appid,
            hash: hash.to_string(),
            price: o.get("price").and_then(val_i64),
            quantity: o.get("quantity").and_then(val_i64),
            quantity_remaining: o.get("quantity_remaining").and_then(val_i64),
        });
    }
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
pub async fn submit_create_buy_order(
    steam_id: &str,
    session_id: &str,
    product: GiftProduct,
    currency: i64,
    unit_fen: i64,
    quantity: i64,
    billing_country: &str,
    confirmation_id: Option<&str>,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<CreateBuyOrderOutcome> {
    if !is_valid_steam_id_17(steam_id) || !is_valid_session_id(session_id) {
        return Err(ListingError::Community(CommunityError::SessionInvalid(
            "采购买单会话参数无效".into(),
        )));
    }
    if currency_id(currency).is_none() || unit_fen < 1 || !(1..=100).contains(&quantity) {
        return Err(ListingError::InvalidQuote("采购买单数量或价格无效".into()));
    }
    let total_fen = unit_fen
        .checked_mul(quantity)
        .ok_or_else(|| ListingError::InvalidQuote("采购买单总金额溢出".into()))?;
    if billing_country.len() != 2 || !billing_country.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(ListingError::WalletUnverified("账单国家代码无效".into()));
    }
    let conf_val = match confirmation_id {
        Some(c) if is_valid_numeric_id(c) => c,
        None => "0",
        Some(_) => return Err(ListingError::InvalidConfirmation("采购确认编号无效".into())),
    };

    let form: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .append_pair("currency", &currency.to_string())
        .append_pair("appid", &product.appid().to_string())
        .append_pair("market_hash_name", product.market_hash_name())
        .append_pair("price_total", &total_fen.to_string())
        .append_pair("tradefee_tax", "0")
        .append_pair("quantity", &quantity.to_string())
        .append_pair("billing_country", billing_country)
        .append_pair("confirmation", conf_val)
        .append_pair("save_my_address", "0")
        .append_pair("first_name", "")
        .append_pair("last_name", "")
        .append_pair("billing_address", "")
        .append_pair("billing_address_two", "")
        .append_pair("billing_city", "")
        .append_pair("billing_state", "")
        .append_pair("billing_postal_code", "")
        .finish();

    let reply = match community_request(
        steam_id,
        Method::POST,
        "/market/createbuyorder/",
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
        Err(e @ CommunityError::GateThrottled { .. })
        | Err(e @ CommunityError::GateTimeout { .. })
        | Err(e @ CommunityError::Cancelled(_)) => return Err(ListingError::Community(e)),
        Err(other) => {
            return Ok(CreateBuyOrderOutcome::Unknown {
                summary: GiftResponseSummary {
                    status: 0,
                    format: "network".into(),
                    result: None,
                    message: Some(sanitize_gift_message(&other.to_string())),
                    order_id: None,
                    need_confirmation: false,
                    challenge_id: None,
                },
            });
        }
    };

    let parsed = match serde_json::from_str::<Value>(&reply.body) {
        Ok(v) => v,
        Err(_) => {
            return Ok(CreateBuyOrderOutcome::Unknown {
                summary: GiftResponseSummary {
                    status: reply.status,
                    format: "non-json".into(),
                    result: None,
                    message: Some(format!("Steam 返回非 JSON 数据（HTTP {}）", reply.status)),
                    order_id: None,
                    need_confirmation: false,
                    challenge_id: None,
                },
            });
        }
    };
    let summary = GiftResponseSummary::from_json(&parsed, reply.status);

    // Steam returns HTTP 406 + success=22 + need_confirmation=true + confirmation.confirmation_id for mobile purchase approval.
    if summary.is_purchase_challenge() {
        if let Some(cid) = summary.challenge_id.clone() {
            return Ok(CreateBuyOrderOutcome::NeedConfirmation {
                challenge_id: cid,
                summary,
            });
        }
    }
    if reply.status == 200 && summary.result == Some(1) {
        if let Some(oid) = summary.order_id.clone() {
            return Ok(CreateBuyOrderOutcome::Created {
                order_id: oid,
                summary,
            });
        }
    }
    // Only treat HTTP 200 / 4xx business rejections as terminal; 5xx stays Unknown.
    if (reply.status == 200 || (400..500).contains(&reply.status))
        && summary.result.is_some_and(|res| res != 1)
        && !summary.need_confirmation
    {
        return Ok(CreateBuyOrderOutcome::Rejected { summary });
    }
    Ok(CreateBuyOrderOutcome::Unknown { summary })
}

pub async fn read_buy_order_status(
    steam_id: &str,
    session_id: &str,
    order_id: &str,
    product: GiftProduct,
    expected_quantity: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<BuyOrderStatusReply> {
    if !is_valid_session_id(session_id) || !is_valid_numeric_id(order_id) {
        return Err(ListingError::InvalidQuote("买单查询参数无效".into()));
    }
    let qs: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .append_pair("buy_orderid", order_id)
        .finish();
    let path = format!("/market/getbuyorderstatus/?{qs}");
    let reply = community_request(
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
            detail: "买单状态查询失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidQuote("买单状态响应非 JSON".into()))?;
    let success_code = match parsed.get("success") {
        Some(Value::Bool(true)) => 1,
        Some(Value::Bool(false)) => 0,
        Some(v) => val_i64(v).unwrap_or(0),
        None => 0,
    };
    let receipts = parse_purchased_receipts(&parsed, product, Some(expected_quantity));
    let filled_quantity = receipts
        .as_ref()
        .map(|rs| rs.iter().map(|r| r.amount).sum());
    Ok(BuyOrderStatusReply {
        success_code,
        receipts,
        filled_quantity,
    })
}

/// Parses `purchases[]` from `/market/getbuyorderstatus/`, handling Steam stack purchases that omit `amount`.
pub fn parse_purchased_receipts(
    data: &Value,
    product: GiftProduct,
    expected_quantity: Option<i64>,
) -> Option<Vec<PurchasedReceipt>> {
    let ok = data.get("success") == Some(&Value::Bool(true))
        || data.get("success").and_then(val_i64) == Some(1);
    let purchases = data.get("purchases")?.as_array()?;
    if !ok {
        return None;
    }
    let filled = if data.get("quantity").is_some() || data.get("quantity_remaining").is_some() {
        let total = data.get("quantity").and_then(val_i64).filter(|&n| n > 0)?;
        let rem = data
            .get("quantity_remaining")
            .and_then(val_i64)
            .filter(|&n| n >= 0 && n <= total)?;
        if expected_quantity.is_some_and(|exp| exp != total) {
            return None;
        }
        Some(total - rem)
    } else {
        None
    };

    let mut seen = HashSet::new();
    let mut rows: Vec<(String, Option<i64>)> = Vec::with_capacity(purchases.len());
    for a in purchases {
        let assetid = a.get("assetid").and_then(val_id_string)?;
        let appid = a.get("appid").and_then(val_i64).and_then(|v| u32::try_from(v).ok())?;
        let contextid = a
            .get("contextid")
            .and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())))?;
        if appid != product.appid() || contextid != product.contextid() || !seen.insert(assetid.clone()) {
            return None;
        }
        let amount = match a.get("amount") {
            None | Some(Value::Null) => None,
            Some(v) => Some(val_i64(v).filter(|&n| n > 0)?),
        };
        rows.push((assetid, amount));
    }

    let missing_count = rows.iter().filter(|(_, amt)| amt.is_none()).count();
    let known_sum: i64 = rows.iter().filter_map(|(_, amt)| *amt).sum();
    let mut out = Vec::with_capacity(rows.len());
    for (assetid, amt) in rows {
        let resolved = match amt {
            Some(n) => n,
            None => match filled {
                None => 1,
                Some(f) if missing_count == 1 && f - known_sum > 0 => f - known_sum,
                Some(f) if f - known_sum == missing_count as i64 => 1,
                _ => return None,
            },
        };
        out.push(PurchasedReceipt {
            assetid,
            amount: resolved,
        });
    }
    if let Some(f) = filled {
        if out.iter().map(|r| r.amount).sum::<i64>() != f {
            return None;
        }
    }
    Some(out)
}

pub async fn submit_cancel_buy_order(
    steam_id: &str,
    session_id: &str,
    order_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<bool> {
    if !is_valid_session_id(session_id) || !is_valid_numeric_id(order_id) {
        return Err(ListingError::InvalidQuote("撤买单参数无效".into()));
    }
    let form: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .append_pair("buy_orderid", order_id)
        .finish();
    let reply = community_request(
        steam_id,
        Method::POST,
        "/market/cancelbuyorder/",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[],
        Some(&form),
    )
    .await?;
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "撤回买单失败".into(),
        }));
    }
    let parsed: Value = serde_json::from_str(&reply.body)
        .map_err(|_| ListingError::InvalidQuote("撤回买单返回非 JSON".into()))?;
    Ok(parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1))
}

/// Paginates Steam inventory (`440/2` or `753/6`) and verifies complete asset count before returning.
pub async fn read_gift_inventory(
    steam_id: &str,
    products: &[GiftProduct],
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<Vec<GiftInventoryItem>> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(ListingError::WalletUnverified("无效 SteamID".into()));
    }
    let mut out = Vec::new();
    for &p in products {
        let mut assets: BTreeMap<String, Value> = BTreeMap::new();
        let mut descs: HashMap<(String, String), Value> = HashMap::new();
        let mut seen_cursors: HashSet<String> = HashSet::new();
        let mut cursor = String::new();
        let mut expected_total: Option<i64> = None;

        for page in 0..MAX_GIFT_INVENTORY_PAGES {
            let path = if cursor.is_empty() {
                format!("/inventory/{steam_id}/{}/{}?l=english&count=2000", p.appid(), p.contextid())
            } else {
                format!(
                    "/inventory/{steam_id}/{}/{}?l=english&count=2000&start_assetid={cursor}",
                    p.appid(),
                    p.contextid()
                )
            };
            let reply = community_request(
                steam_id,
                Method::GET,
                &path,
                cookies_header,
                proxy,
                gate,
                base_origin_override,
                true,
                &[],
                None,
            )
            .await?;
            if reply.status != 200 {
                return Err(ListingError::Community(CommunityError::HttpStatus {
                    status: reply.status,
                    detail: format!("{}库存读取失败", p.display_name()),
                }));
            }
            let d: Value = serde_json::from_str(&reply.body)
                .map_err(|_| ListingError::InvalidQuote(format!("{}库存响应非 JSON", p.display_name())))?;
            let ok = d.get("success") == Some(&Value::Bool(true))
                || d.get("success").and_then(val_i64) == Some(1);
            let total = d.get("total_inventory_count").and_then(val_i64).filter(|&n| n >= 0);
            if !ok || total.is_none() || expected_total.is_some_and(|t| Some(t) != total) {
                return Err(ListingError::InvalidQuote(format!("{}库存不完整", p.display_name())));
            }
            let total = total.unwrap();
            expected_total = Some(total);
            if total > 0 && (d.get("assets").and_then(Value::as_array).is_none() || d.get("descriptions").and_then(Value::as_array).is_none()) {
                return Err(ListingError::InvalidQuote(format!("{}库存不完整", p.display_name())));
            }
            if let Some(arr) = d.get("assets").and_then(Value::as_array) {
                for a in arr {
                    let aid = a.get("assetid").and_then(val_id_string).ok_or_else(|| {
                        ListingError::InvalidQuote("库存资产编号无效".into())
                    })?;
                    let appid = a.get("appid").and_then(val_i64).and_then(|v| u32::try_from(v).ok());
                    let ctx = a.get("contextid").and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())));
                    let amt = a.get("amount").and_then(val_i64).filter(|&n| n > 0);
                    if appid != Some(p.appid()) || ctx.as_deref() != Some(p.contextid()) || amt.is_none() || assets.contains_key(&aid) {
                        return Err(ListingError::InvalidQuote("库存身份、数量或分页异常".into()));
                    }
                    assets.insert(aid, a.clone());
                }
            }
            if let Some(arr) = d.get("descriptions").and_then(Value::as_array) {
                for desc in arr {
                    let cid = desc.get("classid").and_then(Value::as_str).unwrap_or("").to_string();
                    let iid = desc.get("instanceid").and_then(Value::as_str).unwrap_or("0").to_string();
                    descs.insert((cid, iid), desc.clone());
                }
            }
            let more = d.get("more_items").and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0))).unwrap_or(false);
            if !more {
                if assets.len() as i64 != total {
                    return Err(ListingError::InvalidQuote("库存数量无法核实".into()));
                }
                break;
            }
            let next_cursor = d.get("last_assetid").and_then(val_id_string).unwrap_or_default();
            if next_cursor.is_empty() || seen_cursors.contains(&next_cursor) || page + 1 == MAX_GIFT_INVENTORY_PAGES {
                return Err(ListingError::InvalidQuote("库存分页未完整读取".into()));
            }
            seen_cursors.insert(next_cursor.clone());
            cursor = next_cursor;
        }

        for (aid, a) in assets {
            let cid = a.get("classid").and_then(Value::as_str).unwrap_or("").to_string();
            let iid = a.get("instanceid").and_then(Value::as_str).unwrap_or("0").to_string();
            let desc = descs
                .get(&(cid, iid))
                .ok_or_else(|| ListingError::InvalidQuote("库存缺少物品描述".into()))?;
            if desc.get("market_hash_name").and_then(Value::as_str) != Some(p.market_hash_name()) {
                continue;
            }
            if desc.get("appid").and_then(val_i64).and_then(|v| u32::try_from(v).ok()) != Some(p.appid()) {
                return Err(ListingError::InvalidQuote("库存物品所属游戏不一致".into()));
            }
            let amount = a.get("amount").and_then(val_i64).unwrap_or(1);
            let tradable = desc.get("tradable").and_then(val_i64) == Some(1);
            let mut notes = Vec::new();
            for field in ["owner_descriptions", "descriptions"] {
                if let Some(arr) = desc.get(field).and_then(Value::as_array) {
                    for entry in arr {
                        if let Some(val) = entry.get("value").and_then(Value::as_str) {
                            let clean = sanitize_gift_message(val);
                            let low = clean.to_ascii_lowercase();
                            if low.contains("trad") || clean.contains("交易") || clean.contains("转移") {
                                notes.push(clean);
                                if notes.len() >= 3 {
                                    break;
                                }
                            }
                        }
                    }
                }
                if notes.len() >= 3 {
                    break;
                }
            }
            let restriction: String = notes.join(" · ").chars().take(500).collect();
            let tradable_after_ms = if tradable {
                None
            } else {
                parse_tradable_after_ms(
                    desc.get("cache_expiration").and_then(Value::as_str),
                    &restriction,
                    chrono::Utc::now().timestamp_millis(),
                )
            };
            out.push(GiftInventoryItem {
                steamid: steam_id.to_string(),
                product: p.key().to_string(),
                appid: p.appid(),
                contextid: p.contextid().to_string(),
                assetid: aid,
                hash: p.market_hash_name().to_string(),
                name: p.display_name().to_string(),
                amount,
                tradable,
                restriction,
                tradable_after_ms,
            });
        }
    }
    Ok(out)
}

fn parse_english_month(token: &str) -> Option<u32> {
    let clean = token.trim_matches(|c: char| !c.is_ascii_alphabetic());
    match clean.to_ascii_lowercase().as_str() {
        "jan" | "january" => Some(1),
        "feb" | "february" => Some(2),
        "mar" | "march" => Some(3),
        "apr" | "april" => Some(4),
        "may" => Some(5),
        "jun" | "june" => Some(6),
        "jul" | "july" => Some(7),
        "aug" | "august" => Some(8),
        "sep" | "sept" | "september" => Some(9),
        "oct" | "october" => Some(10),
        "nov" | "november" => Some(11),
        "dec" | "december" => Some(12),
        _ => None,
    }
}

fn nth_sunday_of_month(year: i32, month: u32, nth: u32) -> Option<chrono::NaiveDate> {
    use chrono::{Datelike, NaiveDate, Weekday};
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let offset = (Weekday::Sun.num_days_from_monday() + 7 - first.weekday().num_days_from_monday()) % 7;
    let day = 1 + offset + (nth.saturating_sub(1)) * 7;
    NaiveDate::from_ymd_opt(year, month, day)
}

/// Computes the US Pacific (`America/Los_Angeles`) UTC offset in seconds for a local wall-clock
/// datetime using post-2007 US DST rules (2nd Sunday in March 02:00 PST -> 1st Sunday in November 02:00 PDT).
fn us_pacific_offset_secs(local: chrono::NaiveDateTime) -> i64 {
    use chrono::Datelike;
    let year = local.year();
    let Some(dst_start_date) = nth_sunday_of_month(year, 3, 2) else {
        return -8 * 3600;
    };
    let Some(dst_end_date) = nth_sunday_of_month(year, 11, 1) else {
        return -8 * 3600;
    };
    let Some(dst_start) = dst_start_date.and_hms_opt(2, 0, 0) else {
        return -8 * 3600;
    };
    let Some(dst_end) = dst_end_date.and_hms_opt(2, 0, 0) else {
        return -8 * 3600;
    };
    if local >= dst_start && local < dst_end {
        -7 * 3600
    } else {
        -8 * 3600
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedTz {
    Utc,
    FixedSecs(i64),
    UsPacific,
}

fn local_datetime_to_utc_ms(local: chrono::NaiveDateTime, tz: ParsedTz) -> i64 {
    let offset_secs = match tz {
        ParsedTz::Utc => 0,
        ParsedTz::FixedSecs(s) => s,
        ParsedTz::UsPacific => us_pacific_offset_secs(local),
    };
    let utc_secs = local.and_utc().timestamp() - offset_secs;
    utc_secs.saturating_mul(1000)
}

fn parse_clock_hms(token: &str) -> Option<(u32, u32, u32)> {
    let trimmed = token.trim().trim_matches(|c: char| matches!(c, '(' | ')' | ',' | '.'));
    if trimmed.is_empty() {
        return None;
    }
    let low = trimmed.to_ascii_lowercase();
    let (core, ampm) = if let Some(rest) = low.strip_suffix("am") {
        (rest.trim(), Some(false))
    } else if let Some(rest) = low.strip_suffix("pm") {
        (rest.trim(), Some(true))
    } else {
        (low.as_str(), None)
    };
    let parts: Vec<&str> = core.split(':').collect();
    if parts.len() < 2 || parts.len() > 3 {
        return None;
    }
    let mut hour: u32 = parts[0].parse().ok()?;
    let min: u32 = parts[1].parse().ok()?;
    let sec: u32 = if parts.len() == 3 {
        parts[2].parse().ok()?
    } else {
        0
    };
    if min >= 60 || sec >= 60 {
        return None;
    }
    if let Some(is_pm) = ampm {
        if !(1..=12).contains(&hour) {
            return None;
        }
        hour = match (hour, is_pm) {
            (12, false) => 0,
            (12, true) => 12,
            (h, false) => h,
            (h, true) => h + 12,
        };
    } else if hour >= 24 {
        return None;
    }
    Some((hour, min, sec))
}

fn detect_tz(segment: &str) -> ParsedTz {
    for raw in segment.split(|c: char| !c.is_ascii_alphanumeric()) {
        match raw.to_ascii_uppercase().as_str() {
            "GMT" | "UTC" => return ParsedTz::Utc,
            "PST" => return ParsedTz::FixedSecs(-8 * 3600),
            "PDT" => return ParsedTz::FixedSecs(-7 * 3600),
            _ => {}
        }
    }
    ParsedTz::UsPacific
}

fn resolve_missing_year_utc_ms(
    month: u32,
    day: u32,
    hour: u32,
    min: u32,
    sec: u32,
    tz: ParsedTz,
    reference_ms: i64,
) -> Option<i64> {
    use chrono::{Datelike, NaiveDate, TimeZone, Utc};
    let ref_dt = Utc.timestamp_millis_opt(reference_ms).single()?;
    let ref_year = ref_dt.year();
    let min_delta = -30i64 * 86_400 * 1000;
    let max_delta = 330i64 * 86_400 * 1000;

    let mut best_in_window: Option<(i64, i64)> = None;
    let mut best_any: Option<(i64, i64)> = None;
    for year in [ref_year - 1, ref_year, ref_year + 1] {
        let Some(date) = NaiveDate::from_ymd_opt(year, month, day) else {
            continue;
        };
        let Some(local) = date.and_hms_opt(hour, min, sec) else {
            continue;
        };
        let candidate_ms = local_datetime_to_utc_ms(local, tz);
        let delta = candidate_ms.saturating_sub(reference_ms);
        let abs_delta = delta.unsigned_abs() as i64;
        if (min_delta..=max_delta).contains(&delta) {
            if best_in_window.is_none_or(|(d, _)| abs_delta < d) {
                best_in_window = Some((abs_delta, candidate_ms));
            }
        }
        if best_any.is_none_or(|(d, _)| abs_delta < d) {
            best_any = Some((abs_delta, candidate_ms));
        }
    }
    best_in_window.or(best_any).map(|(_, ms)| ms)
}

fn parse_tradable_after_segment(segment: &str, reference_ms: i64) -> Option<i64> {
    use chrono::{NaiveDate, NaiveDateTime};
    let trimmed = segment.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        let ms = dt.timestamp_millis();
        return (ms > 0).then_some(ms);
    }
    let tz = detect_tz(trimmed);
    let tokens: Vec<&str> = trimmed
        .split_whitespace()
        .map(|t| t.trim_matches(|c: char| matches!(c, ',' | '.' | ';')))
        .filter(|t| !t.is_empty() && *t != "@")
        .collect();
    if tokens.is_empty() {
        return None;
    }

    let mut month: Option<u32> = None;
    let mut day: Option<u32> = None;
    let mut year: Option<i32> = None;
    let mut time_hms: Option<(u32, u32, u32)> = None;

    for (i, tok) in tokens.iter().enumerate() {
        if month.is_none() {
            if let Some(m) = parse_english_month(tok) {
                month = Some(m);
                continue;
            }
        }
        if time_hms.is_none() {
            if let Some(hms) = parse_clock_hms(tok) {
                time_hms = Some(hms);
                continue;
            }
            // Handle separated `12:00 am` / `8:00 pm`
            if i + 1 < tokens.len()
                && matches!(tokens[i + 1].to_ascii_lowercase().as_str(), "am" | "pm")
            {
                let combined = format!("{tok}{}", tokens[i + 1]);
                if let Some(hms) = parse_clock_hms(&combined) {
                    time_hms = Some(hms);
                    continue;
                }
            }
        }
        let digits = tok.trim_matches(|c: char| !c.is_ascii_digit());
        if digits.len() == 4 {
            if let Ok(y) = digits.parse::<i32>() {
                if (2010..=2100).contains(&y) && year.is_none() {
                    year = Some(y);
                    continue;
                }
            }
        }
        if (1..=2).contains(&digits.len()) && !tok.contains(':') {
            if let Ok(d) = digits.parse::<u32>() {
                if (1..=31).contains(&d) && day.is_none() {
                    day = Some(d);
                    continue;
                }
            }
        }
    }

    if let (Some(m), Some(d)) = (month, day) {
        let (hour, min, sec) = time_hms.unwrap_or((0, 0, 0));
        if let Some(y) = year {
            let date = NaiveDate::from_ymd_opt(y, m, d)?;
            let local = date.and_hms_opt(hour, min, sec)?;
            let ms = local_datetime_to_utc_ms(local, tz);
            return (ms > 0).then_some(ms);
        }
        return resolve_missing_year_utc_ms(m, d, hour, min, sec, tz, reference_ms)
            .filter(|&ms| ms > 0);
    }

    // ISO-like `YYYY-MM-DD HH:MM:SS` fallback
    let stripped = trimmed
        .trim_end_matches("GMT")
        .trim_end_matches("UTC")
        .trim();
    if let Ok(local) = NaiveDateTime::parse_from_str(stripped, "%Y-%m-%d %H:%M:%S") {
        let ms = local_datetime_to_utc_ms(local, tz);
        return (ms > 0).then_some(ms);
    }
    None
}

/// Extracts the UTC epoch millisecond timestamp when a trade-locked Steam inventory item becomes
/// tradable. Prefers Steam's authoritative ISO-8601 `cache_expiration` field when present, then
/// falls back to parsing `Tradable After: ...` / `Tradable & Marketable After: ...` restriction
/// text (handling GMT/UTC, US Pacific PST/PDT for timezone-less strings, and year rollovers).
pub fn parse_tradable_after_ms(
    cache_expiration: Option<&str>,
    restriction: &str,
    reference_ms: i64,
) -> Option<i64> {
    if let Some(raw) = cache_expiration.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
            let ms = dt.timestamp_millis();
            if ms > 0 {
                return Some(ms);
            }
        }
        if let Ok(local) = chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
            let ms = local.and_utc().timestamp_millis();
            if ms > 0 {
                return Some(ms);
            }
        }
    }
    for part in restriction.split(" · ") {
        let low = part.to_ascii_lowercase();
        let Some(after_idx) = low.find("after") else {
            continue;
        };
        let tail = part[after_idx + "after".len()..]
            .trim_start_matches(|c: char| c == ':' || c == ' ' || c == '：');
        if let Some(ms) = parse_tradable_after_segment(tail, reference_ms) {
            return Some(ms);
        }
    }
    None
}

fn val_truthy(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(other) => val_i64(other).is_some_and(|n| n != 0),
        None => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_ssr_gift_purchase_history_from_route_data(
    body: &str,
    steam_id: &str,
    product: GiftProduct,
    currency: i64,
    sent_at_ms: i64,
    end_ms: i64,
    expected_quantity: i64,
    unit_fen: i64,
    total_fen: i64,
) -> ListingResult<GiftPurchaseHistoryProof> {
    let queries = parse_ssr_route_data_queries(body, steam_id)?;
    let mut saw_history = false;
    let mut has_more = false;
    let mut oldest_sec: Option<i64> = None;

    let min_sec = (sent_at_ms / 1000).saturating_sub(5);
    let max_sec = (end_ms / 1000).saturating_add(5);
    let mut quantity = 0i64;
    let mut spent_fen = 0i64;
    let mut receipts_map: BTreeMap<String, i64> = BTreeMap::new();
    let mut entries = Vec::new();
    let mut seen_pids: HashSet<String> = HashSet::new();

    for q in &queries {
        let Some(qk) = q.get("queryKey").and_then(Value::as_array) else {
            continue;
        };
        if qk.first().and_then(Value::as_str) != Some("history") {
            continue;
        }
        let Some(data) = q.pointer("/state/data") else {
            continue;
        };
        let (pages, strict_direct): (Vec<&Value>, bool) =
            if let Some(arr) = data.get("pages").and_then(Value::as_array) {
                (arr.iter().collect(), false)
            } else if data.is_object() {
                (vec![data], true)
            } else {
                continue;
            };
        for page in pages {
            let er = if strict_direct {
                page.get("eResult").and_then(val_i64).unwrap_or(0)
            } else {
                page.get("eResult")
                    .or_else(|| page.get("eresult"))
                    .and_then(val_i64)
                    .unwrap_or(0)
            };
            if er != 1 {
                return Err(ListingError::InvalidQuote("SSR 采购历史无法核实".into()));
            }
            let events = if strict_direct {
                let tot = page
                    .get("cTotal")
                    .and_then(val_i64)
                    .filter(|&t| t >= 0)
                    .ok_or_else(|| ListingError::InvalidQuote("SSR 采购历史缺少 cTotal".into()))?;
                let arr = page
                    .get("rgItems")
                    .and_then(Value::as_array)
                    .ok_or_else(|| ListingError::InvalidQuote("SSR 采购历史缺少 rgItems".into()))?;
                if tot > arr.len() as i64 {
                    has_more = true;
                }
                arr
            } else {
                if val_truthy(page.get("more")) {
                    has_more = true;
                }
                let Some(arr) = page.get("events").and_then(Value::as_array) else {
                    saw_history = true;
                    continue;
                };
                arr
            };
            saw_history = true;
            for ev in events {
                if let Some(raw_ts) = ev.get("time_event").and_then(val_i64).filter(|&t| t > 0) {
                    let ev_sec = if raw_ts > 10_000_000_000 {
                        raw_ts / 1000
                    } else {
                        raw_ts
                    };
                    oldest_sec = Some(oldest_sec.map_or(ev_sec, |m| m.min(ev_sec)));
                }
                // event_type == 4 is Purchased (buyer-side).
                if ev.get("event_type").and_then(val_i64) != Some(4) {
                    continue;
                }
                let Some(raw_ts) = ev.get("time_event").and_then(val_i64).filter(|&t| t > 0) else {
                    continue;
                };
                let (time_sec, sold_at_ms) = if raw_ts > 10_000_000_000 {
                    (raw_ts / 1000, raw_ts)
                } else {
                    (raw_ts, raw_ts.saturating_mul(1000))
                };
                if time_sec < min_sec || time_sec > max_sec {
                    continue;
                }
                let Some(listing) = ev.get("listing") else {
                    continue;
                };
                let Some(lid) = listing.get("listingid").and_then(val_id_string) else {
                    continue;
                };
                let listing_asset = listing.get("asset");
                let desc = ev.get("description");
                let appid = listing_asset
                    .and_then(|v| v.get("appid"))
                    .or_else(|| desc.and_then(|v| v.get("appid")))
                    .and_then(val_i64)
                    .and_then(|v| u32::try_from(v).ok());
                let ctx = listing_asset
                    .and_then(|v| v.get("contextid"))
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| val_i64(v).map(|n| n.to_string()))
                    });
                let hash = desc
                    .and_then(|v| v.get("market_hash_name"))
                    .or_else(|| listing_asset.and_then(|v| v.get("market_hash_name")))
                    .and_then(Value::as_str);
                if appid != Some(product.appid())
                    || ctx.as_deref() != Some(product.contextid())
                    || hash != Some(product.market_hash_name())
                {
                    continue;
                }
                let Some(purchase) = ev.get("purchase") else {
                    return Err(ListingError::InvalidQuote("SSR 采购历史缺少成交明细".into()));
                };
                if let Some(purchaser) = purchase.get("steamid_purchaser").and_then(Value::as_str) {
                    if purchaser != steam_id {
                        continue;
                    }
                }
                if let Some(actor) = ev.get("steamid_actor").and_then(Value::as_str) {
                    if actor != steam_id {
                        return Err(ListingError::InvalidQuote("采购历史操作者不一致".into()));
                    }
                }
                for bad_flag in [
                    "failed",
                    "needs_rollback",
                    "funds_revoked",
                    "funds_returned",
                    "added_tax",
                ] {
                    if val_truthy(purchase.get(bad_flag)) {
                        return Err(ListingError::InvalidQuote(
                            "采购历史存在失败、退款或额外税标记".into(),
                        ));
                    }
                }
                let cur = purchase
                    .get("currencyid")
                    .and_then(val_i64)
                    .and_then(currency_id);
                let paid = purchase
                    .get("paid_amount")
                    .and_then(val_i64)
                    .filter(|&n| n >= 0);
                let fee = purchase
                    .get("paid_fee")
                    .and_then(val_i64)
                    .filter(|&n| n >= 0)
                    .unwrap_or(0);
                if cur != Some(currency) || paid.is_none() {
                    return Err(ListingError::InvalidQuote(
                        "采购历史的买方、币种或金额字段未核实".into(),
                    ));
                }
                let cost = paid.unwrap().saturating_add(fee);
                let purchase_asset = purchase.get("asset");
                let asset_obj = purchase_asset.or(listing_asset);
                // Note: In Valve SSR `/market/history`, `purchase` omits `asset` and `listing.asset.original_amount`
                // reflects the SELLER's entire stack size (e.g. 166 Sacks of Gems), NOT the buyer's fill quantity.
                // Each SSR `event_type == 4` entry represents a single fill (`1` unit when `cost <= unit_fen`, or
                // inferred from `cost` only if `purchase.asset.amount` is absent and `cost > unit_fen`).
                let amount = if let Some(pa) = purchase_asset {
                    pa.get("amount").and_then(val_i64).filter(|&n| n > 0).unwrap_or(1)
                } else if unit_fen > 0 && cost > unit_fen {
                    (cost + unit_fen - 1) / unit_fen
                } else {
                    1
                };
                let src_id = asset_obj
                    .and_then(|v| v.get("id").or_else(|| v.get("assetid")))
                    .or_else(|| listing_asset.and_then(|v| v.get("id").or_else(|| v.get("assetid"))))
                    .and_then(val_id_string)
                    .ok_or_else(|| {
                        ListingError::InvalidQuote("采购历史资产编号未核实".into())
                    })?;
                let transferred = asset_obj.is_some_and(|v| {
                    v.get("new_id").is_some()
                        || v.get("new_contextid").is_some()
                        || v.get("unowned_id").is_some()
                });
                let final_assetid = if transferred {
                    let v = asset_obj.unwrap();
                    let nid = v
                        .get("new_id")
                        .or_else(|| v.get("unowned_id"))
                        .and_then(val_id_string)
                        .ok_or_else(|| {
                            ListingError::InvalidQuote("采购历史买方接收资产编号未核实".into())
                        })?;
                    let nctx = v
                        .get("new_contextid")
                        .or_else(|| v.get("unowned_contextid"))
                        .and_then(|x| {
                            x.as_str()
                                .map(str::to_string)
                                .or_else(|| val_i64(x).map(|n| n.to_string()))
                        });
                    if nctx.is_some_and(|c| c != product.contextid()) {
                        return Err(ListingError::InvalidQuote(
                            "采购历史买方接收库存上下文未核实".into(),
                        ));
                    }
                    nid
                } else {
                    src_id.clone()
                };

                let pid = purchase
                    .get("purchaseid")
                    .and_then(val_id_string)
                    .unwrap_or_else(|| format!("ssr:{lid}:{sold_at_ms}"));
                if !seen_pids.insert(pid.clone()) {
                    continue;
                }
                if cost < 1 || cost > unit_fen.saturating_mul(amount) {
                    return Err(ListingError::InvalidQuote(
                        "采购历史支出超出原买单价格".into(),
                    ));
                }
                quantity = quantity.saturating_add(amount);
                spent_fen = spent_fen.saturating_add(cost);
                if quantity > expected_quantity || spent_fen > total_fen {
                    return Err(ListingError::InvalidQuote(
                        "采购历史成交超出原批次范围".into(),
                    ));
                }
                *receipts_map.entry(final_assetid.clone()).or_insert(0) += amount;
                entries.push(GiftPurchaseHistoryEntry {
                    purchase_id: pid,
                    listing_id: lid,
                    assetid: final_assetid,
                    source_assetid: transferred.then_some(src_id),
                    amount,
                    spent_fen: cost,
                    currency,
                    sold_at_ms,
                });
            }
        }
    }

    if !saw_history {
        return Err(ListingError::InvalidQuote("SSR 采购历史数据集缺失".into()));
    }
    let window_covered =
        !has_more || oldest_sec.is_some_and(|ts| ts < (sent_at_ms / 1000).saturating_sub(60));
    if !window_covered && quantity < expected_quantity {
        return Err(ListingError::InvalidQuote("采购历史未完整核实".into()));
    }

    Ok(GiftPurchaseHistoryProof {
        quantity,
        spent_fen,
        receipts: receipts_map
            .into_iter()
            .map(|(assetid, amount)| PurchasedReceipt { assetid, amount })
            .collect(),
        entries,
    })
}

#[allow(clippy::too_many_arguments)]
async fn read_gift_purchase_history_via_ssr(
    steam_id: &str,
    product: GiftProduct,
    currency: i64,
    sent_at_ms: i64,
    end_ms: i64,
    expected_quantity: i64,
    unit_fen: i64,
    total_fen: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftPurchaseHistoryProof> {
    let reply = community_request(
        steam_id,
        Method::GET,
        "/market/history",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[
            ("Referer", "https://steamcommunity.com/market/"),
            ("x-valve-request-type", "routeData"),
        ],
        None,
    )
    .await?;
    if reply.status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status: reply.status,
            detail: "采购历史读取失败".into(),
        }));
    }
    parse_ssr_gift_purchase_history_from_route_data(
        &reply.body,
        steam_id,
        product,
        currency,
        sent_at_ms,
        end_ms,
        expected_quantity,
        unit_fen,
        total_fen,
    )
}

/// Reconciles market purchase fills from Steam Community Market history within `[sent_at_ms, end_ms]`.
/// Uses Valve's SSR `routeData` endpoint (`/market/history`) on live Steam (since legacy
/// `/market/myhistory/` returns HTTP 404), while preserving legacy loopback compatibility.
/// Uses `asset.new_id` when Steam records a transferred buyer asset.
#[allow(clippy::too_many_arguments)]
pub async fn read_gift_purchase_history(
    steam_id: &str,
    product: GiftProduct,
    currency: i64,
    sent_at_ms: i64,
    end_ms: i64,
    expected_quantity: i64,
    unit_fen: i64,
    total_fen: i64,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftPurchaseHistoryProof> {
    if base_origin_override.is_none() {
        return read_gift_purchase_history_via_ssr(
            steam_id,
            product,
            currency,
            sent_at_ms,
            end_ms,
            expected_quantity,
            unit_fen,
            total_fen,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }
    let mut all_purchases: BTreeMap<String, Value> = BTreeMap::new();
    let mut all_listings: HashMap<String, Value> = HashMap::new();
    let mut all_assets: HashMap<(String, String, String), Value> = HashMap::new();
    let mut all_events: Vec<Value> = Vec::new();
    let mut start = 0i64;
    let mut expected_total: Option<i64> = None;
    let mut complete = false;

    for _page in 0..MAX_GIFT_HISTORY_PAGES {
        let path = format!("/market/myhistory/?start={start}&count=100&norender=1");
        let reply = community_request(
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
        if reply.status == 404 && start == 0 {
            return read_gift_purchase_history_via_ssr(
                steam_id,
                product,
                currency,
                sent_at_ms,
                end_ms,
                expected_quantity,
                unit_fen,
                total_fen,
                cookies_header,
                proxy,
                gate,
                base_origin_override,
            )
            .await;
        }
        if reply.status != 200 {
            return Err(ListingError::Community(CommunityError::HttpStatus {
                status: reply.status,
                detail: "采购历史读取失败".into(),
            }));
        }
        let d: Value = serde_json::from_str(&reply.body)
            .map_err(|_| ListingError::InvalidQuote("采购历史响应非 JSON".into()))?;
        let ok = d.get("success") == Some(&Value::Bool(true))
            || d.get("success").and_then(val_i64) == Some(1);
        let n = d.get("total_count").and_then(val_i64).filter(|&v| v >= 0);
        let size = d.get("pagesize").and_then(val_i64).filter(|&v| (1..=100).contains(&v));
        let got_start = d.get("start").and_then(val_i64);
        if !ok || n.is_none() || size.is_none() || got_start != Some(start) || expected_total.is_some_and(|t| Some(t) != n) {
            return Err(ListingError::InvalidQuote("采购历史分页未完整核实".into()));
        }
        let n = n.unwrap();
        let size = size.unwrap();
        expected_total = Some(n);

        let mut page_oldest_sec: Option<i64> = None;
        if let Some(pobj) = d.get("purchases").and_then(Value::as_object) {
            for a in pobj.values() {
                let pid = a.get("purchaseid").and_then(val_id_string).ok_or_else(|| {
                    ListingError::InvalidQuote("采购历史成交编号无效".into())
                })?;
                if all_purchases.contains_key(&pid) {
                    return Err(ListingError::InvalidQuote("采购历史成交编号重复".into()));
                }
                if let Some(ts) = a.get("time_sold").and_then(val_i64).filter(|&t| t > 0) {
                    page_oldest_sec = Some(page_oldest_sec.map_or(ts, |m| m.min(ts)));
                }
                all_purchases.insert(pid, a.clone());
            }
        }
        if let Some(lobj) = d.get("listings").and_then(Value::as_object) {
            for (k, v) in lobj {
                let lid = v.get("listingid").and_then(val_id_string).unwrap_or_else(|| k.clone());
                all_listings.insert(lid, v.clone());
            }
        }
        if let Some(ev) = d.get("events") {
            let mut push_ev = |v: &Value| {
                if let Some(ts) = v.get("time_event").and_then(val_i64).filter(|&t| t > 0) {
                    page_oldest_sec = Some(page_oldest_sec.map_or(ts, |m| m.min(ts)));
                }
                all_events.push(v.clone());
            };
            if let Some(arr) = ev.as_array() {
                for v in arr {
                    push_ev(v);
                }
            } else if let Some(obj) = ev.as_object() {
                for v in obj.values() {
                    push_ev(v);
                }
            }
        }
        if let Some(aobj) = d.get("assets").and_then(Value::as_object) {
            for (appid, ctxs) in aobj {
                if let Some(cobj) = ctxs.as_object() {
                    for (ctxid, assets) in cobj {
                        if let Some(mobj) = assets.as_object() {
                            for (aid, desc) in mobj {
                                all_assets.insert((appid.clone(), ctxid.clone(), aid.clone()), desc.clone());
                            }
                        }
                    }
                }
            }
        }
        start += size;
        // Stop once all history is scanned or newest-first paging has passed below the purchase window.
        let window_covered = page_oldest_sec.is_some_and(|ts| ts < (sent_at_ms / 1000).saturating_sub(60));
        if start >= n || window_covered {
            complete = true;
            break;
        }
    }
    if !complete {
        return Err(ListingError::InvalidQuote("采购历史未完整核实".into()));
    }

    let min_sec = sent_at_ms / 1000;
    let max_sec = end_ms / 1000;
    let mut quantity = 0i64;
    let mut spent_fen = 0i64;
    let mut receipts_map: BTreeMap<String, i64> = BTreeMap::new();
    let mut entries = Vec::new();

    for (pid, a) in all_purchases {
        if a.get("steamid_purchaser").and_then(Value::as_str) != Some(steam_id) {
            continue;
        }
        let Some(lid) = a.get("listingid").and_then(val_id_string) else {
            continue;
        };
        let Some(listing) = all_listings.get(&lid) else {
            continue;
        };
        let Some(sold) = listing.get("asset") else {
            continue;
        };
        let sold_app = sold.get("appid").and_then(val_i64).and_then(|v| u32::try_from(v).ok());
        let sold_ctx = sold
            .get("contextid")
            .and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())));
        let sold_id = sold
            .get("id")
            .or_else(|| sold.get("assetid"))
            .and_then(val_id_string);
        if sold_app != Some(product.appid()) || sold_ctx.as_deref() != Some(product.contextid()) {
            continue;
        }
        let Some(sold_id) = sold_id else { continue };
        let desc = all_assets.get(&(product.appid().to_string(), product.contextid().to_string(), sold_id));
        if desc.and_then(|v| v.get("market_hash_name")).and_then(Value::as_str) != Some(product.market_hash_name()) {
            continue;
        }
        let Some(time_sold) = a.get("time_sold").and_then(val_i64).filter(|&t| t >= min_sec && t <= max_sec) else {
            continue;
        };
        let matching_events: Vec<&Value> = all_events
            .iter()
            .filter(|e| {
                e.get("purchaseid").and_then(val_id_string).as_deref() == Some(pid.as_str())
                    && e.get("listingid").and_then(val_id_string).as_deref() == Some(lid.as_str())
                    && e.get("event_type").and_then(val_i64) == Some(4)
                    && e.get("time_event").and_then(val_i64) == Some(time_sold)
            })
            .collect();
        if matching_events.len() != 1 {
            return Err(ListingError::InvalidQuote("采购历史事件核对失败".into()));
        }
        if let Some(actor) = matching_events[0].get("steamid_actor").and_then(Value::as_str) {
            if actor != steam_id {
                return Err(ListingError::InvalidQuote("采购历史操作者不一致".into()));
            }
        }
        for bad_flag in ["failed", "needs_rollback", "funds_revoked", "funds_returned", "added_tax"] {
            if a.get(bad_flag).and_then(val_i64).is_some_and(|n| n != 0) {
                return Err(ListingError::InvalidQuote("采购历史存在失败、退款或额外税标记".into()));
            }
        }
        let cur = a.get("currencyid").and_then(val_i64).and_then(currency_id);
        let paid = a.get("paid_amount").and_then(val_i64).filter(|&n| n >= 0);
        let fee = a.get("paid_fee").and_then(val_i64).filter(|&n| n >= 0);
        let asset = a.get("asset");
        let amt = asset.and_then(|v| v.get("amount")).and_then(val_i64).filter(|&n| n > 0);
        let a_app = asset.and_then(|v| v.get("appid")).and_then(val_i64).and_then(|v| u32::try_from(v).ok());
        let a_ctx = asset.and_then(|v| v.get("contextid")).and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())));
        let src_id = asset.and_then(|v| v.get("id").or_else(|| v.get("assetid"))).and_then(val_id_string);
        if cur != Some(currency) || paid.is_none() || fee.is_none() || amt.is_none() || a_app != Some(product.appid()) || a_ctx.as_deref() != Some(product.contextid()) || src_id.is_none() {
            return Err(ListingError::InvalidQuote("采购历史的买方、币种或资产字段未核实".into()));
        }
        let amount = amt.unwrap();
        let cost = paid.unwrap().saturating_add(fee.unwrap());
        if cost < 1 || cost > unit_fen.saturating_mul(amount) {
            return Err(ListingError::InvalidQuote("采购历史支出超出原买单价格".into()));
        }
        quantity = quantity.saturating_add(amount);
        spent_fen = spent_fen.saturating_add(cost);
        if quantity > expected_quantity || spent_fen > total_fen {
            return Err(ListingError::InvalidQuote("采购历史成交超出原批次范围".into()));
        }
        let asset_obj = asset.unwrap();
        let transferred = asset_obj.get("new_id").is_some() || asset_obj.get("new_contextid").is_some();
        let src_id = src_id.unwrap();
        let final_assetid = if transferred {
            let nid = asset_obj.get("new_id").and_then(val_id_string).ok_or_else(|| {
                ListingError::InvalidQuote("采购历史买方接收资产编号未核实".into())
            })?;
            let nctx = asset_obj.get("new_contextid").and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())));
            if nctx.as_deref() != Some(product.contextid()) {
                return Err(ListingError::InvalidQuote("采购历史买方接收库存上下文未核实".into()));
            }
            nid
        } else {
            src_id.clone()
        };
        *receipts_map.entry(final_assetid.clone()).or_insert(0) += amount;
        entries.push(GiftPurchaseHistoryEntry {
            purchase_id: pid,
            listing_id: lid,
            assetid: final_assetid,
            source_assetid: transferred.then_some(src_id),
            amount,
            spent_fen: cost,
            currency,
            sold_at_ms: time_sold * 1000,
        });
    }

    Ok(GiftPurchaseHistoryProof {
        quantity,
        spent_fen,
        receipts: receipts_map
            .into_iter()
            .map(|(assetid, amount)| PurchasedReceipt { assetid, amount })
            .collect(),
        entries,
    })
}

fn extract_js_var_digits(html: &str, var_name: &str) -> Option<String> {
    let idx = html.find(var_name)?;
    let rest = &html[idx + var_name.len()..];
    let rest = rest.trim_start().strip_prefix('=')?.trim_start();
    let rest = rest.trim_start_matches(['"', '\'']);
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    (!digits.is_empty()).then_some(digits)
}

fn extract_js_string_literal(html: &str, var_name: &str) -> Option<String> {
    let idx = html.find(var_name)?;
    let rest = html[idx + var_name.len()..].trim_start().strip_prefix('=')?.trim_start();
    if !rest.starts_with('"') {
        return None;
    }
    let mut escaped = false;
    let mut end = None;
    for (i, ch) in rest.char_indices().skip(1) {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            end = Some(i + 1);
            break;
        }
    }
    let literal = &rest[..end?];
    serde_json::from_str::<String>(literal).ok()
}

pub fn parse_gift_target_html(html: &str, target: &ParsedTradeLink) -> ListingResult<GiftTargetIdentity> {
    let partner_sid = extract_js_var_digits(html, "g_ulTradePartnerSteamID").or_else(|| {
        let idx = html.find("UserThem.SetSteamId(")?;
        let rest = html[idx + "UserThem.SetSteamId(".len()..].trim_start().trim_start_matches(['"', '\'']);
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        is_valid_steam_id_17(&digits).then_some(digits)
    });
    let mine = extract_js_var_digits(html, "g_daysMyEscrow").and_then(|s| s.parse::<i64>().ok());
    let theirs = extract_js_var_digits(html, "g_daysTheirEscrow").and_then(|s| s.parse::<i64>().ok());
    if partner_sid.as_deref() != Some(target.steamid.as_str()) || mine.is_none() || theirs.is_none() {
        return Err(ListingError::InvalidQuote(
            "目标账号或交易资格无法核实，请检查交易链接".into(),
        ));
    }
    let escrow_days = mine.unwrap().max(theirs.unwrap());
    if !(0..=15).contains(&escrow_days) {
        return Err(ListingError::InvalidQuote("交易暂挂期限无法核实".into()));
    }
    let name = extract_js_string_literal(html, "g_strTradePartnerPersonaName")
        .map(|s| sanitize_gift_message(&s))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| target.steamid.clone())
        .chars()
        .take(100)
        .collect();
    Ok(GiftTargetIdentity {
        steamid: target.steamid.clone(),
        name,
        escrow_days,
    })
}

pub async fn read_gift_target(
    steam_id: &str,
    target: &ParsedTradeLink,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<GiftTargetIdentity> {
    let qs: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("partner", &target.partner)
        .append_pair("token", &target.token)
        .finish();
    let path = format!("/tradeoffer/new/?{qs}");
    let reply = community_request(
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
            detail: "目标账号页面读取失败，请稍后重试".into(),
        }));
    }
    parse_gift_target_html(&reply.body, target)
}

/// Sends a strictly one-way Steam Trade Offer (`them.assets = []`) limited to whitelisted Key/Gems assets.
#[allow(clippy::too_many_arguments)]
pub async fn submit_gift_trade_offer(
    steam_id: &str,
    session_id: &str,
    target: &ParsedTradeLink,
    assets: &[GiftOfferAsset],
    marker: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<SendGiftOfferOutcome> {
    if !is_valid_steam_id_17(steam_id) || !is_valid_session_id(session_id) {
        return Err(ListingError::Community(CommunityError::SessionInvalid(
            "赠送报价会话无效".into(),
        )));
    }
    if assets.is_empty() || assets.len() > 100 || marker.is_empty() || marker.len() > 128 {
        return Err(ListingError::InvalidQuote("赠送报价资产数量或标记无效".into()));
    }
    let mut seen = HashSet::new();
    let mut me_assets = Vec::with_capacity(assets.len());
    for a in assets {
        let p = GiftProduct::parse(&a.product)?;
        if a.appid != p.appid()
            || a.contextid != p.contextid()
            || !is_valid_numeric_id(&a.assetid)
            || !(1..=100).contains(&a.amount)
            || !seen.insert((a.appid, a.contextid.clone(), a.assetid.clone()))
        {
            return Err(ListingError::InvalidQuote("仅支持单向赠送不重复的白名单物品".into()));
        }
        me_assets.push(json!({
            "appid": a.appid,
            "contextid": a.contextid,
            "assetid": a.assetid,
            "amount": a.amount,
        }));
    }
    let json_tradeoffer = json!({
        "newversion": true,
        "version": me_assets.len() + 1,
        "me": { "assets": me_assets, "currency": [], "ready": false },
        "them": { "assets": [], "currency": [], "ready": false },
    })
    .to_string();
    let create_params = json!({ "trade_offer_access_token": target.token }).to_string();
    let referer = format!(
        "https://steamcommunity.com/tradeoffer/new/?partner={}&token={}",
        target.partner, target.token
    );
    let form: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("sessionid", session_id)
        .append_pair("serverid", "1")
        .append_pair("partner", &target.steamid)
        .append_pair("tradeoffermessage", marker)
        .append_pair("json_tradeoffer", &json_tradeoffer)
        .append_pair("captcha", "")
        .append_pair("trade_offer_create_params", &create_params)
        .finish();

    let reply = match community_request(
        steam_id,
        Method::POST,
        "/tradeoffer/new/send",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
        &[("Referer", &referer)],
        Some(&form),
    )
    .await
    {
        Ok(r) => r,
        Err(e @ CommunityError::GateThrottled { .. })
        | Err(e @ CommunityError::GateTimeout { .. })
        | Err(e @ CommunityError::Cancelled(_)) => return Err(ListingError::Community(e)),
        Err(other) => {
            return Ok(SendGiftOfferOutcome::Unknown {
                summary: GiftResponseSummary {
                    status: 0,
                    format: "network".into(),
                    result: None,
                    message: Some(sanitize_gift_message(&other.to_string())),
                    order_id: None,
                    need_confirmation: false,
                    challenge_id: None,
                },
            });
        }
    };

    let parsed = match serde_json::from_str::<Value>(&reply.body) {
        Ok(v) => v,
        Err(_) => {
            return Ok(SendGiftOfferOutcome::Unknown {
                summary: GiftResponseSummary {
                    status: reply.status,
                    format: "non-json".into(),
                    result: None,
                    message: Some(format!("报价发送返回非 JSON（HTTP {}）", reply.status)),
                    order_id: None,
                    need_confirmation: false,
                    challenge_id: None,
                },
            });
        }
    };
    if reply.status == 200 {
        if let Some(offer_id) = parsed.get("tradeofferid").and_then(val_id_string) {
            let needs_mobile = parsed
                .get("needs_mobile_confirmation")
                .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
                .unwrap_or(false);
            let needs_email = parsed
                .get("needs_email_confirmation")
                .and_then(|v| v.as_bool().or_else(|| val_i64(v).map(|n| n != 0)))
                .unwrap_or(false);
            return Ok(SendGiftOfferOutcome::Sent {
                offer_id,
                needs_mobile_confirmation: needs_mobile,
                needs_email_confirmation: needs_email,
            });
        }
    }
    let mut summary = GiftResponseSummary::from_json(&parsed, reply.status);
    if summary.message.is_none() {
        summary.message = parsed
            .get("strError")
            .and_then(Value::as_str)
            .map(sanitize_gift_message)
            .filter(|s| !s.is_empty());
    }
    Ok(SendGiftOfferOutcome::Unknown { summary })
}

pub fn matches_gift_offer(offer: &Value, expected_assets: &[GiftOfferAsset], partner_id32: &str) -> bool {
    let Some(oid) = offer.get("tradeofferid").and_then(val_id_string) else {
        return false;
    };
    if oid.is_empty() || offer.get("is_our_offer").and_then(Value::as_bool) != Some(true) {
        return false;
    }
    let other = offer
        .get("accountid_other")
        .and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())));
    if other.as_deref() != Some(partner_id32) {
        return false;
    }
    if offer
        .get("items_to_receive")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
    {
        return false;
    }
    let Some(give) = offer.get("items_to_give").and_then(Value::as_array) else {
        return false;
    };
    if give.len() != expected_assets.len() {
        return false;
    }
    expected_assets.iter().all(|a| {
        give.iter()
            .filter(|x| {
                x.get("appid").and_then(val_i64).and_then(|v| u32::try_from(v).ok()) == Some(a.appid)
                    && x.get("contextid")
                        .and_then(|v| v.as_str().map(str::to_string).or_else(|| val_i64(v).map(|n| n.to_string())))
                        .as_deref()
                        == Some(a.contextid.as_str())
                    && x.get("assetid").and_then(val_id_string).as_deref() == Some(a.assetid.as_str())
                    && x.get("amount").and_then(val_i64) == Some(a.amount)
            })
            .count()
            == 1
    })
}

/// Calls read-only `IEconService/{GetTradeOffer|GetTradeOffers|GetTradeStatus}/v1/` over the bound proxy.
pub async fn query_econ_service(
    steam_id: &str,
    method: &str,
    params: &[(&str, &str)],
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    api_origin_override: Option<&str>,
) -> ListingResult<Value> {
    if !matches!(method, "GetTradeOffer" | "GetTradeOffers" | "GetTradeStatus") {
        return Err(ListingError::InvalidQuote("不支持的 IEconService 方法".into()));
    }
    let access_token = extract_steam_access_token(cookies_header, steam_id)?;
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
            .map_err(|e| ListingError::Community(CommunityError::Transport(sanitize_proxy_error(&e))))?;
    let url = {
        let mut ser = form_urlencoded::Serializer::new(String::new());
        ser.append_pair("access_token", &access_token);
        for &(k, v) in params {
            ser.append_pair(k, v);
        }
        format!("{base_origin}/IEconService/{method}/v1/?{}", ser.finish())
    };
    let mut headers = HeaderMap::new();
    headers.insert(USER_AGENT, HeaderValue::from_static(COMMUNITY_USER_AGENT));
    let mut resp = client
        .request(Method::GET, &url, headers, &[])
        .await
        .map_err(|e| ListingError::Community(CommunityError::Transport(sanitize_proxy_error(&e))))?;
    let status = resp.status().as_u16();
    if status == 429 {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let ra = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok());
        let applied = gate.penalize(parse_retry_after_ms(ra, now_ms));
        return Err(ListingError::Community(CommunityError::Throttled {
            retry_after_ms: applied,
        }));
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| {
        ListingError::Community(CommunityError::Transport("econ_body_read_error".into()))
    })? {
        if buf.len().saturating_add(chunk.len()) > MAX_ECON_BODY_BYTES {
            return Err(ListingError::Community(CommunityError::Integrity(
                "IEconService response exceeded 4 MiB limit".into(),
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    if status != 200 {
        return Err(ListingError::Community(CommunityError::HttpStatus {
            status,
            detail: "交易状态接口不可用".into(),
        }));
    }
    let parsed: Value = serde_json::from_slice(&buf)
        .map_err(|_| ListingError::InvalidQuote("交易状态接口返回非 JSON".into()))?;
    parsed
        .get("response")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| ListingError::InvalidQuote("交易状态接口不可用".into()))
}

/// Approves a single Steam mobile confirmation for gift workflows (`type=12` buy order or `type=2`
/// trade offer) after strict unique matching via `select_unique_confirmation_by_type`.
/// Never follows 3xx redirects and never retries unknown outcomes.
#[allow(clippy::too_many_arguments)]
pub async fn approve_gift_confirmation(
    steam_id: &str,
    identity_secret_b64: &str,
    time_secs: i64,
    confirmations: &[MobileConfirmationItem],
    conf_type: i64,
    expected_creator_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> ListingResult<ApproveConfirmationOutcome> {
    if conf_type != MARKET_CONFIRMATION_TYPE_BUY_ORDER
        && conf_type != MARKET_CONFIRMATION_TYPE_TRADE_OFFER
    {
        return Err(ListingError::InvalidConfirmation(format!(
            "仅允许自动确认求购单(type=12)或交易报价(type=2)，拒绝 type={conf_type}"
        )));
    }
    let Some(confirmation) =
        select_unique_confirmation_by_type(confirmations, conf_type, expected_creator_id)?
    else {
        return Ok(ApproveConfirmationOutcome::Accepted);
    };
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

    let reply = match community_request(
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
            reason: format!("ajaxop 返回 HTTP {}，请只读回查", reply.status),
        });
    }
    let Ok(parsed) = serde_json::from_str::<Value>(&reply.body) else {
        return Ok(ApproveConfirmationOutcome::Unknown {
            reason: "ajaxop 返回非 JSON，请只读回查".into(),
        });
    };
    let ok = parsed.get("success") == Some(&Value::Bool(true))
        || parsed.get("success").and_then(val_i64) == Some(1);
    if ok {
        Ok(ApproveConfirmationOutcome::Accepted)
    } else {
        Ok(ApproveConfirmationOutcome::Unknown {
            reason: format!(
                "ajaxop 未返回明确 success=true（{}），不自动重试",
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

    #[test]
    fn parse_trade_link_validates_strict_format_and_converts_steamid() {
        let parsed = parse_trade_link(
            "https://steamcommunity.com/tradeoffer/new/?partner=123456789&token=AbC_123-xy",
        )
        .unwrap();
        assert_eq!(parsed.partner, "123456789");
        assert_eq!(parsed.token, "AbC_123-xy");
        assert_eq!(parsed.steamid, (STEAM_ID64_BASE + 123_456_789).to_string());

        assert!(parse_trade_link("http://steamcommunity.com/tradeoffer/new/?partner=123&token=abcdef").is_err());
        assert!(parse_trade_link("https://steamcommunity.com/tradeoffer/new/?partner=123&token=abcdef&extra=1").is_err());
        assert!(parse_trade_link("https://evil.com/tradeoffer/new/?partner=123&token=abcdef").is_err());
        assert!(parse_trade_link("https://steamcommunity.com/tradeoffer/new/?partner=0&token=abcdef").is_err());
    }

    #[test]
    fn parse_gift_orderbook_handles_compact_and_rejects_malformed() {
        let ok_json = json!({
            "data": {
                "success": true,
                "data": {
                    "eCurrency": 23,
                    "amtMinSellOrder": 1750,
                    "cSellOrders": 50,
                    "rgCompactSellOrders": [1750, 12, 1751, 5]
                }
            }
        });
        let q = parse_gift_orderbook_json(&ok_json, 23).unwrap();
        assert_eq!(q.unit_fen, 1750);
        assert_eq!(q.available, 12);

        let bad_odd = json!({
            "data": {
                "success": true,
                "data": {
                    "eCurrency": 23,
                    "amtMinSellOrder": 1750,
                    "rgCompactSellOrders": [1750]
                }
            }
        });
        assert!(parse_gift_orderbook_json(&bad_odd, 23).is_err());
    }

    #[test]
    fn parse_purchased_receipts_derives_stack_amount_from_filled() {
        let stack = json!({
            "success": 1,
            "quantity": 5,
            "quantity_remaining": 2,
            "purchases": [
                {"appid": 753, "contextid": "6", "assetid": "9990001"}
            ]
        });
        let rs = parse_purchased_receipts(&stack, GiftProduct::Gems, Some(5)).unwrap();
        assert_eq!(rs.len(), 1);
        assert_eq!(rs[0].assetid, "9990001");
        assert_eq!(rs[0].amount, 3);
    }

    #[test]
    fn parse_gift_target_html_extracts_partner_name_and_escrow() {
        let target = parse_trade_link(
            "https://steamcommunity.com/tradeoffer/new/?partner=1000&token=abcDEF12",
        )
        .unwrap();
        let html = format!(
            r#"<script>var g_ulTradePartnerSteamID = "{}"; var g_strTradePartnerPersonaName = "Alice &amp; Bob"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#,
            target.steamid
        );
        let id = parse_gift_target_html(&html, &target).unwrap();
        assert_eq!(id.steamid, target.steamid);
        assert_eq!(id.name, "Alice &amp; Bob");
        assert_eq!(id.escrow_days, 0);
    }

    #[test]
    fn matches_gift_offer_rejects_two_way_trades_and_mismatched_assets() {
        let assets = vec![GiftOfferAsset {
            product: "key".into(),
            appid: 440,
            contextid: "2".into(),
            assetid: "12345".into(),
            amount: 1,
            name: "曼恩公司供应商钥匙".into(),
            inventory_amount: 1,
        }];
        let good = json!({
            "tradeofferid": "98765",
            "is_our_offer": true,
            "accountid_other": 1000,
            "items_to_receive": [],
            "items_to_give": [{"appid": 440, "contextid": "2", "assetid": "12345", "amount": "1"}]
        });
        assert!(matches_gift_offer(&good, &assets, "1000"));

        let two_way = json!({
            "tradeofferid": "98765",
            "is_our_offer": true,
            "accountid_other": 1000,
            "items_to_receive": [{"appid": 440, "contextid": "2", "assetid": "999"}],
            "items_to_give": [{"appid": 440, "contextid": "2", "assetid": "12345", "amount": "1"}]
        });
        assert!(!matches_gift_offer(&two_way, &assets, "1000"));
    }

    #[test]
    fn parse_billing_from_wallet_html_extracts_country_and_rejects_mismatch() {
        let ok_html = r#"<script>var g_rgWalletInfo = {"wallet_currency":23,"wallet_country":"CN","wallet_balance":"12000"};</script>"#;
        let info = parse_billing_from_wallet_html(ok_html, 23).unwrap();
        assert_eq!(info.country, "CN");
        assert_eq!(info.currency, 23);

        // Currency mismatch must fail closed.
        assert!(parse_billing_from_wallet_html(ok_html, 8).is_err());

        // Missing or invalid country code must fail closed.
        let no_country = r#"<script>var g_rgWalletInfo = {"wallet_currency":23,"wallet_country":""};</script>"#;
        assert!(parse_billing_from_wallet_html(no_country, 23).is_err());

        // Explicit billing requirement flag must fail closed.
        let req_billing = r#"<script>var g_bRequireBillingInfo = true; var g_rgWalletInfo = {"wallet_currency":1,"wallet_country":"US"};</script>"#;
        assert!(parse_billing_from_wallet_html(req_billing, 1).is_err());
    }

    #[test]
    fn parse_tradable_after_ms_prefers_cache_expiration_and_handles_steam_formats() {
        // Reference: 2026-12-05 15:00:00 UTC
        let ref_dec5 = chrono::DateTime::parse_from_rfc3339("2026-12-05T15:00:00Z")
            .unwrap()
            .timestamp_millis();

        // 1. Authoritative ISO-8601 cache_expiration wins over text
        let expected_cache = chrono::DateTime::parse_from_rfc3339("2026-12-08T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(
                Some("2026-12-08T08:00:00Z"),
                "Tradable After: 11 Dec @ 12:00am",
                ref_dec5,
            ),
            Some(expected_cache)
        );

        // 2. Live observed Steam format without timezone/year in winter (PST = UTC-8 -> 08:00 UTC)
        let expected_dec8_pst = chrono::DateTime::parse_from_rfc3339("2026-12-08T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(None, "Tradable After: 8 Dec @ 12:00am", ref_dec5),
            Some(expected_dec8_pst)
        );

        // 3. Summer DST date (July -> PDT = UTC-7 -> 07:00 UTC)
        let ref_jul1 = chrono::DateTime::parse_from_rfc3339("2026-07-01T15:00:00Z")
            .unwrap()
            .timestamp_millis();
        let expected_jul8_pdt = chrono::DateTime::parse_from_rfc3339("2026-07-08T07:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(None, "Tradable After: 8 Jul @ 12:00am", ref_jul1),
            Some(expected_jul8_pdt)
        );

        // 4. Year rollover (Dec 29 seeing `4 Jan @ 12:00am` resolves to next year)
        let ref_dec29 = chrono::DateTime::parse_from_rfc3339("2026-12-29T15:00:00Z")
            .unwrap()
            .timestamp_millis();
        let expected_jan4_2027 = chrono::DateTime::parse_from_rfc3339("2027-01-04T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(None, "Tradable After: 4 Jan @ 12:00am", ref_dec29),
            Some(expected_jan4_2027)
        );

        // 5. Recently expired lock (Dec 10 seeing `8 Dec @ 12:00am` stays in 2026, not 2027)
        let ref_dec10 = chrono::DateTime::parse_from_rfc3339("2026-12-10T15:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(None, "Tradable After: 8 Dec @ 12:00am", ref_dec10),
            Some(expected_dec8_pst)
        );

        // 6. Explicit GMT format with year & parenthesized clock
        let expected_gmt = chrono::DateTime::parse_from_rfc3339("2026-12-11T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            parse_tradable_after_ms(
                None,
                "Tradable & Marketable After: Dec 11, 2026 (8:00:00) GMT",
                ref_dec5,
            ),
            Some(expected_gmt)
        );

        // 7. Unparseable restriction returns None gracefully
        assert_eq!(
            parse_tradable_after_ms(None, "Not Tradable", ref_dec5),
            None
        );
    }

    #[test]
    fn parse_ssr_gift_purchase_history_reconciles_gems_and_ignores_sales() {
        let sid = "76561198000011005";
        let sent_at_ms = 1_796_480_000_000i64;
        let end_ms = sent_at_ms + 30_000;
        let qd = json!({
            "queries": [{
                "queryKey": ["history"],
                "state": {
                    "data": {
                        "pages": [{
                            "eresult": 1,
                            "more": false,
                            "events": [
                                {
                                    "event_type": 3,
                                    "time_event": sent_at_ms + 2_000,
                                    "listing": {
                                        "listingid": "7711000001",
                                        "asset": {"appid": 5045040, "contextid": "2", "id": "555001", "original_amount": "1"}
                                    },
                                    "description": {"appid": 5045040, "market_hash_name": "Mythic Egg"},
                                    "purchase": {"received_amount": "12", "received_currencyid": "2023"}
                                },
                                {
                                    "event_type": 4,
                                    "time_event": sent_at_ms + 5_000,
                                    "listing": {
                                        "listingid": "7711000002",
                                        "asset": {
                                            "appid": 753,
                                            "contextid": "6",
                                            "id": "40375192080",
                                            "amount": "0",
                                            "original_amount": "166",
                                            "unowned_id": "40387339727",
                                            "unowned_contextid": "6"
                                        }
                                    },
                                    "description": {"appid": 753, "market_hash_name": "753-Sack of Gems"},
                                    "purchase": {
                                        "paid_amount": "386",
                                        "paid_fee": "57",
                                        "added_tax": "0",
                                        "currencyid": "2023"
                                    }
                                }
                            ]
                        }]
                    }
                }
            }]
        });
        let ndjson = format!(
            "{}\n{}\n{}\n",
            json!({"queryData": qd.to_string()}),
            json!({"steamid": sid}),
            json!({"eresult": 1})
        );

        let proof = parse_ssr_gift_purchase_history_from_route_data(
            &ndjson,
            sid,
            GiftProduct::Gems,
            23,
            sent_at_ms,
            end_ms,
            1,
            443,
            443,
        )
        .unwrap();
        assert_eq!(proof.quantity, 1);
        assert_eq!(proof.spent_fen, 443);
        assert_eq!(proof.receipts.len(), 1);
        assert_eq!(proof.receipts[0].assetid, "40387339727");
        assert_eq!(proof.receipts[0].amount, 1);
        assert_eq!(proof.entries.len(), 1);
        assert_eq!(proof.entries[0].listing_id, "7711000002");
    }

    #[test]
    fn recipient_pending_offer_limit_matches_explicit_json_rejections_only() {
        let mk = |status: u16, format: &str, msg: Option<&str>| GiftResponseSummary {
            status,
            format: format.into(),
            result: None,
            message: msg.map(str::to_string),
            order_id: None,
            need_confirmation: false,
            challenge_id: None,
        };
        assert!(mk(
            500,
            "json",
            Some("There was an error sending your trade offer. The recipient has too many pending trade offers.")
        )
        .is_recipient_pending_offer_limit());
        assert!(mk(
            500,
            "json",
            Some("You have exceeded the maximum number of pending trade offers.")
        )
        .is_recipient_pending_offer_limit());
        assert!(!mk(500, "network", Some("too many pending trade offers"))
            .is_recipient_pending_offer_limit());
        assert!(!mk(500, "json", Some("There was an error sending your trade offer. (16)"))
            .is_recipient_pending_offer_limit());
        assert!(!mk(500, "json", Some("You have exceeded the maximum number of items."))
            .is_recipient_pending_offer_limit());
        assert!(!mk(200, "json", Some("too many pending trade offers"))
            .is_recipient_pending_offer_limit());

        assert!(mk(
            0,
            "network",
            Some("Steam 社区网络传输失败: http_connect_error")
        )
        .is_connect_before_send());
        assert!(mk(
            0,
            "network",
            Some("Steam 社区网络传输失败: pre_dispatch_io_error")
        )
        .is_connect_before_send());
        assert!(!mk(
            0,
            "network",
            Some("Steam 社区网络传输失败: http_request_timeout")
        )
        .is_connect_before_send());
        assert!(!mk(
            0,
            "network",
            Some("Steam 社区网络传输失败: http_transport_error")
        )
        .is_connect_before_send());
        assert!(!mk(
            502,
            "network",
            Some("Steam 社区网络传输失败: http_connect_error")
        )
        .is_connect_before_send());
        assert!(!mk(
            0,
            "json",
            Some("Steam 社区网络传输失败: http_connect_error")
        )
        .is_connect_before_send());
    }

    #[test]
    fn ssr_open_buy_orders_parses_new_paginated_buyorders_schema() {
        let sid = "76561198000000001";
        let qd = json!({
            "queries": [
                {
                    "queryKey": ["buyorders", { "bCountOnly": true }, 0, 50],
                    "state": { "data": { "eResult": 1, "cTotal": 1, "rgItems": [] } }
                },
                {
                    "queryKey": ["buyorders", { "bCountOnly": false }, 0, 50],
                    "state": {
                        "data": {
                            "eResult": 1,
                            "cTotal": 1,
                            "rgItems": [{
                                "order": {
                                    "buy_orderid": "99001122",
                                    "appid": 753,
                                    "price": "440",
                                    "quantity": "2",
                                    "quantity_remaining": "1"
                                },
                                "description": {
                                    "appid": 753,
                                    "market_hash_name": "753-Sack of Gems"
                                }
                            }]
                        }
                    }
                }
            ]
        });
        let ndjson = format!(
            "{}\n{}\n",
            json!({"queryData": qd.to_string()}),
            json!({"steamid": sid})
        );
        let rows = parse_ssr_open_buy_orders_from_route_data(&ndjson, sid).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].buy_orderid, "99001122");
        assert_eq!(rows[0].appid, 753);
        assert_eq!(rows[0].hash, "753-Sack of Gems");
    }

    #[tokio::test]
    async fn read_gift_wallet_parses_delayed_balance_from_billing_and_inventory_fallback() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        async fn spawn_wallet_server(
            billing_status: u16,
            billing_body: String,
            inventory_body: String,
        ) -> (String, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let b_body = billing_body.clone();
                    let i_body = inventory_body.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first = req.lines().next().unwrap_or("");
                        let path = first.split_whitespace().nth(1).unwrap_or("");
                        let (status, body) = if path.starts_with("/market/userbillinginfo") {
                            (billing_status, b_body)
                        } else {
                            (200, i_body)
                        };
                        let resp = format!(
                            "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    });
                }
            });
            (format!("http://{}", addr), handle)
        }

        let sid = "76561198000000099";
        let cookies = format!("sessionid=abcdef1234567890; steamLoginSecure={sid}%7C%7Ctok123");
        let gate = SteamRequestGate::new(0, 0, 0, 5_000);

        // 1. /market/userbillinginfo includes wallet_delayed_balance_cents
        let billing_json = json!({
            "require_billing_info": false,
            "country_code": "JP",
            "wallet_info": {
                "wallet_currency": 8,
                "wallet_balance_cents": 3098,
                "wallet_delayed_balance_cents": 136907,
                "wallet_currency_increment": 100,
                "wallet_market_minimum": 200
            }
        })
        .to_string();
        let (origin1, h1) = spawn_wallet_server(200, billing_json, String::new()).await;
        let w1 = read_gift_wallet(sid, None, &cookies, &ProxySpec::Direct, &gate, Some(&origin1))
            .await
            .unwrap();
        assert_eq!(w1.currency, 8);
        assert_eq!(w1.balance_fen, 3098);
        assert_eq!(w1.delayed_balance_fen, Some(136907));
        assert_eq!(w1.billing_country.as_deref(), Some("JP"));
        h1.abort();

        // 2. /market/userbillinginfo 404 -> fallback to /my/inventory/ with wallet_delayed_balance string
        let inv_html = r#"<script>var g_rgWalletInfo = {"wallet_currency":8,"wallet_country":"JP","wallet_balance":"3098","wallet_delayed_balance":"5500","wallet_currency_increment":100,"wallet_market_minimum":200};</script>"#.to_string();
        let (origin2, h2) = spawn_wallet_server(404, "not found".into(), inv_html).await;
        let w2 = read_gift_wallet(sid, None, &cookies, &ProxySpec::Direct, &gate, Some(&origin2))
            .await
            .unwrap();
        assert_eq!(w2.balance_fen, 3098);
        assert_eq!(w2.delayed_balance_fen, Some(5500));
        h2.abort();

        // 3. Omitted delayed balance -> None without error
        let inv_no_delayed = r#"<script>var g_rgWalletInfo = {"wallet_currency":23,"wallet_country":"CN","wallet_balance":"1200"};</script>"#.to_string();
        let (origin3, h3) = spawn_wallet_server(404, "not found".into(), inv_no_delayed).await;
        let w3 = read_gift_wallet(sid, None, &cookies, &ProxySpec::Direct, &gate, Some(&origin3))
            .await
            .unwrap();
        assert_eq!(w3.currency, 23);
        assert_eq!(w3.balance_fen, 1200);
        assert_eq!(w3.delayed_balance_fen, None);
        h3.abort();
    }
}
