//! Read-only Steam Community HTTP client and single-process serial request gate for Traymon World (AppID 5045040).
//!
//! Safety invariants:
//! - Strictly validated read-only path allowlist:
//!   - `/profiles/<steamId>/inventory/`
//!   - `/inventory/<steamId>/5045040/2?l=english&count=2000[&start_assetid=<digits>]`
//!   - `/market/mylistings/?start=<digits>&count=100&norender=1`
//!   - `/market/myhistory/?start=<digits>&count=100&norender=1`
//!   - `/market/priceoverview/?appid=5045040&currency=<1..=47>&market_hash_name=<encoded>`
//! - Every request travels strictly over the account's bound `ProxySpec` (`AccountHttpClient`),
//!   never using system proxy env vars, and serialized through `SteamRequestGate`
//!   (`min_gap_ms = 1200`, per-account `>= 1000ms`, inventory `>= 6000ms`, 429 `Retry-After` cooldown).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use a3_proxy::{AccountHttpClient, ProxySpec};
use reqwest::header::{HeaderMap, HeaderValue, COOKIE, ORIGIN, REFERER, USER_AGENT};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use url::{form_urlencoded, Url};

use crate::{is_supported_market_app_id, CachedMarketPrice, A3_STEAM_APP_ID};

pub const STEAM_COMMUNITY_ORIGIN: &str = "https://steamcommunity.com";
pub const DEFAULT_MIN_GAP_MS: i64 = 1_200;
pub const DEFAULT_ACCOUNT_GAP_MS: i64 = 1_000;
pub const DEFAULT_INVENTORY_GAP_MS: i64 = 6_000;
pub const DEFAULT_MAX_WAIT_MS: i64 = 180_000;
pub const DEFAULT_429_COOLDOWN_MS: i64 = 900_000;
/// Short global damper when a single proxy exit hits 429, while the offending exit itself
/// cools down for the full `Retry-After` / `DEFAULT_429_COOLDOWN_MS`.
pub const SOFT_GLOBAL_429_DAMPER_MS: i64 = 15_000;
const COMMUNITY_CLIENT_CACHE_TTL: Duration = Duration::from_secs(300);
const COMMUNITY_CLIENT_CACHE_MAX: usize = 64;
const MAX_COMMUNITY_BODY_BYTES: usize = 12 * 1024 * 1024;
const MAX_REDIRECT_HOPS: usize = 5;
const MAX_INVENTORY_PAGES: usize = 30;
const MAX_LISTING_PAGES: usize = 100;
pub(crate) const COMMUNITY_USER_AGENT: &str = "okhttp/4.9.2";

#[derive(Debug, Error)]
pub enum CommunityError {
    #[error("Steam 社区请求路径不在只读白名单内: {0}")]
    InvalidPath(String),
    #[error("Steam 社区登录会话已失效，请重新连接账号: {0}")]
    SessionInvalid(String),
    #[error("Steam 本地请求闸门限流冷却中（未发包），需等待 {retry_after_ms}ms")]
    GateThrottled { retry_after_ms: i64 },
    #[error("Steam 请求频率受限（429），冷却 {retry_after_ms}ms 后重试")]
    Throttled { retry_after_ms: i64 },
    #[error("Steam 请求排队超时（需等待 {retry_after_ms}ms）")]
    GateTimeout { retry_after_ms: i64 },
    #[error("Steam 社区响应格式不完整或校验未通过: {0}")]
    Integrity(String),
    #[error("Steam 社区 HTTP 错误 ({status}): {detail}")]
    HttpStatus { status: u16, detail: String },
    #[error("Steam 请求已因停机取消（未发包）: {0}")]
    Cancelled(String),
    #[error("Steam 社区网络传输失败: {0}")]
    Transport(String),
}

pub type CommunityResult<T> = std::result::Result<T, CommunityError>;

/// Parses an HTTP `Retry-After` header (integer/float seconds or RFC 2822 HTTP-date) into
/// milliseconds from `now_ms`.
pub fn parse_retry_after_ms(raw: Option<&str>, now_ms: i64) -> Option<i64> {
    let text = raw?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(secs) = text.parse::<f64>() {
        if secs.is_finite() && secs >= 0.0 {
            return Some((secs * 1000.0).ceil() as i64);
        }
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(text) {
        let delta = dt.timestamp_millis().saturating_sub(now_ms);
        return Some(delta.max(0));
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteamGateSnapshot {
    pub min_gap_ms: i64,
    pub paused_ms: i64,
    pub cooldown_ms: i64,
    pub retry_after_ms: i64,
    pub throttled: bool,
    pub requests: u64,
    pub waits: u64,
    pub cooldowns: u64,
    pub last_429_at: Option<i64>,
}

#[derive(Debug, Default)]
struct GateInner {
    paused_until: i64,
    retry_until: i64,
    next_slot: i64,
    last_429_at: Option<i64>,
    requests: u64,
    waits: u64,
    cooldowns: u64,
    per_account_next: HashMap<String, i64>,
    per_account_inventory_next: HashMap<String, i64>,
    per_exit_next: HashMap<String, i64>,
    per_exit_retry_until: HashMap<String, i64>,
}

/// Single-process serial request gate:
/// enforces global `min_gap_ms` (default 1200ms), optional per-exit gap, per-account gap (`>= 1000ms`),
/// per-account inventory read gap (`>= 6000ms`), operator pause, and HTTP 429 `Retry-After`.
#[derive(Debug, Clone)]
pub struct SteamRequestGate {
    min_gap_ms: i64,
    exit_gap_ms: i64,
    account_gap_ms: i64,
    inventory_gap_ms: i64,
    max_wait_ms: i64,
    soft_global_429_damper_ms: i64,
    inner: Arc<StdMutex<GateInner>>,
    stop_rx: Option<tokio::sync::watch::Receiver<bool>>,
}

impl Default for SteamRequestGate {
    fn default() -> Self {
        Self::new(
            DEFAULT_MIN_GAP_MS,
            DEFAULT_ACCOUNT_GAP_MS,
            DEFAULT_INVENTORY_GAP_MS,
            DEFAULT_MAX_WAIT_MS,
        )
    }
}

impl SteamRequestGate {
    pub fn new(
        min_gap_ms: i64,
        account_gap_ms: i64,
        inventory_gap_ms: i64,
        max_wait_ms: i64,
    ) -> Self {
        Self {
            min_gap_ms: min_gap_ms.max(0),
            exit_gap_ms: 0,
            account_gap_ms: account_gap_ms.max(0),
            inventory_gap_ms: inventory_gap_ms.max(0),
            max_wait_ms: max_wait_ms.max(0),
            soft_global_429_damper_ms: SOFT_GLOBAL_429_DAMPER_MS,
            inner: Arc::new(StdMutex::new(GateInner::default())),
            stop_rx: None,
        }
    }

    pub fn with_exit_gap_ms(mut self, exit_gap_ms: i64) -> Self {
        self.exit_gap_ms = exit_gap_ms.max(0);
        self
    }

    pub fn with_soft_global_429_damper_ms(mut self, damper_ms: i64) -> Self {
        self.soft_global_429_damper_ms = damper_ms.max(0);
        self
    }

    pub fn with_stop_rx(mut self, stop_rx: tokio::sync::watch::Receiver<bool>) -> Self {
        self.stop_rx = Some(stop_rx);
        self
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
    }

    pub async fn acquire(&self, steam_id: &str, is_inventory: bool) -> CommunityResult<()> {
        self.acquire_for_exit(steam_id, None, is_inventory).await
    }

    pub async fn acquire_for_exit(
        &self,
        steam_id: &str,
        exit_key: Option<&str>,
        is_inventory: bool,
    ) -> CommunityResult<()> {
        let mut waited: i64 = 0;
        loop {
            if self.is_cancelled() {
                return Err(CommunityError::Cancelled(
                    "CANCELLED_BY_SHUTDOWN: halted before Steam request dispatch".into(),
                ));
            }
            let sleep_ms = {
                let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                let now = chrono::Utc::now().timestamp_millis();
                let exit_blocked = exit_key
                    .and_then(|k| g.per_exit_retry_until.get(k).copied())
                    .unwrap_or(0);
                let blocked = g
                    .paused_until
                    .max(g.retry_until)
                    .max(exit_blocked)
                    .saturating_sub(now);
                let global_wait = g.next_slot.saturating_sub(now);
                let exit_wait = if self.exit_gap_ms > 0 {
                    exit_key
                        .filter(|k| !k.is_empty())
                        .and_then(|k| g.per_exit_next.get(k).copied())
                        .unwrap_or(0)
                        .saturating_sub(now)
                } else {
                    0
                };
                let acct_wait = g
                    .per_account_next
                    .get(steam_id)
                    .copied()
                    .unwrap_or(0)
                    .saturating_sub(now);
                let inv_wait = if is_inventory {
                    g.per_account_inventory_next
                        .get(steam_id)
                        .copied()
                        .unwrap_or(0)
                        .saturating_sub(now)
                } else {
                    0
                };
                let wait = blocked
                    .max(global_wait)
                    .max(exit_wait)
                    .max(acct_wait)
                    .max(inv_wait);
                if wait <= 0 {
                    if self.is_cancelled() {
                        return Err(CommunityError::Cancelled(
                            "CANCELLED_BY_SHUTDOWN: halted before Steam request dispatch".into(),
                        ));
                    }
                    g.next_slot = now.saturating_add(self.min_gap_ms);
                    if self.exit_gap_ms > 0 {
                        if let Some(key) = exit_key.filter(|k| !k.is_empty()) {
                            if g.per_exit_next.len() > 256 {
                                g.per_exit_next.retain(|_, until| *until > now);
                            }
                            g.per_exit_next
                                .insert(key.to_string(), now.saturating_add(self.exit_gap_ms));
                        }
                    }
                    g.per_account_next
                        .insert(steam_id.to_string(), now.saturating_add(self.account_gap_ms));
                    if is_inventory {
                        g.per_account_inventory_next.insert(
                            steam_id.to_string(),
                            now.saturating_add(self.inventory_gap_ms),
                        );
                    }
                    g.requests += 1;
                    return Ok(());
                }
                if blocked > 0 && blocked > self.max_wait_ms {
                    return Err(CommunityError::GateThrottled {
                        retry_after_ms: blocked,
                    });
                }
                let step = wait.min(1_000);
                if waited.saturating_add(step) > self.max_wait_ms {
                    return Err(CommunityError::GateTimeout {
                        retry_after_ms: wait,
                    });
                }
                waited = waited.saturating_add(step);
                g.waits += 1;
                step
            };
            if let Some(ref rx) = self.stop_rx {
                let mut rx = rx.clone();
                let cancelled = tokio::select! {
                    biased;
                    _ = async {
                        while !*rx.borrow() {
                            if rx.changed().await.is_err() {
                                if !*rx.borrow() {
                                    std::future::pending::<()>().await;
                                }
                                break;
                            }
                        }
                    } => *rx.borrow(),
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms as u64)) => false,
                };
                if cancelled {
                    return Err(CommunityError::Cancelled(
                        "CANCELLED_BY_SHUTDOWN: halted during Steam request gate wait".into(),
                    ));
                }
            } else {
                tokio::time::sleep(Duration::from_millis(sleep_ms as u64)).await;
            }
        }
    }

    pub fn penalize(&self, retry_after_ms: Option<i64>) -> i64 {
        self.penalize_for_exit(None, retry_after_ms)
    }

    pub fn penalize_for_exit(&self, exit_key: Option<&str>, retry_after_ms: Option<i64>) -> i64 {
        let now = chrono::Utc::now().timestamp_millis();
        let wait = retry_after_ms
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_429_COOLDOWN_MS);
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.last_429_at = Some(now);
        g.cooldowns += 1;
        if let Some(key) = exit_key.filter(|k| !k.is_empty() && !k.eq_ignore_ascii_case("direct")) {
            g.per_exit_retry_until.retain(|_, until| *until > now);
            let exit_until = g
                .per_exit_retry_until
                .get(key)
                .copied()
                .unwrap_or(0)
                .max(now.saturating_add(wait));
            g.per_exit_retry_until.insert(key.to_string(), exit_until);
            // Apply only the configured brief global damper (0 for isolated multi-exit pools)
            // so healthy proxy exits are not frozen when one exit hits 429.
            if self.soft_global_429_damper_ms > 0 {
                let soft = wait.min(self.soft_global_429_damper_ms);
                g.retry_until = g.retry_until.max(now.saturating_add(soft));
            }
            exit_until.saturating_sub(now).max(0)
        } else {
            g.retry_until = g.retry_until.max(now.saturating_add(wait));
            g.retry_until.saturating_sub(now).max(0)
        }
    }

    pub fn pause(&self, duration_ms: i64) {
        if duration_ms <= 0 {
            return;
        }
        let now = chrono::Utc::now().timestamp_millis();
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.paused_until = g.paused_until.max(now.saturating_add(duration_ms));
    }

    pub fn resume(&self) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.paused_until = 0;
    }

    pub fn snapshot(&self) -> SteamGateSnapshot {
        let now = chrono::Utc::now().timestamp_millis();
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let paused_ms = g.paused_until.saturating_sub(now).max(0);
        let cooldown_ms = g.retry_until.saturating_sub(now).max(0);
        let retry_after_ms = paused_ms.max(cooldown_ms);
        SteamGateSnapshot {
            min_gap_ms: self.min_gap_ms,
            paused_ms,
            cooldown_ms,
            retry_after_ms,
            throttled: retry_after_ms > 0,
            requests: g.requests,
            waits: g.waits,
            cooldowns: g.cooldowns,
            last_429_at: g.last_429_at,
        }
    }
}

pub(crate) fn is_valid_steam_id_17(s: &str) -> bool {
    s.len() == 17 && s.starts_with("7656119") && s.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn is_non_empty_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// Builds the strictly validated `/market/priceoverview/?appid=<app_id>&currency=<cur>&market_hash_name=<hash>` path.
pub fn build_price_overview_path_for_app(
    app_id: u32,
    currency: i64,
    market_hash_name: &str,
) -> CommunityResult<String> {
    if !is_supported_market_app_id(app_id) {
        return Err(CommunityError::InvalidPath(format!(
            "unsupported appid {app_id} for priceoverview"
        )));
    }
    let cur = crate::listing::currency_id(currency)
        .ok_or_else(|| CommunityError::InvalidPath("invalid currency for priceoverview".into()))?;
    let trimmed = market_hash_name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed.bytes().any(|b| b.is_ascii_control())
    {
        return Err(CommunityError::InvalidPath(
            "invalid market_hash_name for priceoverview".into(),
        ));
    }
    let query: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("appid", &app_id.to_string())
        .append_pair("currency", &cur.to_string())
        .append_pair("market_hash_name", trimmed)
        .finish();
    Ok(format!("/market/priceoverview/?{query}"))
}

/// Builds the strictly validated `/market/priceoverview/?appid=5045040&currency=<cur>&market_hash_name=<hash>` path.
pub fn build_price_overview_path(currency: i64, market_hash_name: &str) -> CommunityResult<String> {
    build_price_overview_path_for_app(A3_STEAM_APP_ID, currency, market_hash_name)
}

/// Strict read-only path allowlist for supported SteamHub market apps (A3 `5045040`, BoS `5367810`).
/// Rejects all write endpoints (`sellitem`, `removelisting`, `ajaxop`, `mobileconf`),
/// cross-account inventory paths, unsupported AppIDs, and path traversal attempts.
pub fn validate_readonly_community_path(path: &str, expected_steam_id: &str) -> CommunityResult<()> {
    if !is_valid_steam_id_17(expected_steam_id) {
        return Err(CommunityError::InvalidPath("invalid steamId".into()));
    }
    if path.is_empty()
        || path.len() > 1024
        || path
            .bytes()
            .any(|b| b.is_ascii_control() || b == b'#' || b == b'\\')
        || path.contains("..")
    {
        return Err(CommunityError::InvalidPath(path.to_string()));
    }
    if path == format!("/profiles/{expected_steam_id}/inventory/") {
        return Ok(());
    }
    for &app_id in crate::SUPPORTED_MARKET_APP_IDS {
        let inv_prefix =
            format!("/inventory/{expected_steam_id}/{app_id}/2?l=english&count=2000");
        if path == inv_prefix {
            return Ok(());
        }
        if let Some(cursor) = path.strip_prefix(&format!("{inv_prefix}&start_assetid=")) {
            if is_non_empty_digits(cursor) {
                return Ok(());
            }
        }
    }
    if path == "/market/"
        || path == "/market/activelistings"
        || path == "/market/history"
        || path == "/market/buyorders"
    {
        return Ok(());
    }
    if let Some(page_str) = path
        .strip_prefix("/market/activelistings?p=")
        .or_else(|| path.strip_prefix("/market/buyorders?p="))
    {
        if is_non_empty_digits(page_str)
            && page_str.parse::<usize>().is_ok_and(|p| (1..=50).contains(&p))
        {
            return Ok(());
        }
        return Err(CommunityError::InvalidPath(path.to_string()));
    }
    if let Some(rest) = path
        .strip_prefix("/market/mylistings/?start=")
        .or_else(|| path.strip_prefix("/market/myhistory/?start="))
    {
        if let Some(start) = rest.strip_suffix("&count=100&norender=1") {
            if is_non_empty_digits(start) {
                return Ok(());
            }
        }
    }
    if let Some(query) = path.strip_prefix("/market/priceoverview/?") {
        let mut appid_ok = false;
        let mut currency_ok = false;
        let mut hash_ok = false;
        let mut count = 0usize;
        for (k, v) in form_urlencoded::parse(query.as_bytes()) {
            count += 1;
            match k.as_ref() {
                "appid" => {
                    if v.parse::<u32>()
                        .ok()
                        .is_some_and(is_supported_market_app_id)
                    {
                        appid_ok = true;
                    }
                }
                "currency" => {
                    if v.parse::<i64>()
                        .ok()
                        .and_then(crate::listing::currency_id)
                        .is_some()
                    {
                        currency_ok = true;
                    }
                }
                "market_hash_name" => {
                    let t = v.trim();
                    if !t.is_empty() && t.len() <= 256 && !t.bytes().any(|b| b.is_ascii_control()) {
                        hash_ok = true;
                    }
                }
                _ => return Err(CommunityError::InvalidPath(path.to_string())),
            }
        }
        if count == 3 && appid_ok && currency_ok && hash_ok {
            return Ok(());
        }
    }
    Err(CommunityError::InvalidPath(path.to_string()))
}

/// Extracts a top-level JS variable assignment `<name> = { ... }` from Steam Community HTML
/// while respecting JSON strings and escape sequences.
pub fn extract_assigned_json(html: &str, name: &str) -> Option<Value> {
    let bytes = html.as_bytes();
    let needle = name.as_bytes();
    let mut search_from = 0usize;
    while let Some(rel) = html[search_from..].find(name) {
        let start_idx = search_from + rel;
        let left_ok = start_idx == 0
            || !(bytes[start_idx - 1].is_ascii_alphanumeric() || bytes[start_idx - 1] == b'_');
        let after_name = start_idx + needle.len();
        let right_ok = after_name >= bytes.len()
            || !(bytes[after_name].is_ascii_alphanumeric() || bytes[after_name] == b'_');
        if left_ok && right_ok {
            let mut i = after_name;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'=' {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                if i < bytes.len() && bytes[i] == b'{' {
                    let obj_start = i;
                    let mut depth = 0usize;
                    let mut in_str = false;
                    let mut escaped = false;
                    while i < bytes.len() {
                        let b = bytes[i];
                        if in_str {
                            if escaped {
                                escaped = false;
                            } else if b == b'\\' {
                                escaped = true;
                            } else if b == b'"' {
                                in_str = false;
                            }
                        } else if b == b'"' {
                            in_str = true;
                        } else if b == b'{' {
                            depth += 1;
                        } else if b == b'}' {
                            depth = depth.saturating_sub(1);
                            if depth == 0 {
                                return serde_json::from_str(&html[obj_start..=i]).ok();
                            }
                        }
                        i += 1;
                    }
                    return None;
                }
            }
        }
        search_from = start_idx + 1;
    }
    None
}

/// Extracts `g_steamID = "7656119..."` (single or double quotes) from Steam Community HTML.
pub fn extract_g_steam_id(html: &str) -> Option<String> {
    let bytes = html.as_bytes();
    let needle = "g_steamID";
    let mut search_from = 0usize;
    while let Some(rel) = html[search_from..].find(needle) {
        let start_idx = search_from + rel;
        let left_ok = start_idx == 0
            || !(bytes[start_idx - 1].is_ascii_alphanumeric() || bytes[start_idx - 1] == b'_');
        let mut i = start_idx + needle.len();
        let right_ok =
            i >= bytes.len() || !(bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_');
        if left_ok && right_ok {
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'=' {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                if i < bytes.len() && (bytes[i] == b'"' || bytes[i] == b'\'') {
                    let quote = bytes[i];
                    i += 1;
                    let val_start = i;
                    while i < bytes.len() && bytes[i] != quote {
                        i += 1;
                    }
                    if i < bytes.len() {
                        let candidate = &html[val_start..i];
                        if is_valid_steam_id_17(candidate) {
                            return Some(candidate.to_string());
                        }
                    }
                }
            }
        }
        search_from = start_idx + 1;
    }
    None
}

pub(crate) fn val_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn val_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

/// Sanitizes a `ProxyError` into a URL-free category string so signed query parameters
/// (`k`, `t`, `cid`, `ck`) or cookies are never leaked into logs or error diagnostics.
pub(crate) fn sanitize_proxy_error(err: &a3_proxy::ProxyError) -> String {
    match err {
        a3_proxy::ProxyError::InvalidConfig(_) => "invalid_proxy_config".into(),
        a3_proxy::ProxyError::Conflict(_) => "proxy_store_conflict".into(),
        a3_proxy::ProxyError::ClientBuild(_) => "http_client_build_error".into(),
        a3_proxy::ProxyError::Request(inner) => {
            if inner.is_timeout() {
                "http_request_timeout".into()
            } else if inner.is_connect() {
                "http_connect_error".into()
            } else if inner.is_body() || inner.is_decode() {
                "http_body_read_error".into()
            } else {
                "http_transport_error".into()
            }
        }
        a3_proxy::ProxyError::UnknownProfile(_) => "unknown_proxy_profile".into(),
        a3_proxy::ProxyError::DirectRequired => "direct_route_required".into(),
        a3_proxy::ProxyError::InvalidEndpoint => "invalid_endpoint".into(),
        a3_proxy::ProxyError::InvalidRequest => "invalid_request".into(),
        a3_proxy::ProxyError::Timeout => "transport_timeout".into(),
        a3_proxy::ProxyError::PreDispatchIo(_) => "pre_dispatch_io_error".into(),
        a3_proxy::ProxyError::RawIo(_) => "raw_transport_io_error".into(),
        a3_proxy::ProxyError::RawResponseIo { status, .. } => {
            format!("raw_response_io_error(status={status})")
        }
    }
}

fn is_thousands_grouping_char(ch: char) -> bool {
    matches!(ch, ' ' | '\u{00a0}' | '\u{202f}' | '\u{2009}' | '\'')
}

/// Parses a Steam Market display price string (e.g. `"¥ 1.25"`, `"$1,234.50"`, `"1 234,50€"`,
/// `"CHF 1'250.00"`, `"4 500,00 pуб."`, `"¥ 500"`, `"0.03"`) into minor currency units (hundredths).
///
/// Fail-closed invariants:
/// - Supports space, NBSP (`\u{00a0}`), thin space, and apostrophe (`'`) thousands separators.
/// - Validates that thousands groups separated by spaces/apostrophes have exact 3-digit groups.
/// - If any digit character remains anywhere after the extracted numeric token, returns `None`.
pub fn parse_steam_display_price_minor(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains('-') {
        return None;
    }

    let chars: Vec<char> = trimmed.chars().collect();
    let first_digit = chars.iter().position(|c| c.is_ascii_digit())?;

    // Consume the numeric token: digits, '.', ',', and space/NBSP/apostrophe when followed by a digit.
    let mut end = first_digit;
    while end < chars.len() {
        let ch = chars[end];
        if ch.is_ascii_digit() || ch == '.' || ch == ',' {
            end += 1;
        } else if is_thousands_grouping_char(ch)
            && end + 1 < chars.len()
            && chars[end + 1].is_ascii_digit()
        {
            end += 1;
        } else {
            break;
        }
    }

    // Fail closed if ANY digit appears after the numeric token (prevents truncating multi-number strings).
    if chars[end..].iter().any(|c| c.is_ascii_digit() || c.is_numeric()) {
        return None;
    }

    let raw_token: String = chars[first_digit..end].iter().collect();
    let token = raw_token.trim_end_matches(|c: char| {
        c == '.' || c == ',' || is_thousands_grouping_char(c)
    });
    if token.is_empty() {
        return None;
    }

    // Separate integer part from decimal part using '.' / ',' rules, then validate space/apostrophe grouping.
    let last_dot = token.rfind('.');
    let last_comma = token.rfind(',');
    let (int_part, frac_digits) = match (last_dot, last_comma) {
        (Some(d), Some(c)) => {
            let dec_pos = d.max(c);
            let frac = &token[dec_pos + 1..];
            if frac.is_empty() || frac.len() > 2 || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (&token[..dec_pos], frac.to_string())
        }
        (Some(d), None) => {
            let frac = &token[d + 1..];
            if !frac.is_empty() && frac.len() <= 2 && frac.bytes().all(|b| b.is_ascii_digit()) {
                (&token[..d], frac.to_string())
            } else if frac.len() == 3 && frac.bytes().all(|b| b.is_ascii_digit()) {
                // Thousands separator e.g. "1.000"
                (token, String::new())
            } else {
                return None;
            }
        }
        (None, Some(c)) => {
            let frac = &token[c + 1..];
            if !frac.is_empty() && frac.len() <= 2 && frac.bytes().all(|b| b.is_ascii_digit()) {
                // European decimal comma e.g. "1 234,50€"
                (&token[..c], frac.to_string())
            } else if frac.len() == 3 && frac.bytes().all(|b| b.is_ascii_digit()) {
                // Thousands separator e.g. "1,234"
                (token, String::new())
            } else {
                return None;
            }
        }
        (None, None) => (token, String::new()),
    };

    // Validate thousands group separators inside `int_part` (if any space/NBSP/apostrophe/dot/comma exists,
    // every group after the first must be exactly 3 ASCII digits).
    let has_sep = int_part
        .chars()
        .any(|c| c == ',' || c == '.' || is_thousands_grouping_char(c));
    if has_sep {
        let mut groups = int_part.split(|c: char| c == ',' || c == '.' || is_thousands_grouping_char(c));
        let first_grp = groups.next()?;
        if first_grp.is_empty()
            || first_grp.len() > 3
            || !first_grp.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        for grp in groups {
            if grp.len() != 3 || !grp.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
        }
    }

    let whole_digits: String = int_part.chars().filter(|ch| ch.is_ascii_digit()).collect();
    if whole_digits.is_empty() || whole_digits.len() > 10 {
        return None;
    }
    let whole = whole_digits.parse::<i64>().ok()?;
    let frac = match frac_digits.len() {
        0 => 0,
        1 => frac_digits.parse::<i64>().ok()? * 10,
        2 => frac_digits.parse::<i64>().ok()?,
        _ => return None,
    };
    let minor = whole.checked_mul(100)?.checked_add(frac)?;
    (minor >= 1).then_some(minor)
}

fn parse_steam_volume(raw: &str) -> Option<i64> {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse::<i64>().ok().filter(|&v| v >= 0)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SteamWalletProfile {
    pub steam_id: String,
    pub currency: Option<i64>,
    pub balance_minor: Option<i64>,
    pub balance_fen: Option<i64>,
    #[serde(default)]
    pub delayed_balance_minor: Option<i64>,
    pub steam_fee_percent: Option<f64>,
    pub publisher_fee_percent: Option<f64>,
    pub app_publisher_rate_verified: bool,
    pub market_minimum: Option<i64>,
    pub currency_increment: Option<i64>,
    pub trade_max_balance: Option<i64>,
    pub market_blocked: bool,
    pub market_reason: String,
    pub checked_at: i64,
}

/// Parses and validates `g_steamID`, `g_rgWalletInfo`, and `g_rgAppContextData["<app_id>"]`
/// from `/profiles/<steamId>/inventory/` HTML.
pub fn parse_wallet_and_app_context_for_app(
    html: &str,
    expected_steam_id: &str,
    app_id: u32,
    checked_at: i64,
) -> CommunityResult<SteamWalletProfile> {
    let observed_id = extract_g_steam_id(html).ok_or_else(|| {
        CommunityError::SessionInvalid(
            "Steam 库存页未包含登录态 g_steamID，请确认社区 Cookie 有效".into(),
        )
    })?;
    if observed_id != expected_steam_id {
        return Err(CommunityError::SessionInvalid(
            "Steam 库存页登录账号与目标账号不一致".into(),
        ));
    }

    let wallet = extract_assigned_json(html, "g_rgWalletInfo").unwrap_or_else(|| json!({}));
    let apps = extract_assigned_json(html, "g_rgAppContextData").unwrap_or_else(|| json!({}));

    let currency = wallet
        .get("wallet_currency")
        .and_then(val_i64)
        .filter(|&c| c > 0);
    let balance_minor = wallet
        .get("wallet_balance_cents")
        .or_else(|| wallet.get("wallet_balance"))
        .and_then(val_i64)
        .filter(|&b| b >= 0);
    let balance_fen = if currency == Some(23) {
        balance_minor
    } else {
        None
    };
    let delayed_balance_minor = wallet
        .get("wallet_delayed_balance_cents")
        .and_then(val_i64)
        .filter(|&b| b >= 0)
        .or_else(|| {
            wallet
                .get("wallet_delayed_balance")
                .and_then(val_i64)
                .filter(|&b| b >= 0)
        });
    let steam_fee_percent = wallet
        .get("wallet_fee_percent")
        .and_then(val_f64)
        .filter(|&r| (0.0..=1.0).contains(&r));
    let app_ctx = apps.get(&app_id.to_string());
    let app_pub_rate = app_ctx
        .and_then(|app| app.get("market_pubfee_rate").or_else(|| app.get("market_fee")))
        .and_then(val_f64)
        .filter(|&r| (0.0..=1.0).contains(&r));
    let default_pub_rate = wallet
        .get("wallet_publisher_fee_percent_default")
        .and_then(val_f64)
        .filter(|&r| (0.0..=1.0).contains(&r));
    let publisher_fee_percent = app_pub_rate.or(default_pub_rate);
    // Live Steam inventory HTML (`g_rgAppContextData["5045040"]`) omits `market_pubfee_rate`
    // for standard 10% publisher-fee games and relies on `wallet_publisher_fee_percent_default`
    // per Valve's `economy_v2.js`. Still fail closed if AppID 5045040 is absent from `g_rgAppContextData`
    // or no valid publisher fee rate exists.
    let app_publisher_rate_verified =
        app_pub_rate.is_some() || (app_ctx.is_some() && default_pub_rate.is_some());
    let market_minimum = wallet
        .get("wallet_market_minimum")
        .and_then(val_i64)
        .filter(|&n| n >= 1);
    let currency_increment = wallet
        .get("wallet_currency_increment")
        .and_then(val_i64)
        .filter(|&n| n >= 1);
    let trade_max_balance = wallet
        .get("wallet_trade_max_balance")
        .and_then(val_i64)
        .filter(|&n| n > 0);

    let market_reason = if currency.is_none() {
        "账号已连接；钱包币种尚未初始化或无法核实，暂不能出售".to_string()
    } else if trade_max_balance.is_none() {
        "账号已连接；市场最高售价尚未核实，暂不能出售".to_string()
    } else if steam_fee_percent.is_none()
        || publisher_fee_percent.is_none()
        || market_minimum.is_none()
        || currency_increment.is_none()
    {
        "账号已连接；Steam 市场手续费参数尚未核实，暂不能出售".to_string()
    } else {
        String::new()
    };

    Ok(SteamWalletProfile {
        steam_id: expected_steam_id.to_string(),
        currency,
        balance_minor,
        balance_fen,
        delayed_balance_minor,
        steam_fee_percent,
        publisher_fee_percent,
        app_publisher_rate_verified,
        market_minimum,
        currency_increment,
        trade_max_balance,
        market_blocked: !market_reason.is_empty(),
        market_reason,
        checked_at,
    })
}

/// Parses and validates `g_steamID`, `g_rgWalletInfo`, and `g_rgAppContextData["5045040"]`
/// from `/profiles/<steamId>/inventory/` HTML.
pub fn parse_wallet_and_app_context(
    html: &str,
    expected_steam_id: &str,
    checked_at: i64,
) -> CommunityResult<SteamWalletProfile> {
    parse_wallet_and_app_context_for_app(html, expected_steam_id, A3_STEAM_APP_ID, checked_at)
}

fn is_supported_market_appid_i64(id: i64) -> bool {
    u32::try_from(id).ok().is_some_and(is_supported_market_app_id)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamCommunityAsset {
    pub assetid: String,
    pub classid: String,
    pub instanceid: String,
    pub amount: String,
    pub name: String,
    pub hash: String,
    pub tradable: bool,
    pub marketable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamInventoryReadResult {
    pub steam_id: String,
    pub assets: Vec<SteamCommunityAsset>,
    pub total: usize,
    pub complete: bool,
    pub checked_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamMarketListingRecord {
    pub listing_id: String,
    pub state: String,
    pub steamid: Option<String>,
    pub appid: i64,
    pub contextid: String,
    pub assetid: String,
    pub classid: String,
    pub instanceid: String,
    pub hash: String,
    pub name: String,
    pub created_at: i64,
    pub amount: i64,
    pub seller_fen: i64,
    pub fee_fen: i64,
    pub currency: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamListingsReadResult {
    pub steam_id: String,
    pub listings: Vec<SteamMarketListingRecord>,
    pub total: usize,
    pub pages: usize,
    pub complete: bool,
    pub checked_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PriceOverviewQuote {
    pub market_hash_name: String,
    pub currency: i64,
    pub lowest_price_minor: Option<i64>,
    pub median_price_minor: Option<i64>,
    pub volume: Option<i64>,
    pub fetched_at_ms: i64,
}

/// Explicit origin/credential boundary for Steam Community HTTP dispatch.
/// - `Live`: real Steam cookies may ONLY be sent to `https://steamcommunity.com`.
/// - `Fixture`: synthetic loopback test cookies may ONLY be sent to a literal loopback HTTP origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommunitySessionKind {
    Live,
    Fixture,
}

/// Partially decoded seller-side sale event that could not be promoted to a complete
/// `SteamMarketSoldRecord` (e.g. missing/non-positive timestamp, empty `market_hash_name`,
/// or incomplete listing/asset/price/currency fields). Carried into sale recovery so
/// incomplete rows can neither settle `verified_sold` nor falsely prove `AbsentCovered`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IncompleteMarketSaleEvent {
    #[serde(default)]
    pub steam_id: String,
    #[serde(default)]
    pub appid: Option<i64>,
    pub listing_id: Option<String>,
    pub asset_id: Option<String>,
    pub market_hash_name: Option<String>,
    pub amount: Option<i64>,
    pub currency: Option<i64>,
    pub seller_fen: Option<u64>,
    pub fee_fen: Option<u64>,
    pub buyer_fen: Option<u64>,
    pub sold_at_ms: Option<i64>,
}

/// Real pagination boundary and observed event coverage returned by Steam market history readers.
/// Prevents callers from fabricating 30-day completeness from filtered A3 sale counts.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamMarketSalesPage {
    pub sales: Vec<SteamMarketSoldRecord>,
    #[serde(default)]
    pub incomplete_seller_sales: Vec<IncompleteMarketSaleEvent>,
    pub raw_events_seen: usize,
    pub total_count: Option<u64>,
    pub reached_history_end: bool,
    pub truncated: bool,
    pub oldest_observed_event_ms: Option<i64>,
    pub newest_observed_event_ms: Option<i64>,
    pub source: String,
}

impl PriceOverviewQuote {
    pub fn to_cached_price(&self) -> CachedMarketPrice {
        CachedMarketPrice {
            market_hash_name: self.market_hash_name.clone(),
            currency: self.currency,
            lowest_price_minor: self.lowest_price_minor,
            median_price_minor: self.median_price_minor,
            volume: self.volume,
            fetched_at_ms: self.fetched_at_ms,
            sell_listings: 0,
            hash_name: Some(self.market_hash_name.clone()),
            collided: false,
        }
    }
}

pub(crate) struct CommunityHttpReply {
    pub(crate) status: u16,
    pub(crate) body: String,
}

struct RequestCookieJar {
    origin_host: String,
    cookies: Vec<(String, String)>,
}

impl RequestCookieJar {
    fn new(origin_host: &str, initial_cookie_header: &str) -> Self {
        let mut jar = Self {
            origin_host: origin_host.to_ascii_lowercase(),
            cookies: Vec::new(),
        };
        for part in initial_cookie_header.split(';') {
            let trimmed = part.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                let name = k.trim();
                let val = v.trim();
                if !name.is_empty() && !name.bytes().any(|b| b.is_ascii_control()) {
                    jar.upsert(name, val);
                }
            }
        }
        jar
    }

    fn upsert(&mut self, name: &str, value: &str) {
        if let Some(existing) = self.cookies.iter_mut().find(|(k, _)| k == name) {
            existing.1 = value.to_string();
        } else if self.cookies.len() < 64 {
            self.cookies.push((name.to_string(), value.to_string()));
        }
    }

    fn remove(&mut self, name: &str) {
        self.cookies.retain(|(k, _)| k != name);
    }

    fn absorb_set_cookies(&mut self, headers: &HeaderMap, current_url: &Url) {
        let is_https = current_url.scheme() == "https";
        for raw in headers.get_all(reqwest::header::SET_COOKIE) {
            let Ok(line) = raw.to_str() else { continue };
            if line.len() > 16_384 || line.bytes().any(|b| b.is_ascii_control()) {
                continue;
            }
            let mut parts = line.split(';');
            let Some(pair) = parts.next() else { continue };
            let Some((raw_name, raw_val)) = pair.split_once('=') else {
                continue;
            };
            let name = raw_name.trim();
            let val = raw_val.trim();
            if name.is_empty() || !name.bytes().all(|b| b.is_ascii_graphic() && b != b';') {
                continue;
            }
            let mut domain_ok = true;
            let mut secure = false;
            let mut expired = false;
            for attr in parts {
                let attr = attr.trim();
                if attr.eq_ignore_ascii_case("secure") {
                    secure = true;
                } else if let Some((ak, av)) = attr.split_once('=') {
                    let ak = ak.trim().to_ascii_lowercase();
                    let av = av.trim();
                    if ak == "domain" {
                        let d = av.trim_start_matches('.').to_ascii_lowercase();
                        domain_ok = d == self.origin_host
                            || (d.contains('.') && self.origin_host.ends_with(&format!(".{d}")));
                    } else if ak == "max-age" {
                        if let Ok(n) = av.parse::<i64>() {
                            if n <= 0 {
                                expired = true;
                            }
                        }
                    } else if ak == "expires" {
                        if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(av) {
                            if dt.timestamp_millis() <= chrono::Utc::now().timestamp_millis() {
                                expired = true;
                            }
                        }
                    }
                }
            }
            if !domain_ok || (secure && !is_https) {
                continue;
            }
            if expired || val.eq_ignore_ascii_case("deleted") {
                self.remove(name);
            } else {
                self.upsert(name, val);
            }
        }
    }

    fn header_value(&self) -> String {
        self.cookies
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("; ")
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn community_get_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    path: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
    is_inventory: bool,
) -> CommunityResult<CommunityHttpReply> {
    validate_readonly_community_path(path, steam_id)?;
    community_request_with_session(
        session_kind,
        steam_id,
        Method::GET,
        path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        is_inventory,
        &[],
        None,
    )
    .await
}

fn cached_community_http_client(
    proxy: &ProxySpec,
    allow_loopback: bool,
) -> a3_proxy::Result<AccountHttpClient> {
    use std::hash::{Hash, Hasher};
    use std::sync::OnceLock;
    use std::time::Instant;

    struct Entry {
        proxy: ProxySpec,
        allow_loopback: bool,
        created_at: Instant,
        client: AccountHttpClient,
    }

    static CACHE: OnceLock<StdMutex<HashMap<u64, Entry>>> = OnceLock::new();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    allow_loopback.hash(&mut hasher);
    match proxy {
        ProxySpec::Direct => 0u8.hash(&mut hasher),
        ProxySpec::ProxyUrl { url } => {
            1u8.hash(&mut hasher);
            url.hash(&mut hasher);
        }
    }
    let key = hasher.finish();
    let cache = CACHE.get_or_init(|| StdMutex::new(HashMap::new()));
    let now = Instant::now();
    if let Ok(g) = cache.lock() {
        if let Some(entry) = g.get(&key) {
            if entry.proxy == *proxy
                && entry.allow_loopback == allow_loopback
                && now.saturating_duration_since(entry.created_at) < COMMUNITY_CLIENT_CACHE_TTL
            {
                return Ok(entry.client.clone());
            }
        }
    }
    let client = AccountHttpClient::new_formal(proxy.clone(), Duration::from_secs(20), allow_loopback)?;
    if let Ok(mut g) = cache.lock() {
        if g.len() >= COMMUNITY_CLIENT_CACHE_MAX && !g.contains_key(&key) {
            g.retain(|_, v| now.saturating_duration_since(v.created_at) < COMMUNITY_CLIENT_CACHE_TTL);
            if g.len() >= COMMUNITY_CLIENT_CACHE_MAX {
                if let Some(oldest) = g
                    .iter()
                    .min_by_key(|(_, v)| v.created_at)
                    .map(|(k, _)| *k)
                {
                    g.remove(&oldest);
                }
            }
        }
        g.insert(
            key,
            Entry {
                proxy: proxy.clone(),
                allow_loopback,
                created_at: now,
                client: client.clone(),
            },
        );
    }
    Ok(client)
}

/// Returns true if `cookies_header` carries a real JWT-formatted `steamLoginSecure` token
/// (`<steamid64>||eyJ...` or URL-encoded `%7C%7CeyJ...`) that must never be sent to loopback.
pub fn contains_live_steam_jwt_cookie(cookies_header: &str) -> bool {
    for part in cookies_header.split(';') {
        let trimmed = part.trim();
        let Some((name, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        if !name.trim().eq_ignore_ascii_case("steamLoginSecure") {
            continue;
        }
        let val = raw_val.trim();
        let token_part = val
            .split_once("%7C%7C")
            .or_else(|| val.split_once("%7c%7c"))
            .or_else(|| val.split_once("||"))
            .map(|(_, tok)| tok)
            .unwrap_or(val);
        if token_part.starts_with("eyJ") && token_part.matches('.').count() >= 2 {
            return true;
        }
    }
    false
}

/// Validates that `session_kind` and `base_origin_override` obey strict Steam origin isolation:
/// - `Live` sessions may ONLY target approved `https://steamcommunity.com` (never loopback/other hosts).
/// - `Fixture` sessions MUST target a literal loopback HTTP origin (`http://127.0.0.1:<port>` or `http://[::1]:<port>`).
pub fn validate_session_origin_guard(
    session_kind: CommunitySessionKind,
    base_origin_override: Option<&str>,
    cookies_header: &str,
) -> CommunityResult<(String, bool)> {
    match session_kind {
        CommunitySessionKind::Live => match base_origin_override {
            None => Ok((STEAM_COMMUNITY_ORIGIN.to_string(), false)),
            Some(ov) => {
                let parsed = Url::parse(ov).map_err(|_| {
                    CommunityError::SessionInvalid(
                        "live Steam session origin override rejected: invalid URL".into(),
                    )
                })?;
                let is_approved_steam = parsed.scheme() == "https"
                    && parsed.host_str() == Some("steamcommunity.com")
                    && parsed.port().is_none()
                    && parsed.username().is_empty()
                    && parsed.password().is_none()
                    && matches!(parsed.path(), "" | "/")
                    && parsed.query().is_none()
                    && parsed.fragment().is_none();
                if !is_approved_steam {
                    return Err(CommunityError::SessionInvalid(
                        "live Steam session cookies may ONLY be dispatched to https://steamcommunity.com".into(),
                    ));
                }
                Ok((STEAM_COMMUNITY_ORIGIN.to_string(), false))
            }
        },
        CommunitySessionKind::Fixture => {
            if contains_live_steam_jwt_cookie(cookies_header) {
                return Err(CommunityError::SessionInvalid(
                    "live JWT steamLoginSecure cookie refused on loopback fixture origin".into(),
                ));
            }
            let Some(ov) = base_origin_override else {
                return Err(CommunityError::InvalidPath(
                    "fixture session requires a loopback HTTP community origin".into(),
                ));
            };
            let parsed = Url::parse(ov)
                .map_err(|e| CommunityError::Transport(format!("invalid test origin: {e}")))?;
            let is_loopback = parsed.scheme() == "http"
                && matches!(parsed.host_str(), Some("127.0.0.1" | "[::1]"))
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && matches!(parsed.path(), "" | "/")
                && parsed.query().is_none()
                && parsed.fragment().is_none();
            if !is_loopback {
                return Err(CommunityError::InvalidPath(
                    "custom community origin only permitted for loopback tests".into(),
                ));
            }
            Ok((ov.trim_end_matches('/').to_string(), true))
        }
    }
}

fn verify_url_matches_session_origin(
    session_kind: CommunitySessionKind,
    url: &Url,
    expected_origin: &Url,
) -> CommunityResult<()> {
    let matches_expected = url.scheme() == expected_origin.scheme()
        && url.host_str() == expected_origin.host_str()
        && url.port_or_known_default() == expected_origin.port_or_known_default()
        && url.username().is_empty()
        && url.password().is_none();
    if !matches_expected {
        return Err(CommunityError::SessionInvalid(
            "refused to attach Steam cookies to non-matching target origin".into(),
        ));
    }
    if session_kind == CommunitySessionKind::Live
        && (url.scheme() != "https"
            || url.host_str() != Some("steamcommunity.com")
            || url.port_or_known_default() != Some(443))
    {
        return Err(CommunityError::SessionInvalid(
            "live Steam session cookies restricted strictly to https://steamcommunity.com".into(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn community_request(
    steam_id: &str,
    method: Method,
    path: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
    is_inventory: bool,
    extra_headers: &[(&str, &str)],
    form_body: Option<&str>,
) -> CommunityResult<CommunityHttpReply> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    community_request_with_session(
        session_kind,
        steam_id,
        method,
        path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        is_inventory,
        extra_headers,
        form_body,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn community_request_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    method: Method,
    path: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
    is_inventory: bool,
    extra_headers: &[(&str, &str)],
    form_body: Option<&str>,
) -> CommunityResult<CommunityHttpReply> {
    let (base_origin, allow_loopback) =
        validate_session_origin_guard(session_kind, base_origin_override, cookies_header)?;

    let exit_bucket_opt = match proxy {
        ProxySpec::ProxyUrl { .. } => Some(proxy.redacted_label()),
        ProxySpec::Direct => None,
    };
    gate.acquire_for_exit(steam_id, exit_bucket_opt.as_deref(), is_inventory)
        .await?;

    let client = cached_community_http_client(proxy, allow_loopback)
        .map_err(|e| CommunityError::Transport(sanitize_proxy_error(&e)))?;

    let mut current_url = format!("{base_origin}{path}");
    let expected_origin =
        Url::parse(&base_origin).map_err(|_| CommunityError::Transport("invalid_origin".into()))?;
    let mut jar = RequestCookieJar::new(
        expected_origin.host_str().unwrap_or("steamcommunity.com"),
        cookies_header,
    );
    let mut redirect_trace: Vec<String> = Vec::new();
    let is_post = method == Method::POST || form_body.is_some();
    let forbid_redirects = is_post
        || path.starts_with("/market/sellitem")
        || path.starts_with("/mobileconf/ajaxop");

    for _hop in 0..=MAX_REDIRECT_HOPS {
        let hop_url = Url::parse(&current_url)
            .map_err(|_| CommunityError::Transport("invalid_current_url".into()))?;
        verify_url_matches_session_origin(session_kind, &hop_url, &expected_origin)?;

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static(COMMUNITY_USER_AGENT));
        headers.insert(
            REFERER,
            HeaderValue::from_static("https://steamcommunity.com/my/inventory/"),
        );
        headers.insert(ORIGIN, HeaderValue::from_static(STEAM_COMMUNITY_ORIGIN));
        if is_post {
            headers.insert(
                reqwest::header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
        }
        for &(hname, hval) in extra_headers {
            if let (Ok(k), Ok(v)) = (
                reqwest::header::HeaderName::from_bytes(hname.as_bytes()),
                HeaderValue::from_str(hval),
            ) {
                headers.insert(k, v);
            }
        }
        let rendered_cookies = jar.header_value();
        if !rendered_cookies.is_empty() {
            let cookie_val = HeaderValue::from_str(&rendered_cookies).map_err(|_| {
                CommunityError::SessionInvalid("invalid Steam cookie header".into())
            })?;
            headers.insert(COOKIE, cookie_val);
        }

        if gate.is_cancelled() {
            return Err(CommunityError::Cancelled(
                "CANCELLED_BY_SHUTDOWN: halted immediately before Steam HTTP dispatch".into(),
            ));
        }

        let body_bytes = form_body.map(str::as_bytes).unwrap_or(&[]);
        let allow_read_retry = !is_post && !forbid_redirects;
        let max_read_retries: usize = if allow_read_retry { 2 } else { 0 };
        let retry_delays_ms: [u64; 2] = if allow_loopback { [25, 60] } else { [1_000, 2_500] };
        let mut read_attempt: usize = 0;
        let (status, resp_headers, buf) = loop {
            if gate.is_cancelled() {
                return Err(CommunityError::Cancelled(
                    "CANCELLED_BY_SHUTDOWN: halted immediately before Steam HTTP dispatch".into(),
                ));
            }
            if read_attempt > 0 {
                gate.acquire_for_exit(steam_id, exit_bucket_opt.as_deref(), is_inventory)
                    .await?;
            }
            let mut resp = match client
                .request(method.clone(), &current_url, headers.clone(), body_bytes)
                .await
            {
                Ok(r) => {
                    let st = r.status().as_u16();
                    if allow_read_retry
                        && matches!(st, 502 | 503 | 504)
                        && read_attempt < max_read_retries
                    {
                        let delay = retry_delays_ms[read_attempt];
                        read_attempt += 1;
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        continue;
                    }
                    r
                }
                Err(_e) if allow_read_retry && read_attempt < max_read_retries => {
                    let delay = retry_delays_ms[read_attempt];
                    read_attempt += 1;
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
                Err(e) => return Err(CommunityError::Transport(sanitize_proxy_error(&e))),
            };

            let st = resp.status().as_u16();
            let hdrs = resp.headers().clone();
            if (300..400).contains(&st) || st == 429 {
                break (st, hdrs, Vec::new());
            }

            let mut body_buf: Vec<u8> = Vec::new();
            let mut body_read_err = false;
            while let Some(chunk_res) = resp.chunk().await.transpose() {
                match chunk_res {
                    Ok(chunk) => {
                        if body_buf.len().saturating_add(chunk.len()) > MAX_COMMUNITY_BODY_BYTES {
                            return Err(CommunityError::Integrity(
                                "Steam Community response exceeded 12 MiB limit".into(),
                            ));
                        }
                        body_buf.extend_from_slice(&chunk);
                    }
                    Err(_) => {
                        body_read_err = true;
                        break;
                    }
                }
            }
            if body_read_err {
                if allow_read_retry && read_attempt < max_read_retries {
                    let delay = retry_delays_ms[read_attempt];
                    read_attempt += 1;
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
                return Err(CommunityError::Transport("response_body_read_error".into()));
            }
            break (st, hdrs, body_buf);
        };

        let current_parsed = Url::parse(&current_url)
            .map_err(|_| CommunityError::Transport("invalid_current_url".into()))?;
        if (300..400).contains(&status) {
            if forbid_redirects {
                return Err(CommunityError::HttpStatus {
                    status,
                    detail: "写/确认端点拒绝跟随 3xx 重定向".into(),
                });
            }
            jar.absorb_set_cookies(&resp_headers, &current_parsed);
            let loc = resp_headers
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    CommunityError::Transport("redirect response missing Location header".into())
                })?;
            let next = current_parsed
                .join(loc)
                .map_err(|_| CommunityError::Transport("invalid redirect URL".into()))?;
            if next.scheme() != expected_origin.scheme()
                || next.host_str() != expected_origin.host_str()
                || next.port_or_known_default() != expected_origin.port_or_known_default()
                || !next.username().is_empty()
                || next.password().is_some()
            {
                return Err(CommunityError::Transport(format!(
                    "untrusted cross-origin redirect from Steam Community (status={status}, host={})",
                    next.host_str().unwrap_or("unknown")
                )));
            }
            let safe_path = next.path().to_string();
            redirect_trace.push(format!("{status}->{safe_path}"));
            if safe_path.starts_with("/login") {
                return Err(CommunityError::SessionInvalid(
                    "Steam 社区重定向至登录页，社区 Cookie 未被接受".into(),
                ));
            }
            current_url = next.to_string();
            continue;
        }

        if status == 429 {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let ra_hdr = resp_headers
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok());
            let parsed_ms = parse_retry_after_ms(ra_hdr, now_ms);
            let applied = gate.penalize_for_exit(exit_bucket_opt.as_deref(), parsed_ms);
            let safe_path_only = path.split('?').next().unwrap_or(path);
            eprintln!(
                "[a3-community-429] path={} retry_after={:?} applied_ms={} exit={:?}",
                safe_path_only, ra_hdr, applied, exit_bucket_opt
            );
            return Err(CommunityError::Throttled {
                retry_after_ms: applied,
            });
        }

        let body = String::from_utf8_lossy(&buf).into_owned();
        if status == 401 || status == 403 {
            return Err(CommunityError::SessionInvalid(format!(
                "Steam 社区拒绝访问（HTTP {status}），请重新连接账号"
            )));
        }
        return Ok(CommunityHttpReply { status, body });
    }

    Err(CommunityError::Transport(format!(
        "Steam Community redirect limit exceeded ({})",
        redirect_trace.join(", ")
    )))
}

/// Reads and verifies the account's Steam wallet and Traymon World (`5045040`) publisher fee context.
pub async fn read_wallet_profile(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamWalletProfile> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_wallet_profile_with_session(
        session_kind,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_wallet_profile_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamWalletProfile> {
    read_wallet_profile_for_app_with_session(
        session_kind,
        A3_STEAM_APP_ID,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_wallet_profile_for_app_with_session(
    session_kind: CommunitySessionKind,
    app_id: u32,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamWalletProfile> {
    if !is_supported_market_app_id(app_id) {
        return Err(CommunityError::InvalidPath(format!(
            "unsupported wallet app_id={app_id}"
        )));
    }
    let path = format!("/profiles/{steam_id}/inventory/");
    let reply = community_get_with_session(
        session_kind,
        steam_id,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
    )
    .await?;
    if reply.status != 200 {
        return Err(CommunityError::HttpStatus {
            status: reply.status,
            detail: "读取 Steam 库存页失败".into(),
        });
    }
    parse_wallet_and_app_context_for_app(
        &reply.body,
        steam_id,
        app_id,
        chrono::Utc::now().timestamp_millis(),
    )
}

/// Reads and integrity-checks the account's full Traymon World (`5045040/2`) Steam Community inventory.
pub async fn read_inventory(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamInventoryReadResult> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_inventory_with_session(
        session_kind,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_inventory_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamInventoryReadResult> {
    read_inventory_for_app_with_session(
        session_kind,
        A3_STEAM_APP_ID,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_inventory_for_app_with_session(
    session_kind: CommunitySessionKind,
    app_id: u32,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamInventoryReadResult> {
    if !is_supported_market_app_id(app_id) {
        return Err(CommunityError::InvalidPath(format!(
            "unsupported inventory app_id={app_id}"
        )));
    }
    let mut raw_assets: Vec<Value> = Vec::new();
    let mut descriptions: HashMap<String, Value> = HashMap::new();
    let mut cursor = String::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    let mut reported_total: Option<usize> = None;

    for _page in 0..MAX_INVENTORY_PAGES {
        let path = if cursor.is_empty() {
            format!("/inventory/{steam_id}/{app_id}/2?l=english&count=2000")
        } else {
            format!(
                "/inventory/{steam_id}/{app_id}/2?l=english&count=2000&start_assetid={cursor}"
            )
        };
        let reply = community_get_with_session(
            session_kind,
            steam_id,
            &path,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
            true,
        )
        .await?;
        if reply.status != 200 {
            return Err(CommunityError::HttpStatus {
                status: reply.status,
                detail: "Steam 库存暂不可用，请稍后重试".into(),
            });
        }
        let data: Value = serde_json::from_str(&reply.body)
            .map_err(|_| CommunityError::Integrity("Steam 库存返回格式错误".into()))?;
        let success_ok = data.get("success") == Some(&Value::Bool(true))
            || data.get("success").and_then(val_i64) == Some(1);
        if !success_ok {
            return Err(CommunityError::Integrity(
                "Steam 库存接口返回未成功，请稍后重试".into(),
            ));
        }
        let total_i64 = data
            .get("total_inventory_count")
            .and_then(val_i64)
            .filter(|&n| n >= 0)
            .ok_or_else(|| CommunityError::Integrity("库存分页总数不完整或无法核实".into()))?;
        let total = total_i64 as usize;
        if let Some(prev) = reported_total {
            if prev != total {
                return Err(CommunityError::Integrity("库存分页总数发生变化".into()));
            }
        }
        reported_total = Some(total);

        let page_assets = match data.get("assets") {
            Some(Value::Array(arr)) => arr.as_slice(),
            None if total == 0 => &[],
            _ => return Err(CommunityError::Integrity("库存资产列表不完整".into())),
        };
        if total > 0 && page_assets.is_empty() && raw_assets.is_empty() {
            return Err(CommunityError::Integrity(
                "库存条数与资产列表不一致".into(),
            ));
        }
        if let Some(descs) = data.get("descriptions").and_then(Value::as_array) {
            for d in descs {
                let Some(cid) = d.get("classid").and_then(Value::as_str) else {
                    continue;
                };
                let iid = d
                    .get("instanceid")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("0");
                descriptions.insert(format!("{cid}:{iid}"), d.clone());
            }
        }
        raw_assets.extend(page_assets.iter().cloned());

        let more_items = data.get("more_items").and_then(val_i64).unwrap_or(0) != 0
            || data.get("more_items") == Some(&Value::Bool(true));
        if !more_items {
            if raw_assets.len() != total {
                return Err(CommunityError::Integrity("库存分页未完整返回".into()));
            }
            let mut seen_ids: HashSet<String> = HashSet::new();
            let mut out = Vec::with_capacity(raw_assets.len());
            for a in raw_assets {
                let appid = a.get("appid").and_then(val_i64).unwrap_or(0);
                let contextid = a
                    .get("contextid")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .unwrap_or_default();
                if appid != i64::from(app_id) || contextid != "2" {
                    continue;
                }
                let assetid = a
                    .get("assetid")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| v.as_u64().map(|n| n.to_string()))
                    })
                    .filter(|s| is_non_empty_digits(s))
                    .ok_or_else(|| {
                        CommunityError::Integrity("库存资产 assetid 缺失或无效".into())
                    })?;
                if !seen_ids.insert(assetid.clone()) {
                    return Err(CommunityError::Integrity(
                        "库存资产存在重复 assetid".into(),
                    ));
                }
                let classid = a
                    .get("classid")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| v.as_u64().map(|n| n.to_string()))
                    })
                    .filter(|s| is_non_empty_digits(s))
                    .ok_or_else(|| CommunityError::Integrity("库存资产 classid 无效".into()))?;
                let instanceid = a
                    .get("instanceid")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| v.as_u64().map(|n| n.to_string()))
                    })
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "0".into());
                if !is_non_empty_digits(&instanceid) {
                    return Err(CommunityError::Integrity(
                        "库存资产 instanceid 无效".into(),
                    ));
                }
                let amount = a
                    .get("amount")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .or_else(|| v.as_u64().map(|n| n.to_string()))
                    })
                    .filter(|s| {
                        is_non_empty_digits(s) && s.parse::<u128>().is_ok_and(|n| n >= 1)
                    })
                    .ok_or_else(|| CommunityError::Integrity("库存资产 amount 无效".into()))?;
                let desc = descriptions
                    .get(&format!("{classid}:{instanceid}"))
                    .ok_or_else(|| CommunityError::Integrity("库存物品描述不完整".into()))?;
                let hash = desc
                    .get("market_hash_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let name = desc
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&assetid)
                    .to_string();
                let marketable = desc.get("marketable").and_then(val_i64) == Some(1);
                let tradable = desc.get("tradable").and_then(val_i64) == Some(1);
                out.push(SteamCommunityAsset {
                    assetid,
                    classid,
                    instanceid,
                    amount,
                    name,
                    hash,
                    tradable,
                    marketable,
                });
            }
            return Ok(SteamInventoryReadResult {
                steam_id: steam_id.to_string(),
                total: out.len(),
                assets: out,
                complete: true,
                checked_at: chrono::Utc::now().timestamp_millis(),
            });
        }

        let next_cursor = data
            .get("last_assetid")
            .and_then(|v| {
                v.as_str()
                    .map(str::to_string)
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            })
            .filter(|s| is_non_empty_digits(s))
            .ok_or_else(|| CommunityError::Integrity("库存分页 last_assetid 异常".into()))?;
        if !seen_cursors.insert(next_cursor.clone()) {
            return Err(CommunityError::Integrity("库存分页游标重复".into()));
        }
        cursor = next_cursor;
    }

    Err(CommunityError::Integrity("库存超过本次分页上限".into()))
}

fn parse_listing_page(data: &Value) -> CommunityResult<Vec<SteamMarketListingRecord>> {
    let mut records = Vec::new();
    for (field, state) in [
        ("listings", "listed"),
        ("listings_on_hold", "held"),
        ("listings_to_confirm", "confirmation"),
    ] {
        let Some(entries) = data.get(field) else {
            continue;
        };
        let items: Vec<&Value> = match entries {
            Value::Array(arr) => arr.iter().collect(),
            Value::Object(map) => map.values().collect(),
            _ => continue,
        };
        for entry in items {
            let listing_id = entry
                .get("listingid")
                .and_then(Value::as_str)
                .filter(|s| is_non_empty_digits(s))
                .ok_or_else(|| {
                    CommunityError::Integrity("部分卖单 listingid 无法解析".into())
                })?
                .to_string();
            let asset = entry.get("asset").unwrap_or(&Value::Null);
            let appid = asset
                .get("appid")
                .and_then(val_i64)
                .ok_or_else(|| CommunityError::Integrity("卖单缺少 appid".into()))?;
            let contextid = asset
                .get("contextid")
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                })
                .filter(|s| is_non_empty_digits(s))
                .ok_or_else(|| CommunityError::Integrity("卖单缺少 contextid".into()))?;
            let assetid = asset
                .get("id")
                .or_else(|| asset.get("assetid"))
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_u64().map(|n| n.to_string()))
                })
                .filter(|s| is_non_empty_digits(s))
                .ok_or_else(|| CommunityError::Integrity("卖单缺少 assetid".into()))?;
            let desc = data
                .get("assets")
                .and_then(|m| m.get(appid.to_string()))
                .and_then(|m| m.get(&contextid))
                .and_then(|m| m.get(&assetid))
                .unwrap_or(asset);
            let hash = desc
                .get("market_hash_name")
                .and_then(Value::as_str)
                .ok_or_else(|| CommunityError::Integrity("卖单缺少 market_hash_name".into()))?
                .to_string();
            let name = desc
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(&hash)
                .to_string();
            let classid = asset
                .get("classid")
                .or_else(|| desc.get("classid"))
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_u64().map(|n| n.to_string()))
                })
                .unwrap_or_default();
            let instanceid = asset
                .get("instanceid")
                .or_else(|| desc.get("instanceid"))
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_u64().map(|n| n.to_string()))
                })
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "0".into());
            let seller_fen = entry
                .get("price")
                .and_then(val_i64)
                .filter(|&n| n >= 1)
                .ok_or_else(|| CommunityError::Integrity("卖单 price 字段不完整".into()))?;
            let fee_fen = entry
                .get("fee")
                .and_then(val_i64)
                .filter(|&n| n >= 0)
                .ok_or_else(|| CommunityError::Integrity("卖单 fee 字段不完整".into()))?;
            let amount = asset
                .get("amount")
                .or_else(|| entry.get("original_amount"))
                .and_then(val_i64)
                .filter(|&n| n >= 1)
                .ok_or_else(|| CommunityError::Integrity("卖单 amount 字段不完整".into()))?;
            let currency = entry
                .get("currencyid")
                .or_else(|| entry.get("currency"))
                .and_then(val_i64)
                .ok_or_else(|| CommunityError::Integrity("卖单 currency 字段不完整".into()))?;
            let created_at = entry
                .get("time_created")
                .and_then(val_i64)
                .unwrap_or(0)
                .saturating_mul(1000);
            let steamid = entry
                .get("steamid_lister")
                .and_then(Value::as_str)
                .map(str::to_string);

            records.push(SteamMarketListingRecord {
                listing_id,
                state: state.to_string(),
                steamid,
                appid,
                contextid,
                assetid,
                classid,
                instanceid,
                hash,
                name,
                created_at,
                amount,
                seller_fen,
                fee_fen,
                currency,
            });
        }
    }
    Ok(records)
}

/// Extracts React Query `queries[]` from Steam Community SSR `routeData` NDJSON responses
/// (`GET /market/activelistings` or `GET /market/history` with `x-valve-request-type: routeData`).
/// Strictly validates the authenticated `steamid` line and `eresult` when present.
pub(crate) fn parse_ssr_route_data_queries(
    body: &str,
    expected_steam_id: &str,
) -> CommunityResult<Vec<Value>> {
    let mut observed_steamid: Option<String> = None;
    let mut observed_eresult: Option<i64> = None;
    let mut queries_out: Option<Vec<Value>> = None;

    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(sid) = val.get("steamid").and_then(Value::as_str) {
            observed_steamid = Some(sid.trim().to_string());
        }
        if let Some(er) = val.get("eresult").and_then(val_i64) {
            observed_eresult = Some(er);
        }
        if let Some(qd_raw) = val.get("queryData").and_then(Value::as_str) {
            if let Ok(qd) = serde_json::from_str::<Value>(qd_raw) {
                if let Some(arr) = qd.get("queries").and_then(Value::as_array) {
                    queries_out = Some(arr.clone());
                }
            }
        }
    }

    if let Some(sid) = observed_steamid.as_deref() {
        if sid == "0" || sid.is_empty() || sid != expected_steam_id {
            return Err(CommunityError::SessionInvalid(
                "Steam SSR 页面登录态不匹配或已失效，请重新连接账号".into(),
            ));
        }
    }
    if let Some(er) = observed_eresult {
        if er != 1 {
            return Err(CommunityError::SessionInvalid(format!(
                "Steam SSR 市场路由返回异常状态（eresult={er}）"
            )));
        }
    }
    queries_out.ok_or_else(|| {
        CommunityError::Integrity("Steam SSR routeData 缺少 queryData.queries".into())
    })
}

fn parse_ssr_listing_item(
    item: &Value,
    state: &str,
) -> CommunityResult<SteamMarketListingRecord> {
    let entry = item.get("listing").unwrap_or(item);
    let desc = item.get("description").unwrap_or(&Value::Null);
    let listing_id = entry
        .get("listingid")
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .filter(|s| is_non_empty_digits(s))
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单 listingid 无法解析".into()))?;
    let asset = entry
        .get("asset")
        .or_else(|| item.get("asset"))
        .unwrap_or(&Value::Null);
    let appid = asset
        .get("appid")
        .or_else(|| desc.get("appid"))
        .and_then(val_i64)
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单缺少 appid".into()))?;
    let contextid = asset
        .get("contextid")
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .filter(|s| is_non_empty_digits(s))
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单缺少 contextid".into()))?;
    let assetid = asset
        .get("id")
        .or_else(|| asset.get("assetid"))
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .filter(|s| is_non_empty_digits(s))
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单缺少 assetid".into()))?;
    let hash = desc
        .get("market_hash_name")
        .or_else(|| asset.get("market_hash_name"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单缺少 market_hash_name".into()))?
        .to_string();
    let name = desc
        .get("name")
        .or_else(|| desc.get("market_name"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&hash)
        .to_string();
    let classid = asset
        .get("classid")
        .or_else(|| desc.get("classid"))
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .unwrap_or_default();
    let instanceid = asset
        .get("instanceid")
        .or_else(|| desc.get("instanceid"))
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "0".into());
    let seller_fen = entry
        .get("price")
        .or_else(|| entry.get("original_price"))
        .and_then(val_i64)
        .filter(|&n| n >= 1)
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单 price 字段不完整".into()))?;
    let fee_fen = entry
        .get("fee")
        .and_then(val_i64)
        .or_else(|| {
            let sf = entry.get("steam_fee").and_then(val_i64)?;
            let pf = entry.get("publisher_fee").and_then(val_i64)?;
            sf.checked_add(pf)
        })
        .filter(|&n| n >= 0)
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单 fee 字段不完整".into()))?;
    let amount = asset
        .get("amount")
        .or_else(|| entry.get("original_amount_listed"))
        .or_else(|| entry.get("original_amount"))
        .and_then(val_i64)
        .filter(|&n| n >= 1)
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单 amount 字段不完整".into()))?;
    let currency = entry
        .get("currencyid")
        .or_else(|| entry.get("converted_currencyid"))
        .or_else(|| entry.get("currency"))
        .and_then(val_i64)
        .ok_or_else(|| CommunityError::Integrity("SSR 卖单 currency 字段不完整".into()))?;
    let created_at = entry
        .get("time_created")
        .and_then(val_i64)
        .unwrap_or(0)
        .saturating_mul(1000);
    let steamid = entry
        .get("steamid_lister")
        .and_then(Value::as_str)
        .map(str::to_string);

    Ok(SteamMarketListingRecord {
        listing_id,
        state: state.to_string(),
        steamid,
        appid,
        contextid,
        assetid,
        classid,
        instanceid,
        hash,
        name,
        created_at,
        amount,
        seller_fen,
        fee_fen,
        currency,
    })
}

/// Verifies that the authenticated `steamLoginSecure` cookie belongs to `expected_steam_id`
/// before accepting SSR query-action responses that do not echo a top-level `steamid` line.
pub(crate) fn verify_steam_login_cookie_owner(
    cookies_header: &str,
    expected_steam_id: &str,
) -> CommunityResult<()> {
    let mut matched = 0usize;
    for part in cookies_header.split(';') {
        let Some((name, val)) = part.split_once('=') else {
            continue;
        };
        let key = name.trim();
        if !key.eq_ignore_ascii_case("steamLoginSecure") {
            continue;
        }
        if key != "steamLoginSecure" {
            return Err(CommunityError::SessionInvalid(
                "Steam SSR 登录 Cookie 名称大小写异常，已拒绝读取".into(),
            ));
        }
        let raw = val.trim();
        let split = raw
            .split_once("||")
            .or_else(|| raw.split_once("%7C%7C"))
            .or_else(|| raw.split_once("%7c%7c"));
        let Some((sid, tok)) = split else {
            return Err(CommunityError::SessionInvalid(
                "Steam SSR 登录 Cookie 格式无效，已拒绝读取".into(),
            ));
        };
        if sid.trim() != expected_steam_id || tok.trim().is_empty() {
            return Err(CommunityError::SessionInvalid(
                "Steam SSR 登录 Cookie 与目标账号不匹配，已拒绝读取".into(),
            ));
        }
        matched += 1;
    }
    if matched != 1 {
        return Err(CommunityError::SessionInvalid(
            "Steam SSR 缺少唯一有效的 steamLoginSecure 会话，已拒绝读取".into(),
        ));
    }
    Ok(())
}

fn parse_ssr_listings_page(
    page: &Value,
    state_label: &str,
    expected_steam_id: &str,
    require_strict_fields: bool,
    by_id: &mut HashMap<String, SteamMarketListingRecord>,
    ordered_ids: &mut Vec<String>,
    listed_count: &mut usize,
    cat_unique_ids: &mut HashSet<String>,
) -> CommunityResult<(Option<usize>, usize, bool)> {
    // Valve 2026-12-08 SSR refactor uses camelCase `eResult`, `cTotal`, `rgItems` directly under
    // `data` (and `/market/actions?q=QueryMyListings`); legacy SSR `pages[]` used `eresult`,
    // `cTotalListings`, `more`, `listings`.
    let er = if require_strict_fields {
        page.get("eResult").and_then(val_i64).unwrap_or(0)
    } else {
        page.get("eResult")
            .or_else(|| page.get("eresult"))
            .and_then(val_i64)
            .unwrap_or(0)
    };
    if er != 1 {
        return Err(CommunityError::SessionInvalid(format!(
            "Steam SSR 卖单分类 {state_label} 读取失败（eresult={er}）"
        )));
    }
    let total_opt = if require_strict_fields {
        page.get("cTotal")
            .and_then(val_i64)
            .filter(|&tot| tot >= 0)
            .map(|tot| tot as usize)
    } else {
        page.get("cTotal")
            .or_else(|| page.get("cTotalListings"))
            .and_then(val_i64)
            .filter(|&tot| tot >= 0)
            .map(|tot| tot as usize)
    };
    let items_opt = if require_strict_fields {
        page.get("rgItems").and_then(Value::as_array)
    } else {
        page.get("rgItems")
            .or_else(|| page.get("listings"))
            .and_then(Value::as_array)
    };
    if require_strict_fields && (total_opt.is_none() || items_opt.is_none()) {
        return Err(CommunityError::Integrity(format!(
            "Steam SSR 卖单分类 {state_label} 缺少 cTotal 或 rgItems 数组"
        )));
    }
    let mut page_item_count = 0usize;
    if let Some(items) = items_opt {
        page_item_count = items.len();
        for item in items {
            let row = parse_ssr_listing_item(item, state_label)?;
            if row
                .steamid
                .as_deref()
                .is_some_and(|s| !s.is_empty() && s != expected_steam_id)
            {
                return Err(CommunityError::SessionInvalid(
                    "Steam SSR 卖单归属账号与目标账号不一致".into(),
                ));
            }
            cat_unique_ids.insert(row.listing_id.clone());
            if let Some(prev) = by_id.get(&row.listing_id) {
                if prev != &row {
                    return Err(CommunityError::Integrity("同一卖单分页内容变化".into()));
                }
            } else {
                if row.state == "listed" {
                    *listed_count += 1;
                }
                ordered_ids.push(row.listing_id.clone());
                by_id.insert(row.listing_id.clone(), row);
            }
        }
    }
    let explicit_more = page.get("more").and_then(Value::as_bool) == Some(true);
    Ok((total_opt, page_item_count, explicit_more))
}

struct SsrListingsRoutePageSummary {
    saw_active: bool,
    saw_onhold: bool,
    saw_pending: bool,
    used_legacy_pages: bool,
    active_total: Option<usize>,
    active_page_items: usize,
    any_more: bool,
}

fn merge_ssr_listings_from_route_data(
    body: &str,
    steam_id: &str,
    include_active: bool,
    include_onhold: bool,
    include_pending: bool,
    by_id: &mut HashMap<String, SteamMarketListingRecord>,
    ordered_ids: &mut Vec<String>,
    listed_count: &mut usize,
    active_unique_ids: &mut HashSet<String>,
) -> CommunityResult<SsrListingsRoutePageSummary> {
    let queries = parse_ssr_route_data_queries(body, steam_id)?;
    let mut summary = SsrListingsRoutePageSummary {
        saw_active: false,
        saw_onhold: false,
        saw_pending: false,
        used_legacy_pages: false,
        active_total: None,
        active_page_items: 0,
        any_more: false,
    };

    for q in &queries {
        let Some(qk) = q.get("queryKey").and_then(Value::as_array) else {
            continue;
        };
        if qk.first().and_then(Value::as_str) != Some("listings") {
            continue;
        }
        let Some(opts) = qk.get(1).and_then(Value::as_object) else {
            continue;
        };
        if opts.get("bGetAllData").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        let state_label = match opts.get("category").and_then(Value::as_str) {
            Some("active") if include_active => "listed",
            Some("onhold") if include_onhold => "held",
            Some("pendingconfirmation") if include_pending => "confirmation",
            _ => continue,
        };
        let Some(data) = q.pointer("/state/data") else {
            continue;
        };
        let mut cat_unique_ids: HashSet<String> = HashSet::new();
        if let Some(pages) = data.get("pages").and_then(Value::as_array) {
            summary.used_legacy_pages = true;
            for page in pages {
                let (tot_opt, page_cnt, more) = parse_ssr_listings_page(
                    page,
                    state_label,
                    steam_id,
                    false,
                    by_id,
                    ordered_ids,
                    listed_count,
                    if state_label == "listed" {
                        active_unique_ids
                    } else {
                        &mut cat_unique_ids
                    },
                )?;
                match state_label {
                    "listed" => {
                        summary.saw_active = true;
                        summary.active_page_items = summary.active_page_items.saturating_add(page_cnt);
                        if let Some(tot) = tot_opt {
                            summary.active_total = Some(tot);
                        }
                    }
                    "held" => summary.saw_onhold = true,
                    "confirmation" => summary.saw_pending = true,
                    _ => {}
                }
                if more {
                    summary.any_more = true;
                }
            }
        } else if data.is_object() {
            let (tot_opt, page_cnt, more) = parse_ssr_listings_page(
                data,
                state_label,
                steam_id,
                true,
                by_id,
                ordered_ids,
                listed_count,
                if state_label == "listed" {
                    active_unique_ids
                } else {
                    &mut cat_unique_ids
                },
            )?;
            match state_label {
                "listed" => {
                    summary.saw_active = true;
                    summary.active_page_items = summary.active_page_items.saturating_add(page_cnt);
                    if let Some(tot) = tot_opt {
                        summary.active_total = Some(tot);
                    }
                }
                "held" => {
                    summary.saw_onhold = true;
                    if let Some(tot) = tot_opt {
                        if cat_unique_ids.len() != tot {
                            summary.any_more = true;
                        }
                    }
                }
                "confirmation" => {
                    summary.saw_pending = true;
                    if let Some(tot) = tot_opt {
                        if cat_unique_ids.len() != tot {
                            summary.any_more = true;
                        }
                    }
                }
                _ => {}
            }
            if more {
                summary.any_more = true;
            }
        }
    }

    Ok(summary)
}

#[cfg(test)]
fn parse_ssr_listings_from_route_data(
    body: &str,
    steam_id: &str,
) -> CommunityResult<SteamListingsReadResult> {
    let mut by_id: HashMap<String, SteamMarketListingRecord> = HashMap::new();
    let mut ordered_ids: Vec<String> = Vec::new();
    let mut listed_count: usize = 0;
    let mut active_unique_ids: HashSet<String> = HashSet::new();
    let summary = merge_ssr_listings_from_route_data(
        body,
        steam_id,
        true,
        true,
        true,
        &mut by_id,
        &mut ordered_ids,
        &mut listed_count,
        &mut active_unique_ids,
    )?;
    if !summary.saw_active {
        return Err(CommunityError::Integrity(
            "Steam SSR activelistings 缺少 active 卖单数据集".into(),
        ));
    }
    let active_total_expected = summary.active_total.unwrap_or(0);
    let listings: Vec<SteamMarketListingRecord> = ordered_ids
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    let complete = !summary.any_more && listed_count == active_total_expected;
    Ok(SteamListingsReadResult {
        steam_id: steam_id.to_string(),
        total: listings.len(),
        listings,
        pages: 1,
        complete,
        checked_at: chrono::Utc::now().timestamp_millis(),
    })
}

async fn read_listings_via_ssr_route_data_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamListingsReadResult> {
    // Valve's 2026-12-08 SSR layout serves active listings at `/market/activelistings[?p=N]`
    // (`x-valve-request-type: routeData`) and onhold/pendingconfirmation listings on `/market/`
    // (`routeData`), whereas direct `/market/actions?q=QueryMyListings` hits aggressive HTTP 429s.
    verify_steam_login_cookie_owner(cookies_header, steam_id)?;
    const MAX_ACTIVE_PAGES: usize = 20;
    let mut by_id: HashMap<String, SteamMarketListingRecord> = HashMap::new();
    let mut ordered_ids: Vec<String> = Vec::new();
    let mut listed_count: usize = 0;
    let mut active_unique_ids: HashSet<String> = HashSet::new();
    let mut active_total_expected: Option<usize> = None;
    let mut saw_onhold = false;
    let mut saw_pending = false;
    let mut any_more = false;
    let mut pages_read = 0usize;

    for page_num in 1..=MAX_ACTIVE_PAGES {
        let path = if page_num == 1 {
            "/market/activelistings".to_string()
        } else {
            format!("/market/activelistings?p={page_num}")
        };
        validate_readonly_community_path(&path, steam_id)?;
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
            &[
                ("Referer", "https://steamcommunity.com/market/"),
                ("x-valve-request-type", "routeData"),
            ],
            None,
        )
        .await?;
        if reply.status != 200 {
            return Err(CommunityError::HttpStatus {
                status: reply.status,
                detail: "市场卖单读取失败，请稍后重试".into(),
            });
        }
        let summary = merge_ssr_listings_from_route_data(
            &reply.body,
            steam_id,
            true,
            !saw_onhold,
            !saw_pending,
            &mut by_id,
            &mut ordered_ids,
            &mut listed_count,
            &mut active_unique_ids,
        )?;
        if !summary.saw_active {
            return Err(CommunityError::Integrity(
                "Steam SSR activelistings 缺少 active 卖单数据集".into(),
            ));
        }
        pages_read += 1;
        saw_onhold |= summary.saw_onhold;
        saw_pending |= summary.saw_pending;
        any_more |= summary.any_more;
        let page_total = summary.active_total.unwrap_or(0);
        if let Some(prev) = active_total_expected {
            if prev != page_total {
                // Concurrent sale or cancellation while paginating: mark snapshot incomplete
                // instead of hard-failing (matching legacy mylistings behavior).
                any_more = true;
                break;
            }
        } else {
            active_total_expected = Some(page_total);
        }
        if summary.used_legacy_pages
            || active_unique_ids.len() >= page_total
            || summary.active_page_items == 0
        {
            break;
        }
        if page_num == MAX_ACTIVE_PAGES {
            any_more = true;
        }
    }

    if !saw_onhold || !saw_pending {
        validate_readonly_community_path("/market/", steam_id)?;
        let home_reply = community_request_with_session(
            session_kind,
            steam_id,
            Method::GET,
            "/market/",
            cookies_header,
            proxy,
            gate,
            base_origin_override,
            false,
            &[
                ("Referer", "https://steamcommunity.com/market/activelistings"),
                ("x-valve-request-type", "routeData"),
            ],
            None,
        )
        .await?;
        if home_reply.status == 404 && base_origin_override.is_some() {
            // Preserve compatibility with loopback tests mocking only `/market/activelistings`.
        } else if home_reply.status != 200 {
            return Err(CommunityError::HttpStatus {
                status: home_reply.status,
                detail: "市场待确认卖单读取失败，请稍后重试".into(),
            });
        } else {
            let mut unused_active_ids: HashSet<String> = HashSet::new();
            let home_summary = merge_ssr_listings_from_route_data(
                &home_reply.body,
                steam_id,
                false,
                !saw_onhold,
                !saw_pending,
                &mut by_id,
                &mut ordered_ids,
                &mut listed_count,
                &mut unused_active_ids,
            )?;
            pages_read += 1;
            saw_onhold |= home_summary.saw_onhold;
            saw_pending |= home_summary.saw_pending;
            any_more |= home_summary.any_more;
            if base_origin_override.is_none() && (!saw_onhold || !saw_pending) {
                return Err(CommunityError::Integrity(
                    "Steam SSR /market/ 缺少 onhold 或 pendingconfirmation 卖单数据集".into(),
                ));
            }
        }
    }

    let expected_active = active_total_expected.unwrap_or(0);
    let listings: Vec<SteamMarketListingRecord> = ordered_ids
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    let complete = !any_more && listed_count == expected_active;
    Ok(SteamListingsReadResult {
        steam_id: steam_id.to_string(),
        total: listings.len(),
        listings,
        pages: pages_read.max(1),
        complete,
        checked_at: chrono::Utc::now().timestamp_millis(),
    })
}

/// Reads and integrity-checks the account's full Steam Community market listings.
/// Uses Valve's SSR `routeData` endpoint (`/market/activelistings`) on live Steam (since legacy
/// `/market/mylistings/` now returns HTTP 404), while preserving legacy loopback compatibility.
pub async fn read_listings(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamListingsReadResult> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_listings_with_session(
        session_kind,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_listings_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamListingsReadResult> {
    if base_origin_override.is_none() {
        return read_listings_via_ssr_route_data_with_session(
            session_kind,
            steam_id,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }

    let mut by_id: HashMap<String, SteamMarketListingRecord> = HashMap::new();
    let mut ordered_ids: Vec<String> = Vec::new();
    let mut start: usize = 0;
    let mut total_expected: Option<usize> = None;
    let mut listed_count: usize = 0;
    let mut pages: usize = 0;

    while pages < MAX_LISTING_PAGES {
        let path = format!("/market/mylistings/?start={start}&count=100&norender=1");
        let reply = community_get_with_session(
            session_kind,
            steam_id,
            &path,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
            false,
        )
        .await?;
        if reply.status == 404 && start == 0 {
            return read_listings_via_ssr_route_data_with_session(
                session_kind,
                steam_id,
                cookies_header,
                proxy,
                gate,
                base_origin_override,
            )
            .await;
        }
        if reply.status != 200 {
            return Err(CommunityError::HttpStatus {
                status: reply.status,
                detail: "市场卖单读取失败，请稍后重试".into(),
            });
        }
        let data: Value = serde_json::from_str(&reply.body)
            .map_err(|_| CommunityError::Integrity("Steam 卖单返回格式无法核对".into()))?;
        let success_ok = data.get("success") == Some(&Value::Bool(true))
            || data.get("success").and_then(val_i64) == Some(1);
        if !success_ok {
            return Err(CommunityError::SessionInvalid(
                "Steam 卖单读取未成功，可能需要重新连接账号".into(),
            ));
        }
        pages += 1;
        let total_i64 = data
            .get("total_count")
            .and_then(val_i64)
            .filter(|&n| n >= 0)
            .ok_or_else(|| CommunityError::Integrity("卖单分页总数缺失".into()))?;
        let total = total_i64 as usize;
        let mut pagination_drifted = false;
        if let Some(prev) = total_expected {
            if prev != total {
                pagination_drifted = true;
            }
        }
        total_expected = Some(total);

        let rows = parse_listing_page(&data)?;
        for row in rows {
            if let Some(prev) = by_id.get(&row.listing_id) {
                if prev != &row {
                    return Err(CommunityError::Integrity("同一卖单分页内容变化".into()));
                }
            } else {
                if row.state == "listed" {
                    listed_count += 1;
                }
                ordered_ids.push(row.listing_id.clone());
                by_id.insert(row.listing_id.clone(), row);
            }
        }

        let pagesize = data.get("pagesize").and_then(val_i64).unwrap_or(0);
        if pagination_drifted
            || total == 0
            || (pagesize > 0 && start.saturating_add(pagesize as usize) >= total)
        {
            let listings: Vec<SteamMarketListingRecord> = ordered_ids
                .into_iter()
                .filter_map(|id| by_id.remove(&id))
                .collect();
            let complete = !pagination_drifted && listed_count == total;
            return Ok(SteamListingsReadResult {
                steam_id: steam_id.to_string(),
                total: listings.len(),
                listings,
                pages,
                complete,
                checked_at: chrono::Utc::now().timestamp_millis(),
            });
        }
        if pagesize < 1 {
            return Err(CommunityError::Integrity("卖单分页步长无效".into()));
        }
        start = start.saturating_add(pagesize as usize);
    }

    Err(CommunityError::Integrity("超过完整卖单分页上限".into()))
}

fn default_a3_app_id_i64() -> i64 {
    i64::from(A3_STEAM_APP_ID)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamMarketSoldRecord {
    pub steam_id: String,
    #[serde(default = "default_a3_app_id_i64")]
    pub appid: i64,
    pub purchase_id: String,
    pub listing_id: String,
    pub asset_id: String,
    pub hash: String,
    pub amount: i64,
    pub currency: i64,
    pub seller_fen: i64,
    pub fee_fen: Option<i64>,
    pub buyer_fen: Option<i64>,
    pub sold_at_ms: i64,
    pub funds_held: bool,
}

fn parse_myhistory_truthy(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().is_some_and(|i| i != 0),
        Some(Value::String(s)) => matches!(s.trim(), "1" | "true" | "TRUE"),
        _ => false,
    }
}

fn parse_myhistory_digits(v: Option<&Value>) -> Option<String> {
    let s = match v? {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.as_u64()?.to_string(),
        _ => return None,
    };
    is_non_empty_digits(&s).then_some(s)
}

/// Parses seller-side verified sales for AppID 5045040/2 from `/market/myhistory/?start=...&count=100&norender=1`.
/// Strictly verifies seller ownership, non-reversed status, positive received_amount, and matching currency.
pub fn parse_myhistory_sales_page(
    data: &Value,
    steam_id: &str,
) -> CommunityResult<Vec<SteamMarketSoldRecord>> {
    Ok(parse_myhistory_sales_page_with_boundary(data, steam_id)?.sales)
}

fn normalize_history_ts_ms(raw_ts: i64) -> i64 {
    if raw_ts > 10_000_000_000 {
        raw_ts
    } else {
        raw_ts.saturating_mul(1000)
    }
}

fn record_observed_ts(oldest: &mut Option<i64>, newest: &mut Option<i64>, ts_ms: i64) {
    *oldest = Some(oldest.map_or(ts_ms, |prev| prev.min(ts_ms)));
    *newest = Some(newest.map_or(ts_ms, |prev| prev.max(ts_ms)));
}

/// Parses legacy `/market/myhistory/` along with real pagination boundary and observed coverage timestamps.
pub fn parse_myhistory_sales_page_with_boundary(
    data: &Value,
    steam_id: &str,
) -> CommunityResult<SteamMarketSalesPage> {
    if !is_valid_steam_id_17(steam_id) {
        return Err(CommunityError::Integrity("invalid steam_id for myhistory".into()));
    }
    let success_ok = data.get("success") == Some(&Value::Bool(true))
        || data.get("success").and_then(val_i64) == Some(1);
    if !success_ok {
        return Err(CommunityError::SessionInvalid(
            "Steam 交易历史读取未成功，可能需要重新连接账号".into(),
        ));
    }

    let mut listing_by_id: HashMap<String, &Value> = HashMap::new();
    match data.get("listings") {
        Some(Value::Object(lm)) => {
            for (k, v) in lm {
                let lid = parse_myhistory_digits(v.get("listingid")).unwrap_or_else(|| k.clone());
                listing_by_id.insert(lid, v);
            }
        }
        Some(Value::Array(la)) => {
            for v in la {
                if let Some(lid) = parse_myhistory_digits(v.get("listingid")) {
                    listing_by_id.insert(lid, v);
                }
            }
        }
        _ => {}
    }

    let mut events_list: Vec<&Value> = Vec::new();
    if let Some(arr) = data.get("events").and_then(Value::as_array) {
        events_list.extend(arr.iter());
    } else if let Some(obj) = data.get("events").and_then(Value::as_object) {
        events_list.extend(obj.values());
    }

    let purchase_values: Vec<&Value> = match data.get("purchases") {
        Some(Value::Object(pm)) => pm.values().collect(),
        Some(Value::Array(pa)) => pa.iter().collect(),
        _ => Vec::new(),
    };
    let mut oldest_observed_event_ms: Option<i64> = None;
    let mut newest_observed_event_ms: Option<i64> = None;
    for ev in &events_list {
        if let Some(raw_ts) = ev.get("time_event").and_then(val_i64).filter(|&t| t > 0) {
            record_observed_ts(
                &mut oldest_observed_event_ms,
                &mut newest_observed_event_ms,
                normalize_history_ts_ms(raw_ts),
            );
        }
    }
    for p in &purchase_values {
        if let Some(raw_ts) = p.get("time_sold").and_then(val_i64).filter(|&t| t > 0) {
            record_observed_ts(
                &mut oldest_observed_event_ms,
                &mut newest_observed_event_ms,
                normalize_history_ts_ms(raw_ts),
            );
        }
    }
    let raw_events_seen = events_list.len().max(purchase_values.len());
    let total_count = data
        .get("total_count")
        .and_then(val_i64)
        .and_then(|v| u64::try_from(v).ok());
    let start = data
        .get("start")
        .and_then(val_i64)
        .unwrap_or(0)
        .max(0) as u64;
    let reached_history_end = match total_count {
        Some(tc) => start.saturating_add(raw_events_seen as u64) >= tc,
        None => false,
    };
    let truncated = !reached_history_end;
    let assets_root = data.get("assets");
    let mut out = Vec::new();
    let mut incomplete_seller_sales = Vec::new();
    let mut seen_purchase_listings: HashSet<String> = HashSet::new();

    for p in purchase_values {
        let listing_id = parse_myhistory_digits(p.get("listingid"));
        if let Some(ref lid) = listing_id {
            seen_purchase_listings.insert(lid.clone());
        }
        let listing = listing_id
            .as_ref()
            .and_then(|lid| listing_by_id.get(lid).copied());
        let asset = listing.and_then(|l| l.get("asset"));
        let asset_appid = asset.and_then(|a| a.get("appid")).and_then(val_i64);
        if let Some(appid) = asset_appid {
            if !is_supported_market_appid_i64(appid) {
                continue;
            }
        }
        let context_id = asset
            .and_then(|a| a.get("contextid"))
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .map(String::from)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .filter(|s| !s.is_empty());
        if let Some(ref cid) = context_id {
            if cid != "2" {
                continue;
            }
        }
        // Never substitute `purchase.asset.id` (which can identify the transferred buyer asset)
        // when the seller listing omits its own seller `asset_id`.
        let asset_id =
            asset.and_then(|a| parse_myhistory_digits(a.get("id").or_else(|| a.get("assetid"))));

        // Exclude buyer-side purchases where THIS account was the purchaser.
        let purchaser_sid = p
            .get("steamid_purchaser")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if purchaser_sid == Some(steam_id) {
            continue;
        }
        let lister_sid = listing
            .and_then(|l| l.get("steamid_lister"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(ls) = lister_sid {
            if ls != steam_id {
                continue;
            }
        }

        let reversed = parse_myhistory_truthy(p.get("failed"))
            || parse_myhistory_truthy(p.get("needs_rollback"))
            || parse_myhistory_truthy(p.get("funds_revoked"))
            || parse_myhistory_truthy(p.get("funds_returned"));
        if reversed {
            continue;
        }

        let purchase_id = parse_myhistory_digits(p.get("purchaseid"));
        let time_sold_secs = p.get("time_sold").and_then(val_i64).filter(|&t| t > 0);
        let has_any_type3_event = listing_id.as_deref().is_some_and(|lid| {
            events_list.iter().any(|e| {
                parse_myhistory_digits(e.get("listingid")).as_deref() == Some(lid)
                    && e.get("event_type").and_then(val_i64) == Some(3)
            })
        });
        let has_sale_event = match (&listing_id, &purchase_id, time_sold_secs) {
            (Some(lid), Some(pid), Some(ts)) => events_list.iter().any(|e| {
                parse_myhistory_digits(e.get("listingid")).as_deref() == Some(lid.as_str())
                    && parse_myhistory_digits(e.get("purchaseid")).as_deref() == Some(pid.as_str())
                    && e.get("event_type").and_then(val_i64) == Some(3)
                    && e.get("time_event").and_then(val_i64) == Some(ts)
            }),
            _ => false,
        };
        let proved_sale = has_sale_event
            && purchaser_sid.is_some_and(|sid| is_valid_steam_id_17(sid) && sid != steam_id);
        let own = proved_sale || lister_sid == Some(steam_id);
        let seller_side_hint = own || has_any_type3_event;
        if !seller_side_hint {
            continue;
        }

        let funds_held = parse_myhistory_truthy(p.get("funds_held"));
        let seller_fen_opt = p.get("received_amount").and_then(val_i64).filter(|&v| v > 0);
        let sold_asset_amount = p
            .get("asset")
            .filter(|pa| {
                let pa_appid = pa.get("appid").and_then(val_i64);
                pa_appid.is_some_and(is_supported_market_appid_i64)
                    && asset_appid.is_none_or(|a| pa_appid == Some(a))
                    && pa
                        .get("contextid")
                        .and_then(|v| {
                            v.as_str()
                                .map(String::from)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        })
                        .as_deref()
                        == Some("2")
            })
            .and_then(|pa| pa.get("amount").and_then(val_i64));
        let amount_opt = sold_asset_amount
            .filter(|&a| a >= 1)
            .or_else(|| {
                asset
                    .and_then(|a| a.get("amount"))
                    .and_then(val_i64)
                    .filter(|&a| a >= 1)
            })
            .or_else(|| {
                listing
                    .and_then(|l| l.get("original_amount"))
                    .and_then(val_i64)
                    .filter(|&a| a >= 1)
            });
        let received_cur = p
            .get("received_currencyid")
            .and_then(val_i64)
            .and_then(crate::listing::currency_id);
        let listing_cur = listing
            .and_then(|l| l.get("currencyid").or_else(|| l.get("currency")))
            .and_then(val_i64)
            .and_then(crate::listing::currency_id);
        let paid_cur = p
            .get("currencyid")
            .and_then(val_i64)
            .and_then(crate::listing::currency_id);
        let currency_consistent = match (received_cur, listing_cur) {
            (Some(c), Some(lc)) => Some(c).filter(|&x| x == lc),
            _ => None,
        };
        let fee_fen = match (currency_consistent, seller_fen_opt) {
            (Some(currency), Some(seller_fen)) => {
                if paid_cur == Some(currency)
                    && p.get("paid_amount").and_then(val_i64) == Some(seller_fen)
                {
                    p.get("paid_fee").and_then(val_i64).filter(|&f| f >= 0)
                } else if listing.and_then(|l| l.get("price")).and_then(val_i64) == Some(seller_fen)
                    && asset
                        .and_then(|a| a.get("amount"))
                        .and_then(val_i64)
                        .unwrap_or(0)
                        > 0
                {
                    listing
                        .and_then(|l| l.get("fee"))
                        .and_then(val_i64)
                        .filter(|&f| f >= 0)
                } else {
                    None
                }
            }
            _ => None,
        };
        let buyer_fen = match (seller_fen_opt, fee_fen) {
            (Some(sf), Some(ff)) => sf.checked_add(ff),
            _ => None,
        };

        let unowned_id = asset.and_then(|a| parse_myhistory_digits(a.get("unowned_id")));
        let purchased_asset_id = p
            .get("asset")
            .and_then(|pa| parse_myhistory_digits(pa.get("id").or_else(|| pa.get("assetid"))));
        let desc_app_key = asset_appid
            .filter(|&id| is_supported_market_appid_i64(id))
            .map(|id| id.to_string())
            .unwrap_or_else(|| A3_STEAM_APP_ID.to_string());
        let desc = assets_root
            .and_then(|r| r.get(&desc_app_key))
            .and_then(|c| c.get("2"))
            .and_then(|m| {
                asset_id
                    .as_deref()
                    .and_then(|aid| m.get(aid))
                    .or_else(|| unowned_id.as_deref().and_then(|u| m.get(u)))
                    .or_else(|| purchased_asset_id.as_deref().and_then(|pid| m.get(pid)))
            })
            .or(asset);
        let hash_opt = desc
            .and_then(|d| d.get("market_hash_name"))
            .or_else(|| asset.and_then(|a| a.get("market_hash_name")))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let context_ok = context_id.as_deref() == Some("2");

        if let (
            true,
            true,
            true,
            Some(resolved_appid),
            true,
            Some(lid),
            Some(aid),
            Some(pid),
            Some(ts_secs),
            Some(seller_fen),
            Some(amount),
            Some(currency),
            Some(hash),
        ) = (
            own,
            listing.is_some(),
            asset.is_some(),
            asset_appid.filter(|&id| is_supported_market_appid_i64(id)),
            context_ok,
            listing_id.clone(),
            asset_id.clone(),
            purchase_id,
            time_sold_secs,
            seller_fen_opt,
            amount_opt,
            currency_consistent,
            hash_opt.clone(),
        ) {
            out.push(SteamMarketSoldRecord {
                steam_id: steam_id.to_string(),
                appid: resolved_appid,
                purchase_id: pid,
                listing_id: lid,
                asset_id: aid,
                hash,
                amount,
                currency,
                seller_fen,
                fee_fen,
                buyer_fen,
                sold_at_ms: ts_secs.saturating_mul(1000),
                funds_held,
            });
        } else {
            incomplete_seller_sales.push(IncompleteMarketSaleEvent {
                steam_id: steam_id.to_string(),
                appid: asset_appid,
                listing_id,
                asset_id,
                market_hash_name: hash_opt,
                amount: amount_opt,
                currency: currency_consistent.or(received_cur).or(listing_cur),
                seller_fen: seller_fen_opt.and_then(|v| u64::try_from(v).ok()),
                fee_fen: fee_fen.and_then(|v| u64::try_from(v).ok()),
                buyer_fen: buyer_fen.and_then(|v| u64::try_from(v).ok()),
                sold_at_ms: time_sold_secs.map(|s| s.saturating_mul(1000)),
            });
        }
    }

    // Also carry any seller-side `event_type == 3` event whose purchase record was omitted.
    for ev in &events_list {
        if ev.get("event_type").and_then(val_i64) != Some(3) {
            continue;
        }
        let lid = parse_myhistory_digits(ev.get("listingid"));
        if lid
            .as_ref()
            .is_some_and(|id| seen_purchase_listings.contains(id))
        {
            continue;
        }
        let listing = lid
            .as_ref()
            .and_then(|id| listing_by_id.get(id).copied());
        let asset = listing.and_then(|l| l.get("asset"));
        if let Some(appid) = asset.and_then(|a| a.get("appid")).and_then(val_i64) {
            if !is_supported_market_appid_i64(appid) {
                continue;
            }
        }
        let context_id = asset
            .and_then(|a| a.get("contextid"))
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .map(String::from)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .filter(|s| !s.is_empty());
        if let Some(ref cid) = context_id {
            if cid != "2" {
                continue;
            }
        }
        if let Some(ls) = listing
            .and_then(|l| l.get("steamid_lister"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if ls != steam_id {
                continue;
            }
        }
        let asset_id = asset
            .and_then(|a| parse_myhistory_digits(a.get("id").or_else(|| a.get("assetid"))));
        let hash_opt = asset
            .and_then(|a| a.get("market_hash_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let seller_fen = listing
            .and_then(|l| l.get("price"))
            .and_then(val_i64)
            .filter(|&v| v > 0)
            .and_then(|v| u64::try_from(v).ok());
        let fee_fen = listing
            .and_then(|l| l.get("fee"))
            .and_then(val_i64)
            .filter(|&v| v >= 0)
            .and_then(|v| u64::try_from(v).ok());
        let buyer_fen = match (seller_fen, fee_fen) {
            (Some(s), Some(f)) => s.checked_add(f),
            _ => None,
        };
        let currency = listing
            .and_then(|l| l.get("currencyid").or_else(|| l.get("currency")))
            .and_then(val_i64)
            .and_then(crate::listing::currency_id);
        let sold_at_ms = ev
            .get("time_event")
            .and_then(val_i64)
            .filter(|&t| t > 0)
            .map(normalize_history_ts_ms);
        incomplete_seller_sales.push(IncompleteMarketSaleEvent {
            steam_id: steam_id.to_string(),
            appid: asset.and_then(|a| a.get("appid")).and_then(val_i64),
            listing_id: lid,
            asset_id,
            market_hash_name: hash_opt,
            amount: asset
                .and_then(|a| a.get("amount"))
                .and_then(val_i64)
                .filter(|&a| a >= 1),
            currency,
            seller_fen,
            fee_fen,
            buyer_fen,
            sold_at_ms,
        });
    }

    Ok(SteamMarketSalesPage {
        sales: out,
        incomplete_seller_sales,
        raw_events_seen,
        total_count,
        reached_history_end,
        truncated,
        oldest_observed_event_ms,
        newest_observed_event_ms,
        source: "legacy_myhistory".into(),
    })
}

fn parse_optional_bool_flag(v: Option<&Value>) -> Option<bool> {
    match v? {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => n.as_i64().map(|i| i != 0),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// Parses Steam SSR `/market/history` `routeData` with real pagination boundary evidence
/// (`raw_events_seen`, `total_count`, `reached_history_end`, `truncated`, and raw event timestamps).
pub fn parse_ssr_history_sales_page_from_route_data(
    body: &str,
    steam_id: &str,
) -> CommunityResult<SteamMarketSalesPage> {
    let queries = parse_ssr_route_data_queries(body, steam_id)?;
    let mut saw_history_query = false;
    let mut out = Vec::new();
    let mut incomplete_seller_sales = Vec::new();
    let mut raw_events_seen = 0usize;
    let mut total_count: Option<u64> = None;
    let mut oldest_observed_event_ms: Option<i64> = None;
    let mut newest_observed_event_ms: Option<i64> = None;
    let mut saw_explicit_end_evidence = false;
    let mut saw_more_evidence = false;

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
        let pages: Vec<&Value> = if let Some(arr) = data.get("pages").and_then(Value::as_array) {
            arr.iter().collect()
        } else if data.is_object() {
            vec![data]
        } else {
            continue;
        };
        let mut covered_intervals: Vec<(u64, u64)> = Vec::new();
        let mut next_implicit_start = 0u64;
        let mut last_page_total: Option<u64> = None;
        let mut last_page_more: Option<bool> = None;
        let mut last_page_has_cursor = false;

        for page in pages {
            let er = page
                .get("eResult")
                .or_else(|| page.get("eresult"))
                .and_then(val_i64)
                .unwrap_or(0);
            if er != 1 {
                return Err(CommunityError::SessionInvalid(format!(
                    "Steam SSR 市场成交历史读取失败（eresult={er}）"
                )));
            }
            saw_history_query = true;
            if let Some(tc) = page
                .get("total_count")
                .or_else(|| page.get("totalCount"))
                .and_then(val_i64)
                .and_then(|v| u64::try_from(v).ok())
            {
                total_count = Some(tc);
                last_page_total = Some(tc);
            }
            let page_start = page
                .get("start")
                .and_then(val_i64)
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(next_implicit_start);
            let more_flag = parse_optional_bool_flag(
                page.get("more_items")
                    .or_else(|| page.get("more_available"))
                    .or_else(|| page.get("has_more"))
                    .or_else(|| page.get("moreItems")),
            );
            last_page_more = more_flag;
            let cursor_non_empty = page
                .get("next_cursor")
                .or_else(|| page.get("cursor"))
                .is_some_and(|v| match v {
                    Value::String(s) => !s.trim().is_empty(),
                    Value::Object(m) => !m.is_empty(),
                    Value::Number(n) => n.as_i64().unwrap_or(0) > 0,
                    _ => false,
                });
            last_page_has_cursor = cursor_non_empty;

            let events_slice: &[Value] = page
                .get("events")
                .or_else(|| page.get("rgItems"))
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            // Track each page's own `[page_start, page_start + page_raw_count)` interval so
            // multi-page queries never double-count prior pages' events against `total_count`.
            let page_raw_count = events_slice.len() as u64;
            let page_end = page_start.saturating_add(page_raw_count);
            covered_intervals.push((page_start, page_end));
            next_implicit_start = page_end;
            raw_events_seen = raw_events_seen.saturating_add(events_slice.len());
            for ev in events_slice {
                if let Some(raw_ts) = ev.get("time_event").and_then(val_i64).filter(|&t| t > 0) {
                    record_observed_ts(
                        &mut oldest_observed_event_ms,
                        &mut newest_observed_event_ms,
                        normalize_history_ts_ms(raw_ts),
                    );
                }
                // event_type == 3 is Sold (seller-side); event_type == 4 is Purchased (buyer-side).
                if ev.get("event_type").and_then(val_i64) != Some(3) {
                    continue;
                }
                let listing = ev.get("listing");
                let asset = listing.and_then(|l| l.get("asset"));
                let purchase = ev.get("purchase");

                // Skip ONLY when explicitly proved to belong to another app/context, another
                // lister, buyer-side, or a reversed sale. Missing/incomplete fields on seller-side
                // events MUST be preserved in `incomplete_seller_sales` so ID-less recovery never
                // settles `AbsentCovered`.
                if let Some(appid) = asset.and_then(|a| a.get("appid")).and_then(val_i64) {
                    if !is_supported_market_appid_i64(appid) {
                        continue;
                    }
                }
                let context_id = asset
                    .and_then(|a| a.get("contextid"))
                    .and_then(|v| {
                        v.as_str()
                            .map(str::trim)
                            .map(String::from)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .filter(|s| !s.is_empty());
                if let Some(ref cid) = context_id {
                    if cid != "2" {
                        continue;
                    }
                }
                if let Some(lister_sid) = listing
                    .and_then(|l| l.get("steamid_lister"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if lister_sid != steam_id {
                        continue;
                    }
                }
                if let Some(p) = purchase {
                    if p.get("steamid_purchaser")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        == Some(steam_id)
                    {
                        continue;
                    }
                    let reversed = parse_myhistory_truthy(p.get("failed"))
                        || parse_myhistory_truthy(p.get("needs_rollback"))
                        || parse_myhistory_truthy(p.get("funds_revoked"))
                        || parse_myhistory_truthy(p.get("funds_returned"));
                    if reversed {
                        continue;
                    }
                }

                let listing_id = listing
                    .and_then(|l| parse_myhistory_digits(l.get("listingid")))
                    .or_else(|| parse_myhistory_digits(ev.get("listingid")));
                let asset_id = asset
                    .and_then(|a| parse_myhistory_digits(a.get("id").or_else(|| a.get("assetid"))));
                let seller_fen_opt = purchase
                    .and_then(|p| p.get("received_amount"))
                    .and_then(val_i64)
                    .filter(|&v| v > 0);
                let currency_opt = purchase
                    .and_then(|p| p.get("received_currencyid"))
                    .and_then(val_i64)
                    .and_then(crate::listing::currency_id);
                let sold_at_ms_opt = ev
                    .get("time_event")
                    .and_then(val_i64)
                    .filter(|&t| t > 0)
                    .map(normalize_history_ts_ms);
                let amount_opt = asset.and_then(|a| {
                    a.get("original_amount")
                        .and_then(val_i64)
                        .filter(|&x| x >= 1)
                        .or_else(|| a.get("amount").and_then(val_i64).filter(|&x| x >= 1))
                });
                let hash_opt = ev
                    .get("description")
                    .and_then(|d| d.get("market_hash_name"))
                    .or_else(|| asset.and_then(|a| a.get("market_hash_name")))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from);

                let ssr_asset_appid = asset.and_then(|a| a.get("appid")).and_then(val_i64);
                let context_ok = context_id.as_deref() == Some("2");

                if let (
                    Some(_listing),
                    Some(_asset),
                    Some(purchase_val),
                    Some(resolved_appid),
                    true,
                    Some(lid),
                    Some(aid),
                    Some(seller_fen),
                    Some(currency),
                    Some(sold_at_ms),
                    Some(hash),
                ) = (
                    listing,
                    asset,
                    purchase,
                    ssr_asset_appid.filter(|&id| is_supported_market_appid_i64(id)),
                    context_ok,
                    listing_id.clone(),
                    asset_id.clone(),
                    seller_fen_opt,
                    currency_opt,
                    sold_at_ms_opt,
                    hash_opt.clone(),
                ) {
                    let funds_held = parse_myhistory_truthy(purchase_val.get("funds_held"));
                    let purchase_id = parse_myhistory_digits(purchase_val.get("purchaseid"))
                        .unwrap_or_else(|| format!("ssr:{lid}:{sold_at_ms}"));
                    let amount = amount_opt.unwrap_or(1);
                    out.push(SteamMarketSoldRecord {
                        steam_id: steam_id.to_string(),
                        appid: resolved_appid,
                        purchase_id,
                        listing_id: lid,
                        asset_id: aid,
                        hash,
                        amount,
                        currency,
                        seller_fen,
                        fee_fen: None,
                        buyer_fen: None,
                        sold_at_ms,
                        funds_held,
                    });
                } else {
                    incomplete_seller_sales.push(IncompleteMarketSaleEvent {
                        steam_id: steam_id.to_string(),
                        appid: ssr_asset_appid,
                        listing_id,
                        asset_id,
                        market_hash_name: hash_opt,
                        amount: amount_opt,
                        currency: currency_opt,
                        seller_fen: seller_fen_opt.and_then(|v| u64::try_from(v).ok()),
                        fee_fen: None,
                        buyer_fen: None,
                        sold_at_ms: sold_at_ms_opt,
                    });
                }
            }
        }

        covered_intervals.sort_unstable();
        let mut contiguous_end = 0u64;
        let mut has_gap = false;
        for (start, end) in covered_intervals {
            if start <= contiguous_end {
                contiguous_end = contiguous_end.max(end);
            } else {
                has_gap = true;
            }
        }

        if last_page_more == Some(true) || last_page_has_cursor || has_gap {
            saw_more_evidence = true;
        } else if let Some(tc) = last_page_total {
            if contiguous_end >= tc {
                saw_explicit_end_evidence = true;
            } else {
                saw_more_evidence = true;
            }
        } else if last_page_more == Some(false) {
            saw_explicit_end_evidence = true;
        }
    }

    if !saw_history_query {
        return Err(CommunityError::Integrity(
            "Steam SSR history 缺少 history 数据集".into(),
        ));
    }
    let reached_history_end = saw_explicit_end_evidence && !saw_more_evidence;
    let truncated = !reached_history_end;
    Ok(SteamMarketSalesPage {
        sales: out,
        incomplete_seller_sales,
        raw_events_seen,
        total_count,
        reached_history_end,
        truncated,
        oldest_observed_event_ms,
        newest_observed_event_ms,
        source: "ssr_route_data".into(),
    })
}

async fn read_recent_market_sales_via_ssr_route_data_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamMarketSalesPage> {
    validate_readonly_community_path("/market/history", steam_id)?;
    let reply = community_request_with_session(
        session_kind,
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
        return Err(CommunityError::HttpStatus {
            status: reply.status,
            detail: "Steam 市场成交历史读取失败".into(),
        });
    }
    parse_ssr_history_sales_page_from_route_data(&reply.body, steam_id)
}

/// Reads the most recent page of market history WITH real pagination boundary and coverage evidence.
pub async fn read_recent_market_sales_page(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamMarketSalesPage> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_recent_market_sales_page_with_session(
        session_kind,
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

pub async fn read_recent_market_sales_page_with_session(
    session_kind: CommunitySessionKind,
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<SteamMarketSalesPage> {
    if base_origin_override.is_none() {
        return read_recent_market_sales_via_ssr_route_data_with_session(
            session_kind,
            steam_id,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }

    let reply = community_get_with_session(
        session_kind,
        steam_id,
        "/market/myhistory/?start=0&count=100&norender=1",
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
    )
    .await?;
    if reply.status == 404 {
        return read_recent_market_sales_via_ssr_route_data_with_session(
            session_kind,
            steam_id,
            cookies_header,
            proxy,
            gate,
            base_origin_override,
        )
        .await;
    }
    if reply.status != 200 {
        return Err(CommunityError::HttpStatus {
            status: reply.status,
            detail: "Steam 市场成交历史读取失败".into(),
        });
    }
    let data: Value = serde_json::from_str(&reply.body)
        .map_err(|_| CommunityError::Integrity("Steam 市场成交历史返回非 JSON".into()))?;
    parse_myhistory_sales_page_with_boundary(&data, steam_id)
}

/// Reads the most recent page of market history to authoritatively verify instant-fill sales
/// and sync natural sales into `market_sales`.
/// Uses Valve's SSR `routeData` endpoint (`/market/history`) on live Steam (since legacy
/// `/market/myhistory/` now returns HTTP 404), while preserving legacy loopback compatibility.
pub async fn read_recent_market_sales(
    steam_id: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<Vec<SteamMarketSoldRecord>> {
    Ok(read_recent_market_sales_page(
        steam_id,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await?
    .sales)
}

/// Queries `/market/priceoverview/?appid=5045040&currency=<cur>&market_hash_name=<hash>`
/// strictly over `AccountHttpClient` + `ProxySpec` + `SteamRequestGate` (never system proxy).
#[allow(clippy::too_many_arguments)]
pub async fn read_price_overview(
    steam_id: &str,
    currency: i64,
    market_hash_name: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<PriceOverviewQuote> {
    let session_kind = if base_origin_override.is_some() {
        CommunitySessionKind::Fixture
    } else {
        CommunitySessionKind::Live
    };
    read_price_overview_for_app_with_session(
        session_kind,
        crate::A3_STEAM_APP_ID,
        steam_id,
        currency,
        market_hash_name,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
    )
    .await
}

/// App-scoped variant of [`read_price_overview`] supporting any allowlisted SteamHub AppID
/// (e.g. A3 `5045040`, BoS `5367810`) and explicit [`CommunitySessionKind`].
#[allow(clippy::too_many_arguments)]
pub async fn read_price_overview_for_app_with_session(
    session_kind: CommunitySessionKind,
    app_id: u32,
    steam_id: &str,
    currency: i64,
    market_hash_name: &str,
    cookies_header: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    base_origin_override: Option<&str>,
) -> CommunityResult<PriceOverviewQuote> {
    let cur = crate::listing::currency_id(currency)
        .ok_or_else(|| CommunityError::InvalidPath("invalid currency for priceoverview".into()))?;
    let path = build_price_overview_path_for_app(app_id, cur, market_hash_name)?;
    let reply = community_get_with_session(
        session_kind,
        steam_id,
        &path,
        cookies_header,
        proxy,
        gate,
        base_origin_override,
        false,
    )
    .await?;
    if reply.status != 200 {
        return Err(CommunityError::HttpStatus {
            status: reply.status,
            detail: "Steam 市场查价（priceoverview）失败".into(),
        });
    }
    let data: Value = serde_json::from_str(&reply.body)
        .map_err(|_| CommunityError::Integrity("Steam priceoverview 返回非 JSON".into()))?;
    let success_ok = data.get("success") == Some(&Value::Bool(true))
        || data.get("success").and_then(val_i64) == Some(1);
    if !success_ok {
        return Err(CommunityError::Integrity(
            "Steam priceoverview 返回 success=false".into(),
        ));
    }
    let lowest_price_minor = data
        .get("lowest_price")
        .and_then(Value::as_str)
        .and_then(parse_steam_display_price_minor);
    let median_price_minor = data
        .get("median_price")
        .and_then(Value::as_str)
        .and_then(parse_steam_display_price_minor);
    let volume = data
        .get("volume")
        .and_then(Value::as_str)
        .and_then(parse_steam_volume);

    Ok(PriceOverviewQuote {
        market_hash_name: market_hash_name.trim().to_string(),
        currency: cur,
        lowest_price_minor,
        median_price_minor,
        volume,
        fetched_at_ms: chrono::Utc::now().timestamp_millis(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const TEST_SID: &str = "76561190000088001";

    #[test]
    fn readonly_path_allowlist_permits_a3_reads_and_blocks_writes() {
        validate_readonly_community_path(&format!("/profiles/{TEST_SID}/inventory/"), TEST_SID)
            .unwrap();
        validate_readonly_community_path(
            &format!("/inventory/{TEST_SID}/5045040/2?l=english&count=2000"),
            TEST_SID,
        )
        .unwrap();
        validate_readonly_community_path(
            &format!("/inventory/{TEST_SID}/5045040/2?l=english&count=2000&start_assetid=991"),
            TEST_SID,
        )
        .unwrap();
        validate_readonly_community_path(
            "/market/mylistings/?start=0&count=100&norender=1",
            TEST_SID,
        )
        .unwrap();
        let po = build_price_overview_path(23, "Traymon Golden Box").unwrap();
        validate_readonly_community_path(&po, TEST_SID).unwrap();

        for forbidden in [
            "/market/sellitem/",
            "/market/removelisting/12345",
            "/market/search/render/?appid=5045040",
            "/market/priceoverview/?appid=3678970&currency=23&market_hash_name=Foo",
            "/market/priceoverview/?appid=5045040&currency=999&market_hash_name=Foo",
            "/mobileconf/getlist?p=android:1",
            "/mobileconf/ajaxop?op=allow",
            "/inventory/76561190000088002/5045040/2?l=english&count=2000",
            "/profiles/76561190000088001/inventory/../sellitem/",
        ] {
            assert!(
                validate_readonly_community_path(forbidden, TEST_SID).is_err(),
                "must reject {forbidden}"
            );
        }
    }

    #[test]
    fn parses_steam_display_prices_across_currencies() {
        assert_eq!(parse_steam_display_price_minor("¥ 1.25"), Some(125));
        assert_eq!(parse_steam_display_price_minor("$1,234.50"), Some(123_450));
        assert_eq!(parse_steam_display_price_minor("1,25€"), Some(125));
        assert_eq!(parse_steam_display_price_minor("1 234,50€"), Some(123_450));
        assert_eq!(
            parse_steam_display_price_minor("1\u{00a0}234,50€"),
            Some(123_450)
        );
        assert_eq!(
            parse_steam_display_price_minor("CHF 1'250.00"),
            Some(125_000)
        );
        assert_eq!(
            parse_steam_display_price_minor("4 500,00 pуб."),
            Some(450_000)
        );
        assert_eq!(parse_steam_display_price_minor("¥ 500"), Some(50_000));
        assert_eq!(parse_steam_display_price_minor("0.03"), Some(3));
        // Fail-closed on negative, empty, invalid thousands grouping, or trailing numbers
        assert_eq!(parse_steam_display_price_minor("-1.00"), None);
        assert_eq!(parse_steam_display_price_minor(""), None);
        assert_eq!(parse_steam_display_price_minor("100 20"), None);
        assert_eq!(parse_steam_display_price_minor("$1.00 / $2.00"), None);
        assert_eq!(parse_steam_display_price_minor("1 23 456"), None);
    }

    #[test]
    fn parses_wallet_and_app_context_html_and_rejects_identity_mismatch() {
        let html = format!(
            r#"
            <script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee_percent":"0.05","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_balance":"12345"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"name":"Traymon World","market_pubfee_rate":"0.10"}}}};
            </script>
            "#
        );
        let wallet = parse_wallet_and_app_context(&html, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(wallet.currency, Some(23));
        assert_eq!(wallet.balance_fen, Some(12345));
        assert_eq!(wallet.steam_fee_percent, Some(0.05));
        assert_eq!(wallet.publisher_fee_percent, Some(0.10));
        assert!(wallet.app_publisher_rate_verified);
        assert!(!wallet.market_blocked);

        assert!(matches!(
            parse_wallet_and_app_context(&html, "76561190000088002", 1_795_000_000_000),
            Err(CommunityError::SessionInvalid(_))
        ));

        // Live Valve schema: AppID 5045040 context present without per-app override uses verified default rate.
        let live_valve_html = format!(
            r#"
            <script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":8,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":200,"wallet_currency_increment":100,"wallet_trade_max_balance":27000000,"wallet_balance":"3098"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"name":"Traymon World: Taskbar Monster RPG","asset_count":2}}}};
            </script>
            "#
        );
        let live_wallet =
            parse_wallet_and_app_context(&live_valve_html, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(live_wallet.publisher_fee_percent, Some(0.10));
        assert!(live_wallet.app_publisher_rate_verified);

        // Fail-closed: if AppID 5045040 is absent from g_rgAppContextData, do NOT mark app rate verified.
        let other_app_html = format!(
            r#"
            <script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":8,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":200,"wallet_currency_increment":100,"wallet_trade_max_balance":27000000,"wallet_balance":"3098"}};
            var g_rgAppContextData = {{"730":{{"appid":730,"name":"Counter-Strike 2"}}}};
            </script>
            "#
        );
        let other_wallet =
            parse_wallet_and_app_context(&other_app_html, TEST_SID, 1_795_000_000_000).unwrap();
        assert!(!other_wallet.app_publisher_rate_verified);
        assert_eq!(wallet.delayed_balance_minor, None);
        assert_eq!(live_wallet.delayed_balance_minor, None);
    }

    #[test]
    fn parses_wallet_delayed_balance_variants_without_blocking() {
        // 1. wallet_delayed_balance as string (JPY pending funds, e.g. fx2398396)
        let html_delayed = format!(
            r#"<script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":8,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":200,"wallet_currency_increment":100,"wallet_trade_max_balance":27000000,"wallet_balance":"3098","wallet_delayed_balance":"136907"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"name":"Traymon World"}}}};
            </script>"#
        );
        let w = parse_wallet_and_app_context(&html_delayed, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(w.currency, Some(8));
        assert_eq!(w.balance_minor, Some(3098));
        assert_eq!(w.delayed_balance_minor, Some(136907));
        assert!(!w.market_blocked);

        // 2. wallet_delayed_balance_cents takes precedence over wallet_delayed_balance
        let html_cents = format!(
            r#"<script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_balance_cents":500,"wallet_delayed_balance_cents":2450,"wallet_delayed_balance":"999"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};
            </script>"#
        );
        let w_cents =
            parse_wallet_and_app_context(&html_cents, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(w_cents.delayed_balance_minor, Some(2450));

        // 3. Explicit zero clears delayed balance to Some(0); malformed/negative degrades to None without blocking
        let html_zero = format!(
            r#"<script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_balance":"500","wallet_delayed_balance":"0"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};
            </script>"#
        );
        let w_zero = parse_wallet_and_app_context(&html_zero, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(w_zero.delayed_balance_minor, Some(0));
        assert!(!w_zero.market_blocked);

        let html_bad = format!(
            r#"<script>
            var g_steamID = "{TEST_SID}";
            var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_balance":"500","wallet_delayed_balance":"not-a-num"}};
            var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};
            </script>"#
        );
        let w_bad = parse_wallet_and_app_context(&html_bad, TEST_SID, 1_795_000_000_000).unwrap();
        assert_eq!(w_bad.delayed_balance_minor, None);
        assert!(!w_bad.market_blocked);
    }

    #[tokio::test]
    async fn gate_enforces_throttling_and_429_cooldown() {
        let gate = SteamRequestGate::new(50, 50, 100, 10);
        gate.acquire(TEST_SID, false).await.unwrap();
        // Immediate second acquire must exceed max_wait_ms (10ms) and return GateTimeout
        let err = gate.acquire(TEST_SID, false).await.unwrap_err();
        assert!(matches!(err, CommunityError::GateTimeout { .. }));

        // 429 penalty triggers GateThrottled immediately
        let applied = gate.penalize(Some(60_000));
        assert!(applied >= 59_000);
        let err2 = gate.acquire(TEST_SID, false).await.unwrap_err();
        assert!(matches!(err2, CommunityError::GateThrottled { .. }));
        let snap = gate.snapshot();
        assert!(snap.throttled);
        assert_eq!(snap.cooldowns, 1);
    }

    async fn spawn_mock_community_server(
        routes: HashMap<String, (u16, String, Option<String>)>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = Arc::new(routes);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_string();
                    let (status, body, retry_after) = routes
                        .get(&path)
                        .cloned()
                        .unwrap_or((404, "not found".into(), None));
                    let extra = retry_after
                        .map(|ra| format!("Retry-After: {ra}\r\n"))
                        .unwrap_or_default();
                    let resp = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn read_wallet_inventory_listings_priceoverview_and_429_over_loopback() {
        let mut routes = HashMap::new();
        routes.insert(
            format!("/profiles/{TEST_SID}/inventory/"),
            (
                200,
                format!(
                    r#"<script>g_steamID = "{TEST_SID}"; g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee_percent":"0.05","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_balance":"500"}}; g_rgAppContextData = {{"5045040":{{"market_pubfee_rate":"0.10"}}}};</script>"#
                ),
                None,
            ),
        );
        routes.insert(
            format!("/inventory/{TEST_SID}/5045040/2?l=english&count=2000"),
            (
                200,
                json!({
                    "success": 1,
                    "total_inventory_count": 1,
                    "more_items": 0,
                    "assets": [{"appid": 5045040, "contextid": "2", "assetid": "1001", "classid": "501", "instanceid": "0", "amount": "1"}],
                    "descriptions": [{"classid": "501", "instanceid": "0", "name": "Traymon Golden Box", "market_hash_name": "Traymon Golden Box", "tradable": 1, "marketable": 1}]
                })
                .to_string(),
                None,
            ),
        );
        routes.insert(
            "/market/mylistings/?start=0&count=100&norender=1".into(),
            (
                200,
                json!({
                    "success": true,
                    "pagesize": 100,
                    "total_count": 1,
                    "listings": [{
                        "listingid": "777001",
                        "steamid_lister": TEST_SID,
                        "price": 270,
                        "fee": 40,
                        "currencyid": 2023,
                        "time_created": 1795438000,
                        "original_amount": "1",
                        "asset": {
                            "appid": 5045040,
                            "contextid": "2",
                            "id": "1001",
                            "classid": "501",
                            "instanceid": "0",
                            "amount": "1",
                            "name": "Traymon Golden Box",
                            "market_hash_name": "Traymon Golden Box"
                        }
                    }]
                })
                .to_string(),
                None,
            ),
        );
        let po_path = build_price_overview_path(23, "Traymon Golden Box").unwrap();
        routes.insert(
            po_path,
            (
                200,
                json!({
                    "success": true,
                    "lowest_price": "¥ 3.50",
                    "median_price": "¥ 3.80",
                    "volume": "1,234"
                })
                .to_string(),
                None,
            ),
        );

        let origin = spawn_mock_community_server(routes).await;
        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let cookies = format!("sessionid=abc123456789; steamLoginSecure={TEST_SID}%7C%7Ctok");

        let wallet = read_wallet_profile(TEST_SID, &cookies, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        assert_eq!(wallet.currency, Some(23));
        assert!(wallet.app_publisher_rate_verified);

        let inv = read_inventory(TEST_SID, &cookies, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        assert!(inv.complete);
        assert_eq!(inv.assets.len(), 1);
        assert_eq!(inv.assets[0].hash, "Traymon Golden Box");

        let lst = read_listings(TEST_SID, &cookies, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        assert!(lst.complete);
        assert_eq!(lst.listings[0].listing_id, "777001");

        let po = read_price_overview(
            TEST_SID,
            23,
            "Traymon Golden Box",
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(po.lowest_price_minor, Some(350));
        assert_eq!(po.median_price_minor, Some(380));
        assert_eq!(po.volume, Some(1234));

        // 429 penalizes gate
        let mut routes_429 = HashMap::new();
        routes_429.insert(
            "/market/mylistings/?start=0&count=100&norender=1".into(),
            (429, "rate limited".into(), Some("120".into())),
        );
        let origin_429 = spawn_mock_community_server(routes_429).await;
        let err = read_listings(
            TEST_SID,
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin_429),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CommunityError::Throttled { retry_after_ms } if retry_after_ms >= 119_000));
        assert!(gate.snapshot().throttled);
    }

    #[tokio::test]
    async fn ssr_route_data_parses_active_listings_and_sold_history_on_404_fallback() {
        let active_qd = json!({
            "queries": [
                {
                    "queryKey": ["listings", {"bGetAllData": true, "category": "active"}],
                    "state": {
                        "data": {
                            "pages": [{
                                "eresult": 1,
                                "cTotalListings": 1,
                                "more": false,
                                "listings": [{
                                    "listing": {
                                        "listingid": "5697681618740253680",
                                        "time_created": 1796276521,
                                        "steamid_lister": TEST_SID,
                                        "price": "200",
                                        "fee": "400",
                                        "currencyid": "2008",
                                        "asset": {
                                            "appid": 5045040,
                                            "contextid": "2",
                                            "id": "506254253836735013",
                                            "classid": "9251237005",
                                            "instanceid": "0",
                                            "amount": "1"
                                        }
                                    },
                                    "description": {
                                        "appid": 5045040,
                                        "classid": "9251237005",
                                        "instanceid": "0",
                                        "name": "Mythic Egg",
                                        "market_hash_name": "Mythic Egg"
                                    }
                                }]
                            }]
                        }
                    }
                },
                {
                    "queryKey": ["listings", {"bGetAllData": true, "category": "pendingconfirmation"}],
                    "state": {
                        "data": {
                            "pages": [{
                                "eresult": 1,
                                "cTotalListings": 1,
                                "more": false,
                                "listings": [{
                                    "listing": {
                                        "listingid": "5697681618740253699",
                                        "time_created": 1796276599,
                                        "steamid_lister": TEST_SID,
                                        "price": "300",
                                        "steam_fee": "15",
                                        "publisher_fee": "30",
                                        "currencyid": "2008",
                                        "asset": {
                                            "appid": 5045040,
                                            "contextid": "2",
                                            "id": "506254253836735099",
                                            "amount": "1"
                                        }
                                    },
                                    "description": {
                                        "appid": 5045040,
                                        "market_hash_name": "Legendary Egg"
                                    }
                                }]
                            }]
                        }
                    }
                }
            ]
        });
        let activelistings_ndjson = format!(
            "{}\n{}\n{}\n",
            json!({"queryData": active_qd.to_string()}),
            json!({"steamid": TEST_SID}),
            json!({"eresult": 1})
        );

        let history_qd = json!({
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
                                    "time_event": 1796297817043i64,
                                    "listing": {
                                        "listingid": "7711601730474350684",
                                        "asset": {
                                            "appid": 5045040,
                                            "contextid": "2",
                                            "id": "506254253836924257",
                                            "amount": "0",
                                            "original_amount": "1"
                                        }
                                    },
                                    "description": {
                                        "appid": 5045040,
                                        "market_hash_name": "Mythic Egg"
                                    },
                                    "purchase": {
                                        "received_amount": "312",
                                        "received_currencyid": "2008"
                                    }
                                },
                                {
                                    "event_type": 4,
                                    "time_event": 1796297817099i64,
                                    "listing": {
                                        "listingid": "7711601730474350685",
                                        "asset": {
                                            "appid": 5045040,
                                            "contextid": "2",
                                            "id": "506254253836924258",
                                            "original_amount": "1"
                                        }
                                    },
                                    "description": {
                                        "appid": 5045040,
                                        "market_hash_name": "Mythic Egg"
                                    },
                                    "purchase": {
                                        "paid_amount": "350",
                                        "currencyid": "2008"
                                    }
                                }
                            ]
                        }]
                    }
                }
            }]
        });
        let history_ndjson = format!(
            "{}\n{}\n{}\n",
            json!({"queryData": history_qd.to_string()}),
            json!({"steamid": TEST_SID}),
            json!({"eresult": 1})
        );

        let mut routes = HashMap::new();
        routes.insert(
            "/market/mylistings/?start=0&count=100&norender=1".into(),
            (404, "not found".into(), None),
        );
        routes.insert(
            "/market/activelistings".into(),
            (200, activelistings_ndjson, None),
        );
        routes.insert(
            "/market/myhistory/?start=0&count=100&norender=1".into(),
            (404, "not found".into(), None),
        );
        routes.insert("/market/history".into(), (200, history_ndjson, None));

        let origin = spawn_mock_community_server(routes).await;
        let gate = SteamRequestGate::new(0, 0, 0, 5000);
        let cookies = format!("sessionid=abc123; steamLoginSecure={TEST_SID}%7C%7Ctok");

        let lst = read_listings(TEST_SID, &cookies, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        assert!(lst.complete);
        assert_eq!(lst.listings.len(), 2);
        assert_eq!(lst.listings[0].listing_id, "5697681618740253680");
        assert_eq!(lst.listings[0].state, "listed");
        assert_eq!(lst.listings[0].seller_fen, 200);
        assert_eq!(lst.listings[0].fee_fen, 400);
        assert_eq!(lst.listings[0].currency, 2008);
        assert_eq!(lst.listings[1].listing_id, "5697681618740253699");
        assert_eq!(lst.listings[1].state, "confirmation");
        assert_eq!(lst.listings[1].fee_fen, 45);

        let sales = read_recent_market_sales(
            TEST_SID,
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await
        .unwrap();
        assert_eq!(sales.len(), 1);
        assert_eq!(sales[0].listing_id, "7711601730474350684");
        assert_eq!(sales[0].asset_id, "506254253836924257");
        assert_eq!(sales[0].hash, "Mythic Egg");
        assert_eq!(sales[0].currency, 8);
        assert_eq!(sales[0].seller_fen, 312);
        assert_eq!(sales[0].sold_at_ms, 1796297817043);
        assert_eq!(sales[0].purchase_id, "ssr:7711601730474350684:1796297817043");
    }

    #[tokio::test]
    async fn per_exit_429_penalizes_offending_exit_without_freezing_other_exits_for_15m() {
        let gate = SteamRequestGate::new(0, 0, 0, 20_000);
        let applied = gate.penalize_for_exit(Some("http://127.0.0.1:40001"), Some(600_000));
        assert!(applied >= 599_000);
        // Same offending exit is immediately rejected by GateThrottled (> max_wait_ms 20s).
        let err = gate
            .acquire_for_exit(TEST_SID, Some("http://127.0.0.1:40001"), false)
            .await
            .unwrap_err();
        assert!(matches!(err, CommunityError::GateThrottled { retry_after_ms } if retry_after_ms > 500_000));
        // Global damper is capped at SOFT_GLOBAL_429_DAMPER_MS (15s), not 600s!
        let snap = gate.snapshot();
        assert!(snap.cooldown_ms <= SOFT_GLOBAL_429_DAMPER_MS);
    }

    #[tokio::test]
    async fn ssr_route_data_paginates_active_and_merges_home_pending_categories() {
        assert!(validate_readonly_community_path("/market/", TEST_SID).is_ok());
        assert!(validate_readonly_community_path("/market/activelistings?p=2", TEST_SID).is_ok());
        assert!(validate_readonly_community_path("/market/buyorders?p=3", TEST_SID).is_ok());
        assert!(validate_readonly_community_path("/market/activelistings?p=0", TEST_SID).is_err());

        let mk_item = |lid: &str, aid: &str, hash: &str| {
            json!({
                "listing": {
                    "listingid": lid,
                    "price": "120",
                    "steam_fee": "6",
                    "publisher_fee": "12",
                    "currencyid": "2001",
                    "time_created": 1796680000i64,
                    "asset": {
                        "appid": 5045040,
                        "contextid": "2",
                        "id": aid,
                        "classid": "101",
                        "instanceid": "0",
                        "amount": "1"
                    }
                },
                "description": {
                    "appid": 5045040,
                    "market_hash_name": hash,
                    "market_name": hash
                }
            })
        };
        let active_1 = mk_item("8811000001", "990001", "Mythic Egg");
        let active_2 = mk_item("8811000002", "990002", "Legendary Egg");
        let pending_1 = mk_item("8811000003", "990003", "Bread King");

        let mk_ndjson = |qd: Value| {
            format!(
                "{}\n{}\n",
                json!({"queryData": qd.to_string()}),
                json!({"steamid": TEST_SID})
            )
        };
        let active_p1 = mk_ndjson(json!({
            "queries": [{
                "queryKey": ["listings", { "category": "active", "bGetAllData": true }, 0, 50],
                "state": { "data": { "eResult": 1, "cTotal": 2, "rgItems": [active_1.clone()] } }
            }]
        }));
        let active_p2 = mk_ndjson(json!({
            "queries": [{
                "queryKey": ["listings", { "category": "active", "bGetAllData": true }, 1, 50],
                "state": { "data": { "eResult": 1, "cTotal": 2, "rgItems": [active_2] } }
            }]
        }));
        let home_rd = mk_ndjson(json!({
            "queries": [
                {
                    "queryKey": ["listings", { "category": "active", "bGetAllData": true }, 0, 10],
                    "state": { "data": { "eResult": 1, "cTotal": 2, "rgItems": [active_1.clone()] } }
                },
                {
                    "queryKey": ["listings", { "category": "onhold", "bGetAllData": true }, 0, 50],
                    "state": { "data": { "eResult": 1, "cTotal": 0, "rgItems": [] } }
                },
                {
                    "queryKey": ["listings", { "category": "pendingconfirmation", "bGetAllData": true }, 0, 50],
                    "state": { "data": { "eResult": 1, "cTotal": 1, "rgItems": [pending_1] } }
                }
            ]
        }));

        let mut routes = HashMap::new();
        routes.insert(
            "/market/mylistings/?start=0&count=100&norender=1".into(),
            (404, "not found".into(), None),
        );
        routes.insert("/market/activelistings".into(), (200, active_p1, None));
        routes.insert("/market/activelistings?p=2".into(), (200, active_p2, None));
        routes.insert("/market/".into(), (200, home_rd, None));

        let origin = spawn_mock_community_server(routes).await;
        let gate = SteamRequestGate::new(0, 0, 0, 5000);
        let cookies = format!("sessionid=abc123; steamLoginSecure={TEST_SID}%7C%7Ctok");

        let lst = read_listings(TEST_SID, &cookies, &ProxySpec::Direct, &gate, Some(&origin))
            .await
            .unwrap();
        assert!(lst.complete);
        assert_eq!(lst.pages, 3);
        assert_eq!(lst.listings.len(), 3);
        assert_eq!(lst.listings[0].listing_id, "8811000001");
        assert_eq!(lst.listings[0].state, "listed");
        assert_eq!(lst.listings[1].listing_id, "8811000002");
        assert_eq!(lst.listings[1].state, "listed");
        assert_eq!(lst.listings[2].listing_id, "8811000003");
        assert_eq!(lst.listings[2].state, "confirmation");

        // Verify strict safety guards: cookie owner mismatch and missing `cTotal`/`rgItems` reject fail-closed.
        let wrong_cookie = "sessionid=abc123; steamLoginSecure=76561190000099999%7C%7Ctok";
        assert!(matches!(
            read_listings(TEST_SID, wrong_cookie, &ProxySpec::Direct, &gate, Some(&origin)).await,
            Err(CommunityError::SessionInvalid(_))
        ));
        let broken_ndjson = mk_ndjson(json!({
            "queries": [{
                "queryKey": ["listings", { "category": "active", "bGetAllData": true }, 0, 50],
                "state": { "data": { "eResult": 1 } }
            }]
        }));
        assert!(matches!(
            parse_ssr_listings_from_route_data(&broken_ndjson, TEST_SID),
            Err(CommunityError::Integrity(_))
        ));
    }

    #[test]
    fn live_cookie_origin_guard_enforces_approved_steam_origin_and_blocks_live_jwt_on_loopback() {
        let live_jwt_cookie =
            format!("sessionid=abc123; steamLoginSecure={TEST_SID}%7C%7CeyJhbGciOiJFZERTQSJ9.eyJzdWIiOiIxIn0.sig");
        let fixture_cookie = format!("sessionid=abc123; steamLoginSecure={TEST_SID}%7C%7Cfixtok");

        // Live session allowed ONLY on https://steamcommunity.com.
        let (origin, allow_lb) =
            validate_session_origin_guard(CommunitySessionKind::Live, None, &live_jwt_cookie)
                .unwrap();
        assert_eq!(origin, STEAM_COMMUNITY_ORIGIN);
        assert!(!allow_lb);

        // Live session MUST reject loopback and arbitrary origins!
        assert!(matches!(
            validate_session_origin_guard(
                CommunitySessionKind::Live,
                Some("http://127.0.0.1:18081"),
                &live_jwt_cookie
            ),
            Err(CommunityError::SessionInvalid(_))
        ));
        assert!(matches!(
            validate_session_origin_guard(
                CommunitySessionKind::Live,
                Some("https://evil.steamcommunity.com.attacker.test"),
                &live_jwt_cookie
            ),
            Err(CommunityError::SessionInvalid(_))
        ));

        // Fixture session allowed on loopback with synthetic token, rejected on live Steam or with live JWT.
        let (lb_origin, lb_flag) = validate_session_origin_guard(
            CommunitySessionKind::Fixture,
            Some("http://127.0.0.1:18081"),
            &fixture_cookie,
        )
        .unwrap();
        assert_eq!(lb_origin, "http://127.0.0.1:18081");
        assert!(lb_flag);

        assert!(matches!(
            validate_session_origin_guard(CommunitySessionKind::Fixture, None, &fixture_cookie),
            Err(CommunityError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_session_origin_guard(
                CommunitySessionKind::Fixture,
                Some("http://127.0.0.1:18081"),
                &live_jwt_cookie
            ),
            Err(CommunityError::SessionInvalid(_))
        ));
    }

    #[test]
    fn sales_sync_pagination_boundary_reports_truncation_honestly() {
        // Legacy myhistory: only 1 A3 sale (< 100!) but total_count=500 -> MUST be truncated!
        let truncated_legacy = json!({
            "success": true,
            "start": 0,
            "pagesize": 100,
            "total_count": 500,
            "events": [
                { "listingid": "1001", "purchaseid": "2001", "event_type": 3, "time_event": 1765000100 },
                { "listingid": "9999", "purchaseid": "9998", "event_type": 4, "time_event": 1765000000 }
            ],
            "listings": {
                "1001": {
                    "listingid": "1001",
                    "steamid_lister": TEST_SID,
                    "currencyid": 2023,
                    "price": 100,
                    "fee": 15,
                    "asset": { "appid": 5045040, "contextid": "2", "id": "5001", "amount": "1", "market_hash_name": "Mythic Egg" }
                }
            },
            "purchases": {
                "1001_2001": {
                    "listingid": "1001",
                    "purchaseid": "2001",
                    "steamid_purchaser": "76561190000099999",
                    "time_sold": 1765000100,
                    "received_amount": 100,
                    "received_currencyid": 2023,
                    "currencyid": 2023,
                    "paid_amount": 100,
                    "paid_fee": 15
                }
            }
        });
        let page = parse_myhistory_sales_page_with_boundary(&truncated_legacy, TEST_SID).unwrap();
        assert_eq!(page.sales.len(), 1);
        assert_eq!(page.raw_events_seen, 2);
        assert_eq!(page.total_count, Some(500));
        assert!(!page.reached_history_end);
        assert!(page.truncated);
        assert_eq!(page.oldest_observed_event_ms, Some(1_765_000_000_000));

        // Legacy myhistory: start + events >= total_count -> reached_history_end=true!
        let mut complete_legacy = truncated_legacy.clone();
        complete_legacy["total_count"] = json!(2);
        let complete_page =
            parse_myhistory_sales_page_with_boundary(&complete_legacy, TEST_SID).unwrap();
        assert!(complete_page.reached_history_end);
        assert!(!complete_page.truncated);

        // SSR routeData without pagination flags -> fail-closed truncated=true!
        let mk_ssr = |page_obj: Value| -> String {
            let qd = serde_json::to_string(&json!({
                "queries": [{
                    "queryKey": ["history"],
                    "state": { "data": { "pages": [page_obj] } }
                }]
            }))
            .unwrap();
            format!(
                "{}\n{}\n",
                json!({ "steamid": TEST_SID, "eresult": 1 }),
                json!({ "queryData": qd })
            )
        };
        let ssr_no_paging = mk_ssr(json!({
            "eResult": 1,
            "events": [
                { "event_type": 4, "time_event": 1765000000000i64 }
            ]
        }));
        let ssr_p1 =
            parse_ssr_history_sales_page_from_route_data(&ssr_no_paging, TEST_SID).unwrap();
        assert!(ssr_p1.sales.is_empty());
        assert!(!ssr_p1.reached_history_end);
        assert!(ssr_p1.truncated);
        assert_eq!(ssr_p1.oldest_observed_event_ms, Some(1_765_000_000_000));

        // SSR routeData with explicit `more_items: false` -> reached_history_end=true!
        let ssr_end = mk_ssr(json!({
            "eResult": 1,
            "more_items": false,
            "events": [
                { "event_type": 4, "time_event": 1765000000000i64 }
            ]
        }));
        let ssr_p2 = parse_ssr_history_sales_page_from_route_data(&ssr_end, TEST_SID).unwrap();
        assert!(ssr_p2.reached_history_end);
        assert!(!ssr_p2.truncated);
    }

    #[test]
    fn parse_ssr_history_two_100_pages_total_300_is_truncated_not_complete() {
        let mk_events = |count: usize, base_ts: i64| -> Vec<Value> {
            (0..count)
                .map(|i| json!({ "event_type": 4, "time_event": base_ts + i as i64 }))
                .collect()
        };
        let mk_ssr_pages = |pages: Vec<Value>| -> String {
            let qd = serde_json::to_string(&json!({
                "queries": [{
                    "queryKey": ["history"],
                    "state": { "data": { "pages": pages } }
                }]
            }))
            .unwrap();
            format!(
                "{}\n{}\n",
                json!({ "steamid": TEST_SID, "eresult": 1 }),
                json!({ "queryData": qd })
            )
        };

        // 2x100 pages (offsets 0 and 100) cover ONLY [0, 200) out of total_count=300 -> MUST be truncated!
        let body_200_of_300 = mk_ssr_pages(vec![
            json!({ "eResult": 1, "start": 0, "total_count": 300, "events": mk_events(100, 1_765_000_000) }),
            json!({ "eResult": 1, "start": 100, "total_count": 300, "events": mk_events(100, 1_765_001_000) }),
        ]);
        let page_200 =
            parse_ssr_history_sales_page_from_route_data(&body_200_of_300, TEST_SID).unwrap();
        assert_eq!(page_200.raw_events_seen, 200);
        assert_eq!(page_200.total_count, Some(300));
        assert!(!page_200.reached_history_end, "2x100 pages must NOT satisfy total=300");
        assert!(page_200.truncated, "2x100 pages with total=300 must be truncated");

        // 3x100 contiguous pages (offsets 0, 100, 200) cover [0, 300) == total_count=300 -> complete!
        let body_300_of_300 = mk_ssr_pages(vec![
            json!({ "eResult": 1, "start": 0, "total_count": 300, "events": mk_events(100, 1_765_000_000) }),
            json!({ "eResult": 1, "start": 100, "total_count": 300, "events": mk_events(100, 1_765_001_000) }),
            json!({ "eResult": 1, "start": 200, "total_count": 300, "events": mk_events(100, 1_765_002_000) }),
        ]);
        let page_300 =
            parse_ssr_history_sales_page_from_route_data(&body_300_of_300, TEST_SID).unwrap();
        assert_eq!(page_300.raw_events_seen, 300);
        assert!(page_300.reached_history_end);
        assert!(!page_300.truncated);

        // Non-contiguous gap ([0, 50) + [100, 300)) MUST remain truncated even though last end is 300!
        let body_gap = mk_ssr_pages(vec![
            json!({ "eResult": 1, "start": 0, "total_count": 300, "events": mk_events(50, 1_765_000_000) }),
            json!({ "eResult": 1, "start": 100, "total_count": 300, "events": mk_events(200, 1_765_001_000) }),
        ]);
        let page_gap = parse_ssr_history_sales_page_from_route_data(&body_gap, TEST_SID).unwrap();
        assert!(!page_gap.reached_history_end);
        assert!(page_gap.truncated);
    }

    #[test]
    fn parse_ssr_history_records_incomplete_seller_sales_and_excludes_non_seller_or_other_app() {
        let qd = serde_json::to_string(&json!({
            "queries": [{
                "queryKey": ["history"],
                "state": {
                    "data": {
                        "pages": [{
                            "eResult": 1,
                            "more_items": false,
                            "events": [
                                // 1. Seller sale missing timestamp -> recorded in incomplete_seller_sales
                                {
                                    "event_type": 3,
                                    "time_event": 0,
                                    "listing": {
                                        "listingid": "71001",
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "81001", "amount": "1", "market_hash_name": "Mythic Egg" }
                                    },
                                    "purchase": { "purchaseid": "91001", "received_amount": 130, "received_currencyid": 2023 }
                                },
                                // 2. Seller sale with empty hash -> recorded in incomplete_seller_sales
                                {
                                    "event_type": 3,
                                    "time_event": 1765000200,
                                    "listing": {
                                        "listingid": "71002",
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "81002", "amount": "1", "market_hash_name": "" }
                                    },
                                    "purchase": { "purchaseid": "91002", "received_amount": 130, "received_currencyid": 2023 }
                                },
                                // 3. Buyer-side purchase (event_type == 4) -> excluded
                                {
                                    "event_type": 4,
                                    "time_event": 0,
                                    "listing": {
                                        "listingid": "71003",
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "81003", "amount": "1", "market_hash_name": "Mythic Egg" }
                                    },
                                    "purchase": { "purchaseid": "91003", "received_amount": 130, "received_currencyid": 2023 }
                                },
                                // 4. Different AppID (730) seller sale -> excluded
                                {
                                    "event_type": 3,
                                    "time_event": 0,
                                    "listing": {
                                        "listingid": "71004",
                                        "asset": { "appid": 730, "contextid": "2", "id": "81004", "amount": "1", "market_hash_name": "AK-47" }
                                    },
                                    "purchase": { "purchaseid": "91004", "received_amount": 130, "received_currencyid": 2023 }
                                },
                                // 5. Reversed seller sale -> excluded
                                {
                                    "event_type": 3,
                                    "time_event": 0,
                                    "listing": {
                                        "listingid": "71005",
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "81005", "amount": "1", "market_hash_name": "Mythic Egg" }
                                    },
                                    "purchase": { "purchaseid": "91005", "received_amount": 130, "received_currencyid": 2023, "funds_returned": true }
                                }
                            ]
                        }]
                    }
                }
            }]
        }))
        .unwrap();
        let body = format!(
            "{}\n{}\n",
            json!({ "steamid": TEST_SID, "eresult": 1 }),
            json!({ "queryData": qd })
        );
        let page = parse_ssr_history_sales_page_from_route_data(&body, TEST_SID).unwrap();
        assert!(page.sales.is_empty());
        assert!(page.reached_history_end);
        assert!(!page.truncated);
        assert_eq!(page.incomplete_seller_sales.len(), 2);
        assert_eq!(page.incomplete_seller_sales[0].listing_id.as_deref(), Some("71001"));
        assert_eq!(page.incomplete_seller_sales[0].sold_at_ms, None);
        assert_eq!(page.incomplete_seller_sales[1].listing_id.as_deref(), Some("71002"));
        assert_eq!(page.incomplete_seller_sales[1].market_hash_name, None);
    }

    #[test]
    fn legacy_myhistory_missing_seller_asset_id_does_not_substitute_purchase_asset_id() {
        let legacy = json!({
            "success": true,
            "start": 0,
            "pagesize": 100,
            "total_count": 1,
            "events": [
                { "listingid": "77001", "purchaseid": "88001", "event_type": 3, "time_event": 1765000100 }
            ],
            "listings": {
                "77001": {
                    "listingid": "77001",
                    "steamid_lister": TEST_SID,
                    "currencyid": 2023,
                    "price": 130,
                    "fee": 20,
                    "asset": { "appid": 5045040, "contextid": "2", "amount": "1", "market_hash_name": "Superior Noxrea" }
                }
            },
            "purchases": {
                "77001_88001": {
                    "listingid": "77001",
                    "purchaseid": "88001",
                    "steamid_purchaser": "76561190000099999",
                    "time_sold": 1765000100,
                    "received_amount": 130,
                    "received_currencyid": 2023,
                    "currencyid": 2023,
                    "paid_amount": 130,
                    "paid_fee": 20,
                    "asset": { "appid": 5045040, "contextid": "2", "id": "999999", "amount": "1" }
                }
            }
        });
        let page = parse_myhistory_sales_page_with_boundary(&legacy, TEST_SID).unwrap();
        assert!(
            page.sales.is_empty(),
            "missing seller listing asset_id must not fabricate a complete sold record using purchase.asset.id"
        );
        assert_eq!(page.incomplete_seller_sales.len(), 1);
        assert_eq!(
            page.incomplete_seller_sales[0].listing_id.as_deref(),
            Some("77001")
        );
        assert_eq!(
            page.incomplete_seller_sales[0].asset_id, None,
            "must leave asset_id None rather than substituting buyer purchase.asset.id"
        );
    }
}
