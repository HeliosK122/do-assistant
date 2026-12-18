//! Read-only Steam Community Market scanner for Traymon World (AppID 5045040).
//!
//! Uses Valve's 2026 SSR Query Action endpoint:
//! `GET {origin}/market/actions?q=Search&qp=[{"appid":5045040,"start":<start>,"count":<count>,"sort":2,"direction":2}]`
//!
//! Safety invariants:
//! - Anonymous read-only by default: attaches a `Cookie` header ONLY when `cookie_header` is
//!   explicitly provided; `MarketScanConfig` redacts `cookie_header` in `Debug` and zeroizes it on `Drop`.
//! - Strictly forbids HTTP 3xx redirects and caps response bodies at 4 MiB.
//! - Strict currency verification (fail-closed): derives `currency_id` from unambiguous price text
//!   symbols or explicit API currency fields; bare `¥` without `explicit_currency` and unknown
//!   prefixed `$` symbols are rejected (never guesses from CLI `--currency`).
//! - Multi-proxy rotation with per-proxy 429/transport/currency-mismatch cooldown and a strict
//!   per-page attempt bound (`<= proxies.len()`, each proxy tried at most once per page).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use a3_proxy::{parse_loopback_http_url, AccountHttpClient, ProxySpec};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use url::form_urlencoded;

use crate::community::{
    parse_retry_after_ms, parse_steam_display_price_minor, sanitize_proxy_error, val_i64,
    STEAM_COMMUNITY_ORIGIN,
};
use crate::listing::currency_id;
use crate::A3_STEAM_APP_ID;

pub const DEFAULT_SCAN_ORIGIN: &str = STEAM_COMMUNITY_ORIGIN;
pub const MIN_SCAN_PAGE_SIZE: u32 = 10;
pub const DEFAULT_SCAN_PAGE_SIZE: u32 = 100;
pub const MAX_SCAN_PAGE_SIZE: u32 = 100;
pub const MIN_SCAN_MAX_PAGES: u32 = 1;
pub const DEFAULT_SCAN_MAX_PAGES: u32 = 15;
pub const MAX_SCAN_MAX_PAGES: u32 = 50;
pub const DEFAULT_SCAN_PAGE_GAP_MS: u64 = 3_500;
pub const DEFAULT_SCAN_CURRENCY_ID: i64 = 1; // USD
pub const DEFAULT_SCAN_TIMEOUT_MS: u64 = 20_000;
pub const DEFAULT_PROXY_429_COOLDOWN_MS: i64 = 60_000;
pub const MAX_SCAN_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_FACETS_BODY_BYTES: usize = 512 * 1024;

const SCANNER_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

#[derive(Debug, Error)]
pub enum ScannerError {
    #[error("invalid market scan configuration: {0}")]
    InvalidConfig(String),
    #[error("market scan rate-limited (HTTP 429); retry after {retry_after_ms:?}ms")]
    RateLimited { retry_after_ms: Option<i64> },
    #[error("market scan rejected redirect response (HTTP {status})")]
    RedirectForbidden { status: u16 },
    #[error("market scan HTTP error ({status}): {detail}")]
    HttpStatus { status: u16, detail: String },
    #[error("market scan response exceeded {limit} bytes")]
    BodyTooLarge { limit: usize },
    #[error("market scan invalid response: {0}")]
    InvalidResponse(String),
    #[error("market scan transport error: {0}")]
    Transport(String),
}

pub type ScannerResult<T> = std::result::Result<T, ScannerError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketTag {
    pub category: String,
    pub internal_name: String,
    #[serde(default)]
    pub localized_tag_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketSearchItem {
    pub hash_name: String,
    pub currency_id: i64,
    pub lowest_minor: i64,
    pub sell_listings: u32,
    pub canonical_keys: Vec<String>,
    pub tags: Vec<MarketTag>,
    #[serde(default)]
    pub sampled_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketSearchPage {
    pub start: u32,
    pub count: u32,
    pub total_count: u32,
    pub raw_results_count: usize,
    pub items: Vec<MarketSearchItem>,
    pub skipped_unverified_currency: usize,
    pub skipped_invalid_price: usize,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketScanConfig {
    pub origin: String,
    pub appid: u32,
    pub page_size: u32,
    pub max_pages: u32,
    pub page_gap_ms: u64,
    pub default_currency: i64,
    pub timeout_ms: u64,
    pub proxy_cooldown_ms: i64,
    #[serde(default)]
    pub fetch_app_facets: Option<bool>,
    #[serde(skip)]
    pub cookie_header: Option<String>,
}

impl fmt::Debug for MarketScanConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MarketScanConfig")
            .field("origin", &self.origin)
            .field("appid", &self.appid)
            .field("page_size", &self.page_size)
            .field("max_pages", &self.max_pages)
            .field("page_gap_ms", &self.page_gap_ms)
            .field("default_currency", &self.default_currency)
            .field("timeout_ms", &self.timeout_ms)
            .field("proxy_cooldown_ms", &self.proxy_cooldown_ms)
            .field("fetch_app_facets", &self.fetch_app_facets)
            .field(
                "cookie_header",
                &self.cookie_header.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl Drop for MarketScanConfig {
    fn drop(&mut self) {
        if let Some(mut secret) = self.cookie_header.take() {
            // SAFETY: overwriting UTF-8 String bytes with 0x00 keeps valid UTF-8.
            let bytes = unsafe { secret.as_bytes_mut() };
            for b in bytes {
                unsafe { std::ptr::write_volatile(b, 0) };
            }
            secret.clear();
        }
    }
}

impl Default for MarketScanConfig {
    fn default() -> Self {
        Self {
            origin: DEFAULT_SCAN_ORIGIN.to_string(),
            appid: A3_STEAM_APP_ID,
            page_size: DEFAULT_SCAN_PAGE_SIZE,
            max_pages: DEFAULT_SCAN_MAX_PAGES,
            page_gap_ms: DEFAULT_SCAN_PAGE_GAP_MS,
            default_currency: DEFAULT_SCAN_CURRENCY_ID,
            timeout_ms: DEFAULT_SCAN_TIMEOUT_MS,
            proxy_cooldown_ms: DEFAULT_PROXY_429_COOLDOWN_MS,
            fetch_app_facets: None,
            cookie_header: None,
        }
    }
}

impl MarketScanConfig {
    pub fn should_fetch_app_facets(&self) -> bool {
        self.fetch_app_facets
            .unwrap_or_else(|| self.origin.trim().trim_end_matches('/') == STEAM_COMMUNITY_ORIGIN)
    }

    pub fn validate(&self) -> ScannerResult<()> {
        validate_scan_origin(&self.origin)?;
        if self.appid == 0 {
            return Err(ScannerError::InvalidConfig("appid must be non-zero".into()));
        }
        if !(MIN_SCAN_PAGE_SIZE..=MAX_SCAN_PAGE_SIZE).contains(&self.page_size) {
            return Err(ScannerError::InvalidConfig(format!(
                "page_size must be in {MIN_SCAN_PAGE_SIZE}..={MAX_SCAN_PAGE_SIZE}"
            )));
        }
        if !(MIN_SCAN_MAX_PAGES..=MAX_SCAN_MAX_PAGES).contains(&self.max_pages) {
            return Err(ScannerError::InvalidConfig(format!(
                "max_pages must be in {MIN_SCAN_MAX_PAGES}..={MAX_SCAN_MAX_PAGES}"
            )));
        }
        if currency_id(self.default_currency).is_none() {
            return Err(ScannerError::InvalidConfig(format!(
                "invalid default_currency: {}",
                self.default_currency
            )));
        }
        if self.timeout_ms == 0 {
            return Err(ScannerError::InvalidConfig(
                "timeout_ms must be positive".into(),
            ));
        }
        if self.proxy_cooldown_ms <= 0 {
            return Err(ScannerError::InvalidConfig(
                "proxy_cooldown_ms must be positive".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketScanReport {
    pub pages_scanned: u32,
    pub total_count: u32,
    pub items: Vec<MarketSearchItem>,
    pub throttled: bool,
    pub proxy_switches: u32,
    pub failed_proxies: u32,
    pub skipped_unverified_currency: usize,
    pub skipped_invalid_price: usize,
    pub currency_ids_seen: Vec<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

fn validate_scan_origin(origin: &str) -> ScannerResult<String> {
    let trimmed = origin.trim().trim_end_matches('/');
    if trimmed == STEAM_COMMUNITY_ORIGIN {
        return Ok(trimmed.to_string());
    }
    if let Some(parsed) = parse_loopback_http_url(trimmed) {
        if parsed.path() == "/" && parsed.query().is_none() && parsed.fragment().is_none() {
            return Ok(trimmed.to_string());
        }
    }
    Err(ScannerError::InvalidConfig(format!(
        "origin must be {STEAM_COMMUNITY_ORIGIN} or a literal loopback http://127.0.0.1[:port] / http://[::1][:port] origin"
    )))
}

fn strip_filter_prefix(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("f_")
        .or_else(|| trimmed.strip_prefix("F_"))
        .unwrap_or(trimmed)
        .trim();
    (!stripped.is_empty()).then_some(stripped)
}

fn set_unique_tag<T: PartialEq>(slot: &mut Option<T>, next: T) -> bool {
    match slot {
        Some(existing) if existing != &next => false,
        Some(_) => true,
        None => {
            *slot = Some(next);
            true
        }
    }
}

fn push_unique(out: &mut Vec<String>, key: String) {
    if !out.iter().any(|existing| existing == &key) {
        out.push(key);
    }
}

/// Derives Traymon World canonical valuation keys strictly from official Steam `appfacets/5045040` tags.
///
/// Fail-closed invariants:
/// - Returns an empty list when required tags are missing or unrecognized (never guesses from `hash_name`).
/// - Returns an empty list if any `tmw_filter_*` category appears with two conflicting values.
/// - Equipment requires all 4 exact tags (`slot + element + star + rarity`) and never emits
///   broad cross-element keys.
pub fn derive_canonical_keys_from_tags(_hash_name: &str, tags: &[MarketTag]) -> Vec<String> {
    let mut kind: Option<String> = None;
    let mut species: Option<String> = None;
    let mut rarity: Option<String> = None;
    let mut variant: Option<String> = None;
    let mut egg: Option<String> = None;
    let mut stars: Option<u32> = None;
    let mut slot: Option<String> = None;
    let mut element: Option<String> = None;
    let mut bread: Option<String> = None;

    for tag in tags {
        let category = tag.category.trim().to_ascii_lowercase();
        let Some(val) = strip_filter_prefix(&tag.internal_name) else {
            if category.starts_with("tmw_filter_") {
                return Vec::new();
            }
            continue;
        };
        let ok = match category.as_str() {
            "tmw_filter_kind" => set_unique_tag(&mut kind, val.to_ascii_lowercase()),
            "tmw_filter_species" => set_unique_tag(&mut species, val.to_ascii_uppercase()),
            "tmw_filter_rarity" => set_unique_tag(&mut rarity, val.to_ascii_lowercase()),
            "tmw_filter_variant" => set_unique_tag(&mut variant, val.to_ascii_lowercase()),
            "tmw_filter_egg" => set_unique_tag(&mut egg, val.to_ascii_uppercase()),
            "tmw_filter_stars" => match val.parse::<u32>() {
                Ok(n) if n >= 1 => set_unique_tag(&mut stars, n),
                _ => false,
            },
            "tmw_filter_slot" => set_unique_tag(&mut slot, val.to_ascii_lowercase()),
            "tmw_filter_element" => set_unique_tag(&mut element, val.to_ascii_lowercase()),
            "tmw_filter_bread" => set_unique_tag(&mut bread, val.to_ascii_uppercase()),
            _ => true,
        };
        if !ok {
            return Vec::new();
        }
    }

    let mut keys = Vec::new();
    match kind.as_deref() {
        Some("monster") => {
            if let (Some(sp), Some(rar)) = (species, rarity) {
                match variant {
                    Some(var) => {
                        push_unique(&mut keys, format!("monster:{sp}:{rar}:{var}"));
                        if var == "normal" {
                            push_unique(&mut keys, format!("monster:{sp}:{rar}"));
                        }
                    }
                    None => {
                        push_unique(&mut keys, format!("monster:{sp}:{rar}"));
                    }
                }
            }
        }
        Some("egg") => {
            if let Some(code) = egg {
                push_unique(&mut keys, format!("egg:{code}"));
            }
        }
        Some("equipment") => {
            if let (Some(sl), Some(el), Some(st), Some(rar)) = (slot, element, stars, rarity) {
                push_unique(&mut keys, format!("equipment:{sl}:{el}:star-{st}:{rar}"));
            }
        }
        Some("bread") => {
            if let Some(code) = bread {
                push_unique(&mut keys, format!("bread:{code}"));
            }
        }
        Some("arenakey") => {
            if let (Some(rar), Some(el)) = (rarity, element) {
                push_unique(&mut keys, format!("arenakey:{rar}:{el}"));
            }
        }
        _ => {}
    }

    keys
}

/// Official Steam `GET /market/appfacets/{appid}` dictionary used when Valve's 2026
/// `/market/actions?q=Search` payload omits `asset_description.tags`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MarketFacetDictionary {
    pub species_by_name: BTreeMap<String, String>,
    pub egg_by_name: BTreeMap<String, String>,
    pub bread_by_name: BTreeMap<String, String>,
    pub element_by_name: BTreeMap<String, String>,
    pub slot_by_name: BTreeMap<String, String>,
    pub stars_by_name: BTreeMap<String, u32>,
    pub rarity_by_name: BTreeMap<String, String>,
    pub variant_prefix_by_name: BTreeMap<String, String>,
}

/// Maps Traymon World's exact Steam Market `asset_description.name_color` hex codes to rarity.
pub fn rarity_from_name_color(hex: &str) -> Option<&'static str> {
    let clean = hex.trim().trim_start_matches('#').to_ascii_uppercase();
    match clean.as_str() {
        "F1F1F1" => Some("common"),
        "9DF373" => Some("uncommon"),
        "6ACAFC" => Some("rare"),
        "C2A7FF" => Some("epic"),
        "FFE6A7" => Some("legendary"),
        "FB6B99" => Some("mythic"),
        _ => None,
    }
}

fn arena_key_element_from_prefix(prefix_lower: &str) -> Option<&'static str> {
    match prefix_lower {
        "blaze" => Some("fire"),
        "tide" => Some("water"),
        "grove" => Some("nature"),
        "sunbeam" => Some("light"),
        "shadow" => Some("dark"),
        "phantom" => Some("spirit"),
        _ => None,
    }
}

/// Parses Valve's official `GET /market/appfacets/5045040` JSON into a [`MarketFacetDictionary`].
pub fn parse_app_facets_json(body: &str) -> ScannerResult<MarketFacetDictionary> {
    let root: Value = serde_json::from_str(body)
        .map_err(|e| ScannerError::InvalidResponse(format!("invalid appfacets JSON: {e}")))?;
    let facets = root
        .get("facets")
        .and_then(Value::as_object)
        .ok_or_else(|| ScannerError::InvalidResponse("missing 'facets' object".into()))?;

    let mut dict = MarketFacetDictionary::default();
    let read_tags = |category: &str| -> Vec<(String, String)> {
        let mut out = Vec::new();
        let Some(tags_obj) = facets
            .get(category)
            .and_then(|v| v.get("tags"))
            .and_then(Value::as_object)
        else {
            return out;
        };
        for (internal_key, entry) in tags_obj {
            let Some(code) = strip_filter_prefix(internal_key) else {
                continue;
            };
            let Some(loc) = entry
                .get("localized_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            out.push((code.to_string(), loc.to_string()));
        }
        out
    };

    for (code, loc) in read_tags("tmw_filter_species") {
        dict.species_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_uppercase());
    }
    for (code, loc) in read_tags("tmw_filter_egg") {
        dict.egg_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_uppercase());
    }
    for (code, loc) in read_tags("tmw_filter_bread") {
        dict.bread_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_uppercase());
    }
    for (code, loc) in read_tags("tmw_filter_element") {
        dict.element_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_lowercase());
    }
    for (code, loc) in read_tags("tmw_filter_slot") {
        dict.slot_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_lowercase());
    }
    for (code, loc) in read_tags("tmw_filter_stars") {
        if let Ok(n) = code.parse::<u32>() {
            if n >= 1 {
                dict.stars_by_name.insert(loc, n);
            }
        }
    }
    for (code, loc) in read_tags("tmw_filter_rarity") {
        dict.rarity_by_name
            .insert(loc.to_ascii_lowercase(), code.to_ascii_lowercase());
    }
    for (code, loc) in read_tags("tmw_filter_variant") {
        let norm_code = code.to_ascii_lowercase();
        if norm_code == "normal" {
            continue;
        }
        let leading = loc
            .split('(')
            .next()
            .unwrap_or(&loc)
            .trim()
            .to_ascii_lowercase();
        if !leading.is_empty() {
            dict.variant_prefix_by_name.insert(leading, norm_code);
        }
    }
    // Always recognize the 4 official Traymon World non-normal combat variants even if a variant
    // momentarily has 0 active listings in appfacets.
    for v in ["superior", "fierce", "sturdy", "clever"] {
        dict.variant_prefix_by_name
            .entry(v.to_string())
            .or_insert_with(|| v.to_string());
    }

    Ok(dict)
}

/// Derives Traymon World canonical valuation keys from `tags` when present, or deterministically
/// from Valve's official `appfacets/5045040` dictionary + `hash_name` + `name_color` when Valve's
/// 2026 `/market/actions?q=Search` payload returns `tags: []`.
///
/// Fail-closed invariants:
/// - Unrecognized items return an empty `Vec` (never guessed).
/// - Equipment charms in Steam Market share one bucket per `(slot, element, star)` across rarities,
///   so facet-derived charm keys emit `equipment:{slot}:{element}:star-{stars}`.
pub fn derive_canonical_keys_with_facets(
    hash_name: &str,
    name_color: Option<&str>,
    tags: &[MarketTag],
    facets: Option<&MarketFacetDictionary>,
) -> Vec<String> {
    if !tags.is_empty() {
        let from_tags = derive_canonical_keys_from_tags(hash_name, tags);
        if !from_tags.is_empty() {
            return from_tags;
        }
    }
    let trimmed = hash_name.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let Some(dict) = facets else {
        return Vec::new();
    };
    let lower = trimmed.to_ascii_lowercase();

    // 1. Eggs (e.g. "Mythic Egg" -> "egg:EGG-M")
    if let Some(code) = dict.egg_by_name.get(&lower) {
        return vec![format!("egg:{code}")];
    }

    // 2. Experience Breads (e.g. "Experience Bread (XL)" -> "bread:EXP-BREAD-XL")
    if let Some(code) = dict.bread_by_name.get(&lower) {
        return vec![format!("bread:{code}")];
    }

    // 3. Arena Keys (e.g. "Sunbeam Arena Key (Epic)" -> "arenakey:epic:light")
    if let Some(without_close) = trimmed.strip_suffix(')') {
        if let Some((prefix_part, rarity_part)) = without_close.rsplit_once(" Arena Key (") {
            let prefix_lower = prefix_part.trim().to_ascii_lowercase();
            let rarity_lower = rarity_part.trim().to_ascii_lowercase();
            if let (Some(elem), Some(rarity)) = (
                arena_key_element_from_prefix(&prefix_lower),
                dict.rarity_by_name.get(&rarity_lower),
            ) {
                return vec![format!("arenakey:{rarity}:{elem}")];
            }
        }

        // 4. Equipment Charms (e.g. "Fire Heart Charm (★★★★★★)" -> "equipment:body:fire:star-6")
        if let Some((left, stars_str)) = without_close.rsplit_once(" (") {
            if let Some(&stars) = dict.stars_by_name.get(stars_str.trim()) {
                if let Some((elem_word, slot_phrase)) = left.trim().split_once(' ') {
                    let elem_lower = elem_word.trim().to_ascii_lowercase();
                    let slot_lower = slot_phrase.trim().to_ascii_lowercase();
                    if let (Some(elem), Some(slot)) = (
                        dict.element_by_name.get(&elem_lower),
                        dict.slot_by_name.get(&slot_lower),
                    ) {
                        return vec![format!("equipment:{slot}:{elem}:star-{stars}")];
                    }
                }
            }
        }
    }

    // 5. Monsters: exact species name (normal) or "<Variant> <Species>" with verified name_color rarity.
    if let Some(rarity) = name_color.and_then(rarity_from_name_color) {
        if let Some(sp) = dict.species_by_name.get(&lower) {
            return vec![
                format!("monster:{sp}:{rarity}:normal"),
                format!("monster:{sp}:{rarity}"),
            ];
        }
        if let Some((prefix, rest)) = lower.split_once(' ') {
            if let (Some(variant), Some(sp)) = (
                dict.variant_prefix_by_name.get(prefix.trim()),
                dict.species_by_name.get(rest.trim()),
            ) {
                return vec![format!("monster:{sp}:{rarity}:{variant}")];
            }
        }
    }

    Vec::new()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CurrencyHint {
    Exact(i64),
    AmbiguousYen,
}

fn contains_bare_usd_dollar(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    for (idx, &ch) in chars.iter().enumerate() {
        if ch != '$' {
            continue;
        }
        let prev_is_letter = idx > 0 && chars[idx - 1].is_ascii_alphabetic();
        let next_is_letter = idx + 1 < chars.len() && chars[idx + 1].is_ascii_alphabetic();
        if !prev_is_letter && !next_is_letter {
            return true;
        }
    }
    false
}

fn contains_currency_prefix(upper: &str, token: &str) -> bool {
    let mut start = 0usize;
    while let Some(rel) = upper[start..].find(token) {
        let idx = start + rel;
        let prev_is_letter = upper[..idx]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphabetic());
        if !prev_is_letter {
            return true;
        }
        start = idx + 1;
    }
    false
}

fn classify_price_text_currency(text: &str) -> Option<CurrencyHint> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();

    // 1. Explicit multi-character prefixes first (boundary-checked so e.g. "ARS$" never matches "S$").
    if contains_currency_prefix(&upper, "US$") || contains_currency_prefix(&upper, "USD") {
        return Some(CurrencyHint::Exact(1)); // USD
    }
    if contains_currency_prefix(&upper, "CN¥")
        || contains_currency_prefix(&upper, "CN￥")
        || contains_currency_prefix(&upper, "RMB")
        || contains_currency_prefix(&upper, "CNY")
    {
        return Some(CurrencyHint::Exact(23)); // CNY
    }
    if contains_currency_prefix(&upper, "JP¥")
        || contains_currency_prefix(&upper, "JP￥")
        || contains_currency_prefix(&upper, "JPY")
        || trimmed.contains('円')
    {
        return Some(CurrencyHint::Exact(8)); // JPY
    }
    if contains_currency_prefix(&upper, "HK$") || contains_currency_prefix(&upper, "HKD") {
        return Some(CurrencyHint::Exact(29)); // HKD
    }
    if contains_currency_prefix(&upper, "NT$") || contains_currency_prefix(&upper, "TWD") {
        return Some(CurrencyHint::Exact(30)); // TWD
    }
    if contains_currency_prefix(&upper, "CLP$") || contains_currency_prefix(&upper, "CLP") {
        return Some(CurrencyHint::Exact(25)); // CLP
    }
    if contains_currency_prefix(&upper, "COL$") || contains_currency_prefix(&upper, "COP") {
        return Some(CurrencyHint::Exact(27)); // COP
    }
    if contains_currency_prefix(&upper, "ARS$") || contains_currency_prefix(&upper, "ARS") {
        return Some(CurrencyHint::Exact(34)); // ARS
    }
    if contains_currency_prefix(&upper, "MEX$")
        || contains_currency_prefix(&upper, "MX$")
        || contains_currency_prefix(&upper, "MXN")
    {
        return Some(CurrencyHint::Exact(19)); // MXN
    }
    if contains_currency_prefix(&upper, "CDN$")
        || contains_currency_prefix(&upper, "CA$")
        || contains_currency_prefix(&upper, "C$")
        || contains_currency_prefix(&upper, "CAD")
    {
        return Some(CurrencyHint::Exact(20)); // CAD
    }
    if contains_currency_prefix(&upper, "SG$")
        || contains_currency_prefix(&upper, "S$")
        || contains_currency_prefix(&upper, "SGD")
    {
        return Some(CurrencyHint::Exact(13)); // SGD
    }
    if contains_currency_prefix(&upper, "AU$")
        || contains_currency_prefix(&upper, "A$")
        || contains_currency_prefix(&upper, "AUD")
    {
        return Some(CurrencyHint::Exact(21)); // AUD
    }
    if contains_currency_prefix(&upper, "NZ$") || contains_currency_prefix(&upper, "NZD") {
        return Some(CurrencyHint::Exact(22)); // NZD
    }
    if contains_currency_prefix(&upper, "R$") || contains_currency_prefix(&upper, "BRL") {
        return Some(CurrencyHint::Exact(7)); // BRL
    }
    if upper.contains("$U") || contains_currency_prefix(&upper, "UYU") {
        return Some(CurrencyHint::Exact(41)); // UYU
    }

    // 2. Unambiguous non-dollar currency symbols.
    if trimmed.contains('€') || upper.contains("EUR") {
        return Some(CurrencyHint::Exact(3)); // EUR
    }
    if trimmed.contains('£') || upper.contains("GBP") {
        return Some(CurrencyHint::Exact(2)); // GBP
    }
    if trimmed.contains('₽')
        || trimmed.contains("pуб") // Latin 'p' + Cyrillic 'уб' (Steam format)
        || trimmed.contains("руб") // Full Cyrillic
        || trimmed.contains("PУБ")
        || trimmed.contains("РУБ")
        || upper.contains("RUB")
    {
        return Some(CurrencyHint::Exact(5)); // RUB
    }
    if trimmed.contains('₩') || upper.contains("KRW") {
        return Some(CurrencyHint::Exact(16)); // KRW
    }

    // 3. Bare '$' (only when neither preceded nor followed by an ASCII letter) before Chinese '元'.
    if contains_bare_usd_dollar(trimmed) {
        return Some(CurrencyHint::Exact(1)); // USD
    }
    if trimmed.contains('元') {
        return Some(CurrencyHint::Exact(23)); // CNY
    }

    // 4. Bare '¥' / '￥' is ambiguous between CNY (23) and JPY (8) -> must not be guessed.
    if trimmed.contains('¥') || trimmed.contains('￥') {
        return Some(CurrencyHint::AmbiguousYen);
    }

    None
}

/// Infers a Steam currency ID from an unambiguous formatted price string.
///
/// Fail-closed invariants:
/// - Bare `"¥"` / `"￥"` without `CN` / `JP` / `RMB` / `元` / `円` returns `None` (cannot safely
///   distinguish CNY from JPY without an explicit currency field).
/// - Unrecognized prefixed `$` currencies (e.g. `"XYZ$ 10"`) return `None`.
pub fn infer_currency_from_price_text(text: &str) -> Option<i64> {
    match classify_price_text_currency(text)? {
        CurrencyHint::Exact(id) => Some(id),
        CurrencyHint::AmbiguousYen => None,
    }
}

/// Resolves an item's true Steam currency ID using the formatted price text and any explicit
/// currency field returned by Steam. Never blindly trusts `_requested_currency` when the server
/// response omits explicit currency metadata or returns bare `"¥"`.
pub fn resolve_item_currency(
    price_text: Option<&str>,
    explicit_currency: Option<i64>,
    _requested_currency: i64,
) -> Option<i64> {
    let norm_explicit = explicit_currency.and_then(currency_id);
    if explicit_currency.is_some() && norm_explicit.is_none() {
        return None;
    }

    match price_text.and_then(classify_price_text_currency) {
        Some(CurrencyHint::Exact(from_text)) => {
            if let Some(exp) = norm_explicit {
                if exp != from_text {
                    return None;
                }
            }
            Some(from_text)
        }
        Some(CurrencyHint::AmbiguousYen) => match norm_explicit {
            Some(23) => Some(23),
            Some(8) => Some(8),
            _ => None,
        },
        None => norm_explicit,
    }
}

/// Builds the Valve 2026 SSR Query Action path for Steam Community Market search.
pub fn build_market_search_action_path(appid: u32, start: u32, count: u32) -> String {
    let qp = format!(
        r#"[{{"appid":{appid},"start":{start},"count":{count},"sort":2,"direction":2}}]"#
    );
    let query: String = form_urlencoded::Serializer::new(String::new())
        .append_pair("q", "Search")
        .append_pair("qp", &qp)
        .finish();
    format!("/market/actions?{query}")
}

fn parse_tags_from_value(val: Option<&Value>) -> Vec<MarketTag> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        let Some(category) = entry.get("category").and_then(Value::as_str) else {
            continue;
        };
        let Some(internal_name) = entry.get("internal_name").and_then(Value::as_str) else {
            continue;
        };
        let localized_tag_name = entry
            .get("localized_tag_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        out.push(MarketTag {
            category: category.trim().to_string(),
            internal_name: internal_name.trim().to_string(),
            localized_tag_name,
        });
    }
    out
}

/// Parses a Valve 2026 SSR Query Action search JSON payload into a [`MarketSearchPage`],
/// stamping each parsed item with `sampled_at_ms` and optionally using `facets` when
/// `asset_description.tags` is empty.
pub fn parse_market_search_page_at_with_facets(
    body: &str,
    start: u32,
    count: u32,
    default_currency: i64,
    sampled_at_ms: i64,
    facets: Option<&MarketFacetDictionary>,
) -> ScannerResult<MarketSearchPage> {
    let root: Value = serde_json::from_str(body)
        .map_err(|e| ScannerError::InvalidResponse(format!("invalid JSON: {e}")))?;

    let container = root
        .get("data")
        .filter(|v| v.is_object())
        .unwrap_or(&root);

    let results = container
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            ScannerError::InvalidResponse("missing 'results' array in market search response".into())
        })?;

    let total_count = container
        .get("total_count")
        .or_else(|| container.get("cTotalCount"))
        .and_then(val_i64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(results.len() as u32);

    let container_currency = container
        .get("currency")
        .or_else(|| container.get("eCurrency"))
        .or_else(|| container.get("unCurrency"))
        .and_then(val_i64);

    let mut items = Vec::with_capacity(results.len());
    let mut skipped_unverified_currency = 0usize;
    let mut skipped_invalid_price = 0usize;

    for entry in results {
        let asset_desc = entry.get("asset_description").unwrap_or(entry);
        let hash_name = asset_desc
            .get("market_hash_name")
            .or_else(|| entry.get("strHash"))
            .or_else(|| entry.get("hash_name"))
            .or_else(|| asset_desc.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let Some(hash_name) = hash_name else {
            skipped_invalid_price += 1;
            continue;
        };

        let price_text = entry
            .get("strMinSellSubtotal")
            .or_else(|| entry.get("sell_price_text"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let explicit_currency = entry
            .get("eCurrency")
            .or_else(|| entry.get("currency"))
            .or_else(|| entry.get("unCurrency"))
            .and_then(val_i64)
            .or(container_currency);

        let Some(resolved_currency) =
            resolve_item_currency(price_text, explicit_currency, default_currency)
        else {
            skipped_unverified_currency += 1;
            continue;
        };

        let lowest_minor = entry
            .get("unMinSellSubtotal")
            .or_else(|| entry.get("sell_price"))
            .and_then(val_i64)
            .filter(|&v| v > 0)
            .or_else(|| price_text.and_then(parse_steam_display_price_minor));

        let Some(lowest_minor) = lowest_minor else {
            skipped_invalid_price += 1;
            continue;
        };

        let sell_listings = entry
            .get("cSellOrders")
            .or_else(|| entry.get("sell_listings"))
            .and_then(val_i64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);

        let name_color = asset_desc.get("name_color").and_then(Value::as_str);
        let tags = parse_tags_from_value(asset_desc.get("tags").or_else(|| entry.get("tags")));
        let canonical_keys =
            derive_canonical_keys_with_facets(&hash_name, name_color, &tags, facets);

        items.push(MarketSearchItem {
            hash_name,
            currency_id: resolved_currency,
            lowest_minor,
            sell_listings,
            canonical_keys,
            tags,
            sampled_at_ms,
        });
    }

    Ok(MarketSearchPage {
        start,
        count,
        total_count,
        raw_results_count: results.len(),
        items,
        skipped_unverified_currency,
        skipped_invalid_price,
    })
}

/// Parses a Valve 2026 SSR Query Action search JSON payload into a [`MarketSearchPage`],
/// stamping each parsed item with `sampled_at_ms`.
pub fn parse_market_search_page_at(
    body: &str,
    start: u32,
    count: u32,
    default_currency: i64,
    sampled_at_ms: i64,
) -> ScannerResult<MarketSearchPage> {
    parse_market_search_page_at_with_facets(
        body,
        start,
        count,
        default_currency,
        sampled_at_ms,
        None,
    )
}

/// Parses a Valve 2026 SSR Query Action search JSON payload into a [`MarketSearchPage`],
/// stamping each parsed item with the current UTC millisecond timestamp.
pub fn parse_market_search_page(
    body: &str,
    start: u32,
    count: u32,
    default_currency: i64,
) -> ScannerResult<MarketSearchPage> {
    parse_market_search_page_at(
        body,
        start,
        count,
        default_currency,
        chrono::Utc::now().timestamp_millis(),
    )
}

async fn send_scanner_get(
    client: &AccountHttpClient,
    url: &str,
    headers: &[(String, String)],
    max_body_bytes: usize,
) -> ScannerResult<(u16, Option<String>, Vec<u8>)> {
    if url.starts_with("https://") {
        // Use raw HTTP/1.1 over native-tls (Schannel) on live Steam HTTPS so reqwest does NOT
        // auto-inject `Accept-Encoding: gzip, deflate`, which triggers Steam/Akamai WAF HTTP 429.
        match client.request_raw("GET", url, headers, &[]).await {
            Ok(resp) => {
                if resp.body.len() > max_body_bytes {
                    return Err(ScannerError::BodyTooLarge {
                        limit: max_body_bytes,
                    });
                }
                let retry_after = resp.header("retry-after").map(ToString::to_string);
                Ok((resp.status, retry_after, resp.body))
            }
            Err(a3_proxy::ProxyError::RawResponseIo {
                status: 429,
                retry_after,
                ..
            }) => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                let retry_after_ms = parse_retry_after_ms(retry_after.as_deref(), now_ms);
                Err(ScannerError::RateLimited { retry_after_ms })
            }
            Err(a3_proxy::ProxyError::RawResponseIo {
                too_large: true, ..
            }) => Err(ScannerError::BodyTooLarge {
                limit: max_body_bytes,
            }),
            Err(e) => Err(ScannerError::Transport(sanitize_proxy_error(&e))),
        }
    } else {
        let mut hdr_map = HeaderMap::new();
        for (k, v) in headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|_| ScannerError::InvalidConfig(format!("invalid header name {k:?}")))?;
            let val = HeaderValue::from_str(v)
                .map_err(|_| ScannerError::InvalidConfig(format!("invalid header value for {k}")))?;
            hdr_map.insert(name, val);
        }
        let mut resp = client
            .request(Method::GET, url, hdr_map, &[])
            .await
            .map_err(|e| ScannerError::Transport(sanitize_proxy_error(&e)))?;
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        if (300..400).contains(&status) || status == 429 || status != 200 {
            return Ok((status, retry_after, Vec::new()));
        }
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|_| ScannerError::Transport("response_body_read_error".into()))?
        {
            if buf.len().saturating_add(chunk.len()) > max_body_bytes {
                return Err(ScannerError::BodyTooLarge {
                    limit: max_body_bytes,
                });
            }
            buf.extend_from_slice(&chunk);
        }
        Ok((status, retry_after, buf))
    }
}

/// Fetches Valve's official `GET {origin}/market/appfacets/{appid}` dictionary (capped at 512 KiB,
/// redirects forbidden, optional explicit cookie header).
pub async fn fetch_app_facets(
    proxy: &ProxySpec,
    origin: &str,
    appid: u32,
    timeout: Duration,
    cookie_header: Option<&str>,
) -> ScannerResult<MarketFacetDictionary> {
    let base_origin = validate_scan_origin(origin)?;
    if appid == 0 {
        return Err(ScannerError::InvalidConfig("appid must be non-zero".into()));
    }
    let client = AccountHttpClient::new_formal(proxy.clone(), timeout, false)
        .map_err(|e| ScannerError::Transport(sanitize_proxy_error(&e)))?;
    let url = format!("{base_origin}/market/appfacets/{appid}");

    let mut headers = vec![
        ("User-Agent".to_string(), SCANNER_USER_AGENT.to_string()),
        ("Accept".to_string(), "application/json".to_string()),
        (
            "Referer".to_string(),
            format!("{STEAM_COMMUNITY_ORIGIN}/market/search?appid={appid}"),
        ),
    ];
    if let Some(cookie) = cookie_header.map(str::trim).filter(|s| !s.is_empty()) {
        if HeaderValue::from_str(cookie).is_err() {
            return Err(ScannerError::InvalidConfig(
                "invalid cookie_header value".into(),
            ));
        }
        headers.push(("Cookie".to_string(), cookie.to_string()));
    }

    let (status, retry_after, buf) =
        send_scanner_get(&client, &url, &headers, MAX_FACETS_BODY_BYTES).await?;
    if (300..400).contains(&status) {
        return Err(ScannerError::RedirectForbidden { status });
    }
    if status == 429 {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let retry_after_ms = parse_retry_after_ms(retry_after.as_deref(), now_ms);
        return Err(ScannerError::RateLimited { retry_after_ms });
    }
    if status != 200 {
        return Err(ScannerError::HttpStatus {
            status,
            detail: format!("unexpected HTTP status {status} from appfacets"),
        });
    }
    let body = String::from_utf8_lossy(&buf);
    parse_app_facets_json(&body)
}

#[allow(clippy::too_many_arguments)]
async fn fetch_market_search_page_with_facets(
    proxy: &ProxySpec,
    origin: &str,
    appid: u32,
    start: u32,
    count: u32,
    default_currency: i64,
    timeout: Duration,
    cookie_header: Option<&str>,
    facets: Option<&MarketFacetDictionary>,
) -> ScannerResult<MarketSearchPage> {
    let base_origin = validate_scan_origin(origin)?;
    if appid == 0 {
        return Err(ScannerError::InvalidConfig("appid must be non-zero".into()));
    }
    if !(MIN_SCAN_PAGE_SIZE..=MAX_SCAN_PAGE_SIZE).contains(&count) {
        return Err(ScannerError::InvalidConfig(format!(
            "count must be in {MIN_SCAN_PAGE_SIZE}..={MAX_SCAN_PAGE_SIZE}"
        )));
    }
    if currency_id(default_currency).is_none() {
        return Err(ScannerError::InvalidConfig(format!(
            "invalid default_currency: {default_currency}"
        )));
    }

    let client = AccountHttpClient::new_formal(proxy.clone(), timeout, false)
        .map_err(|e| ScannerError::Transport(sanitize_proxy_error(&e)))?;

    let path = build_market_search_action_path(appid, start, count);
    let url = format!("{base_origin}{path}");

    let mut headers = vec![
        ("User-Agent".to_string(), SCANNER_USER_AGENT.to_string()),
        ("x-valve-request-type".to_string(), "queryAction".to_string()),
        ("Accept".to_string(), "application/json".to_string()),
        (
            "Referer".to_string(),
            format!("{STEAM_COMMUNITY_ORIGIN}/market/search?appid={appid}"),
        ),
    ];
    if let Some(cookie) = cookie_header.map(str::trim).filter(|s| !s.is_empty()) {
        if HeaderValue::from_str(cookie).is_err() {
            return Err(ScannerError::InvalidConfig(
                "invalid cookie_header value".into(),
            ));
        }
        headers.push(("Cookie".to_string(), cookie.to_string()));
    }

    let (status, retry_after, buf) =
        send_scanner_get(&client, &url, &headers, MAX_SCAN_BODY_BYTES).await?;
    if (300..400).contains(&status) {
        return Err(ScannerError::RedirectForbidden { status });
    }
    if status == 429 {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let retry_after_ms = parse_retry_after_ms(retry_after.as_deref(), now_ms);
        return Err(ScannerError::RateLimited { retry_after_ms });
    }
    if status != 200 {
        return Err(ScannerError::HttpStatus {
            status,
            detail: format!("unexpected HTTP status {status} from market search"),
        });
    }
    let sampled_at_ms = chrono::Utc::now().timestamp_millis();
    let body = String::from_utf8_lossy(&buf);
    parse_market_search_page_at_with_facets(&body, start, count, default_currency, sampled_at_ms, facets)
}

/// Fetches a single page from Valve's 2026 SSR Query Action market search endpoint.
///
/// - Attaches `Cookie` ONLY when `cookie_header` is explicitly `Some` and non-empty.
/// - Forbids 3xx redirects (`ScannerError::RedirectForbidden`).
/// - Caps response body at 4 MiB (`MAX_SCAN_BODY_BYTES`).
/// - Detects HTTP 429 and parses `Retry-After` into `ScannerError::RateLimited`.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_market_search_page(
    proxy: &ProxySpec,
    origin: &str,
    appid: u32,
    start: u32,
    count: u32,
    default_currency: i64,
    timeout: Duration,
    cookie_header: Option<&str>,
) -> ScannerResult<MarketSearchPage> {
    fetch_market_search_page_with_facets(
        proxy,
        origin,
        appid,
        start,
        count,
        default_currency,
        timeout,
        cookie_header,
        None,
    )
    .await
}

/// Scans multiple pages of Steam Community Market listings across a pool of proxies.
///
/// Safety guarantees:
/// - Hard per-page attempt bound: each proxy is tried at most once per page (`<= proxies.len()`
///   attempts per page), preventing infinite loops under slow timeouts or short `Retry-After`.
/// - GeoIP currency consistency: if a proxy returns valid items whose `currency_id` does not match
///   `cfg.default_currency`, that proxy is excluded for the remainder of the scan and the page is
///   retried on the next healthy proxy.
/// - Cross-page deduplication by `hash_name` so pagination shifts never double-count listings.
pub async fn scan_app_market_with_proxies(
    proxies: &[ProxySpec],
    cfg: &MarketScanConfig,
) -> ScannerResult<MarketScanReport> {
    cfg.validate()?;
    if proxies.is_empty() {
        return Err(ScannerError::InvalidConfig(
            "at least one proxy spec is required for market scanning".into(),
        ));
    }

    let target_currency = currency_id(cfg.default_currency).ok_or_else(|| {
        ScannerError::InvalidConfig(format!("invalid default_currency: {}", cfg.default_currency))
    })?;
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let mut cooldown_until = vec![0_i64; proxies.len()];
    let mut current_idx: usize = 0;

    let mut pages_scanned: u32 = 0;
    let mut total_count: u32 = 0;
    let mut items: Vec<MarketSearchItem> = Vec::new();
    let mut seen_hash_names: BTreeSet<String> = BTreeSet::new();
    let mut throttled = false;
    let mut proxy_switches: u32 = 0;
    let mut failed_proxies: u32 = 0;
    let mut skipped_unverified_currency: usize = 0;
    let mut skipped_invalid_price: usize = 0;
    let mut currencies_seen: BTreeSet<i64> = BTreeSet::new();
    let mut last_error: Option<String> = None;

    // Fetch authoritative Valve `appfacets/{appid}` once on live scans (or when explicitly enabled)
    // so items whose `/market/actions?q=Search` payload omits `asset_description.tags` still map
    // deterministically to canonical valuation keys.
    let mut facets_dict: Option<MarketFacetDictionary> = None;
    if cfg.appid == crate::A3_STEAM_APP_ID && cfg.should_fetch_app_facets() {
        let mut tried_facets = vec![false; proxies.len()];
        loop {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let next_healthy = (0..proxies.len())
                .map(|offset| (current_idx + offset) % proxies.len())
                .find(|&idx| !tried_facets[idx] && cooldown_until[idx] <= now_ms);
            let Some(proxy_idx) = next_healthy else {
                break;
            };
            tried_facets[proxy_idx] = true;
            match fetch_app_facets(
                &proxies[proxy_idx],
                &cfg.origin,
                cfg.appid,
                timeout,
                cfg.cookie_header.as_deref(),
            )
            .await
            {
                Ok(dict) => {
                    facets_dict = Some(dict);
                    current_idx = (proxy_idx + 1) % proxies.len();
                    break;
                }
                Err(ScannerError::RateLimited { retry_after_ms }) => {
                    let cool = retry_after_ms
                        .filter(|&ms| ms > 0)
                        .unwrap_or(cfg.proxy_cooldown_ms)
                        .max(1_000);
                    let now2 = chrono::Utc::now().timestamp_millis();
                    cooldown_until[proxy_idx] = now2.saturating_add(cool);
                    failed_proxies += 1;
                    current_idx = (proxy_idx + 1) % proxies.len();
                }
                Err(ScannerError::Transport(_))
                | Err(ScannerError::HttpStatus { status: 500..=599, .. }) => {
                    let now2 = chrono::Utc::now().timestamp_millis();
                    cooldown_until[proxy_idx] =
                        now2.saturating_add(cfg.proxy_cooldown_ms.max(1_000));
                    failed_proxies += 1;
                    current_idx = (proxy_idx + 1) % proxies.len();
                }
                Err(_) => break,
            }
        }
    }

    for page_idx in 0..cfg.max_pages {
        if page_idx > 0 && cfg.page_gap_ms > 0 {
            tokio::time::sleep(Duration::from_millis(cfg.page_gap_ms)).await;
        }
        let start = page_idx.saturating_mul(cfg.page_size);
        let mut tried_for_page = vec![false; proxies.len()];

        let page = loop {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let next_healthy = (0..proxies.len())
                .map(|offset| (current_idx + offset) % proxies.len())
                .find(|&idx| !tried_for_page[idx] && cooldown_until[idx] <= now_ms);

            let Some(proxy_idx) = next_healthy else {
                throttled = true;
                break None;
            };
            tried_for_page[proxy_idx] = true;

            match fetch_market_search_page_with_facets(
                &proxies[proxy_idx],
                &cfg.origin,
                cfg.appid,
                start,
                cfg.page_size,
                target_currency,
                timeout,
                cfg.cookie_header.as_deref(),
                facets_dict.as_ref(),
            )
            .await
            {
                Ok(page) => {
                    let has_currency_mismatch = !page.items.is_empty()
                        && page.items.iter().any(|it| it.currency_id != target_currency);
                    if has_currency_mismatch {
                        for it in &page.items {
                            currencies_seen.insert(it.currency_id);
                        }
                        // Exclude this GeoIP-mismatched proxy for the rest of the scan.
                        cooldown_until[proxy_idx] = i64::MAX;
                        failed_proxies += 1;
                        let candidate = (proxy_idx + 1) % proxies.len();
                        let now2 = chrono::Utc::now().timestamp_millis();
                        if (0..proxies.len()).any(|i| !tried_for_page[i] && cooldown_until[i] <= now2)
                        {
                            proxy_switches += 1;
                        }
                        current_idx = candidate;
                        continue;
                    }
                    current_idx = (proxy_idx + 1) % proxies.len();
                    break Some(page);
                }
                Err(ScannerError::RateLimited { retry_after_ms }) => {
                    last_error = Some(format!(
                        "page {page_idx} rate-limited (HTTP 429, retry_after_ms={retry_after_ms:?})"
                    ));
                    let cool = retry_after_ms
                        .filter(|&ms| ms > 0)
                        .unwrap_or(cfg.proxy_cooldown_ms)
                        .max(1_000);
                    let now2 = chrono::Utc::now().timestamp_millis();
                    cooldown_until[proxy_idx] = now2.saturating_add(cool);
                    failed_proxies += 1;
                    let candidate = (proxy_idx + 1) % proxies.len();
                    if (0..proxies.len()).any(|i| !tried_for_page[i] && cooldown_until[i] <= now2) {
                        proxy_switches += 1;
                    }
                    current_idx = candidate;
                }
                Err(ScannerError::Transport(detail)) => {
                    last_error = Some(format!("page {page_idx} transport error: {detail}"));
                    let now2 = chrono::Utc::now().timestamp_millis();
                    cooldown_until[proxy_idx] =
                        now2.saturating_add(cfg.proxy_cooldown_ms.max(1_000));
                    failed_proxies += 1;
                    let candidate = (proxy_idx + 1) % proxies.len();
                    if (0..proxies.len()).any(|i| !tried_for_page[i] && cooldown_until[i] <= now2) {
                        proxy_switches += 1;
                    }
                    current_idx = candidate;
                }
                Err(ScannerError::HttpStatus { status: status @ 500..=599, detail }) => {
                    last_error = Some(format!("page {page_idx} HTTP {status}: {detail}"));
                    let now2 = chrono::Utc::now().timestamp_millis();
                    cooldown_until[proxy_idx] =
                        now2.saturating_add(cfg.proxy_cooldown_ms.max(1_000));
                    failed_proxies += 1;
                    let candidate = (proxy_idx + 1) % proxies.len();
                    if (0..proxies.len()).any(|i| !tried_for_page[i] && cooldown_until[i] <= now2) {
                        proxy_switches += 1;
                    }
                    current_idx = candidate;
                }
                Err(other) => return Err(other),
            }
        };

        let Some(page) = page else {
            break;
        };

        pages_scanned += 1;
        total_count = page.total_count;
        skipped_unverified_currency += page.skipped_unverified_currency;
        skipped_invalid_price += page.skipped_invalid_price;
        for mut item in page.items {
            if cfg.appid != crate::A3_STEAM_APP_ID
                && item.canonical_keys.is_empty()
                && !item.hash_name.trim().is_empty()
            {
                item.canonical_keys.push(item.hash_name.trim().to_string());
            }
            currencies_seen.insert(item.currency_id);
            if seen_hash_names.insert(item.hash_name.clone()) {
                items.push(item);
            }
        }

        let reached_end = page.raw_results_count == 0
            || (page.raw_results_count as u32) < cfg.page_size
            || start.saturating_add(page.raw_results_count as u32) >= page.total_count;
        if reached_end {
            break;
        }
    }

    Ok(MarketScanReport {
        pages_scanned,
        total_count,
        items,
        throttled,
        proxy_switches,
        failed_proxies,
        skipped_unverified_currency,
        skipped_invalid_price,
        currency_ids_seen: currencies_seen.into_iter().collect(),
        last_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn tag(category: &str, internal_name: &str) -> MarketTag {
        MarketTag {
            category: category.to_string(),
            internal_name: internal_name.to_string(),
            localized_tag_name: None,
        }
    }

    #[test]
    fn derive_canonical_keys_covers_all_official_appfacets_and_fails_closed() {
        // Normal monster produces both variant key and base species:rarity key
        let normal_monster = derive_canonical_keys_from_tags(
            "Darkling",
            &[
                tag("tmw_filter_kind", "f_monster"),
                tag("tmw_filter_species", "f_m-dark-15"),
                tag("tmw_filter_rarity", "f_epic"),
                tag("tmw_filter_variant", "f_normal"),
            ],
        );
        assert_eq!(
            normal_monster,
            vec![
                "monster:M-DARK-15:epic:normal".to_string(),
                "monster:M-DARK-15:epic".to_string(),
            ]
        );

        // Shiny monster ONLY produces its variant key
        let shiny_monster = derive_canonical_keys_from_tags(
            "Shiny Darkling",
            &[
                tag("tmw_filter_kind", "f_monster"),
                tag("tmw_filter_species", "f_m-recruit-e305"),
                tag("tmw_filter_rarity", "f_legendary"),
                tag("tmw_filter_variant", "f_shiny"),
            ],
        );
        assert_eq!(
            shiny_monster,
            vec!["monster:M-RECRUIT-E305:legendary:shiny".to_string()]
        );

        // Egg
        let egg = derive_canonical_keys_from_tags(
            "Epic Egg",
            &[
                tag("tmw_filter_kind", "f_egg"),
                tag("tmw_filter_egg", "f_egg-e"),
            ],
        );
        assert_eq!(egg, vec!["egg:EGG-E".to_string()]);

        // Equipment ONLY produces exact slot+element+star+rarity key (no cross-element broad key)
        let equip = derive_canonical_keys_from_tags(
            "Fire Blade",
            &[
                tag("tmw_filter_kind", "f_equipment"),
                tag("tmw_filter_slot", "f_weapon"),
                tag("tmw_filter_element", "f_fire"),
                tag("tmw_filter_stars", "f_5"),
                tag("tmw_filter_rarity", "f_mythic"),
            ],
        );
        assert_eq!(equip, vec!["equipment:weapon:fire:star-5:mythic".to_string()]);

        // Equipment missing element -> empty (fail-closed)
        let equip_no_element = derive_canonical_keys_from_tags(
            "No Element Blade",
            &[
                tag("tmw_filter_kind", "f_equipment"),
                tag("tmw_filter_slot", "f_weapon"),
                tag("tmw_filter_stars", "f_5"),
                tag("tmw_filter_rarity", "f_mythic"),
            ],
        );
        assert!(equip_no_element.is_empty());

        // Conflicting duplicate tag values -> empty (fail-closed)
        let conflicting = derive_canonical_keys_from_tags(
            "Conflicting Monster",
            &[
                tag("tmw_filter_kind", "f_monster"),
                tag("tmw_filter_species", "f_m-dark-15"),
                tag("tmw_filter_rarity", "f_rare"),
                tag("tmw_filter_rarity", "f_mythic"),
            ],
        );
        assert!(conflicting.is_empty());

        // Bread
        let bread = derive_canonical_keys_from_tags(
            "King Bread",
            &[
                tag("tmw_filter_kind", "f_bread"),
                tag("tmw_filter_bread", "f_exp-bread-king"),
            ],
        );
        assert_eq!(bread, vec!["bread:EXP-BREAD-KING".to_string()]);

        // ArenaKey
        let key = derive_canonical_keys_from_tags(
            "Dark Arena Key",
            &[
                tag("tmw_filter_kind", "f_arenakey"),
                tag("tmw_filter_rarity", "f_rare"),
                tag("tmw_filter_element", "f_dark"),
            ],
        );
        assert_eq!(key, vec!["arenakey:rare:dark".to_string()]);

        // Missing or unknown tags -> empty (fail-closed)
        assert!(derive_canonical_keys_from_tags("Mystery Item", &[]).is_empty());
        assert!(derive_canonical_keys_from_tags(
            "Broken Monster",
            &[tag("tmw_filter_kind", "f_monster")]
        )
        .is_empty());
    }

    #[test]
    fn infer_and_resolve_currency_strictly_prevents_usd_cny_jpy_and_latam_confusion() {
        assert_eq!(infer_currency_from_price_text("$0.15"), Some(1));
        assert_eq!(infer_currency_from_price_text("US$ 12.50"), Some(1));
        assert_eq!(infer_currency_from_price_text("US$ 1.00 美元"), Some(1));
        assert_eq!(infer_currency_from_price_text("CN¥ 1.25"), Some(23));
        assert_eq!(infer_currency_from_price_text("RMB 9.99"), Some(23));
        assert_eq!(infer_currency_from_price_text("9.99元"), Some(23));
        assert_eq!(infer_currency_from_price_text("€1,20"), Some(3));
        assert_eq!(infer_currency_from_price_text("£2.50"), Some(2));
        assert_eq!(infer_currency_from_price_text("125,00 pуб."), Some(5));
        assert_eq!(infer_currency_from_price_text("₽ 99"), Some(5));
        assert_eq!(infer_currency_from_price_text("₩ 1,500"), Some(16));
        assert_eq!(infer_currency_from_price_text("HK$ 12.00"), Some(29));
        assert_eq!(infer_currency_from_price_text("NT$ 45"), Some(30));
        assert_eq!(infer_currency_from_price_text("C$ 10.00"), Some(20));
        assert_eq!(infer_currency_from_price_text("A$ 10.00"), Some(21));
        assert_eq!(infer_currency_from_price_text("S$ 10.00"), Some(13));
        assert_eq!(infer_currency_from_price_text("MX$ 20.00"), Some(19));
        assert_eq!(infer_currency_from_price_text("R$ 5,00"), Some(7));
        assert_eq!(infer_currency_from_price_text("CLP$ 500"), Some(25));
        assert_eq!(infer_currency_from_price_text("COL$ 2.500,00"), Some(27));
        assert_eq!(infer_currency_from_price_text("ARS$ 1.200,00"), Some(34));
        assert_eq!(infer_currency_from_price_text("$U 45,00"), Some(41));
        assert_eq!(infer_currency_from_price_text("JPY 300"), Some(8));
        assert_eq!(infer_currency_from_price_text("300円"), Some(8));

        // Bare '¥' and unrecognized prefixed '$' MUST fail closed (None)
        assert_eq!(infer_currency_from_price_text("¥ 1.25"), None);
        assert_eq!(infer_currency_from_price_text("¥ 150"), None);
        assert_eq!(infer_currency_from_price_text("XYZ$ 10.00"), None);
        assert_eq!(infer_currency_from_price_text("12.34"), None);

        // Contextual resolution: bare '$' is ALWAYS USD even if requested is CNY=23
        assert_eq!(resolve_item_currency(Some("$0.15"), None, 23), Some(1));
        // Conflict between explicit currency and price text -> fail-closed None
        assert_eq!(resolve_item_currency(Some("$0.15"), Some(23), 23), None);
        // Bare '¥' ONLY resolves when explicit_currency is 23 or 8; never trusts requested_currency!
        assert_eq!(resolve_item_currency(Some("¥ 1.25"), None, 23), None);
        assert_eq!(resolve_item_currency(Some("¥ 150"), None, 8), None);
        assert_eq!(resolve_item_currency(Some("¥ 150"), Some(8), 23), Some(8));
        assert_eq!(resolve_item_currency(Some("¥ 1.25"), Some(23), 1), Some(23));
        assert_eq!(resolve_item_currency(Some("¥ 1.25"), Some(1), 23), None);
        // No symbol and no explicit currency -> fail-closed None
        assert_eq!(resolve_item_currency(Some("1.25"), None, 1), None);
        assert_eq!(resolve_item_currency(None, None, 1), None);
        assert_eq!(resolve_item_currency(None, Some(23), 1), Some(23));
    }

    #[test]
    fn config_debug_redacts_cookie_header() {
        let mut cfg = MarketScanConfig::default();
        cfg.cookie_header = Some("steamLoginSecure=super-secret-token".into());
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-token"));
        assert!(dbg.contains("<redacted>"));
    }

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 2048];
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn multi_proxy_rotation_recovers_from_429_geoip_mismatch_and_dedups_pages() {
        // Proxy 1: returns 429 with Retry-After: 30
        let p1_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p1_addr = p1_listener.local_addr().unwrap();
        let p1_hits = Arc::new(AtomicUsize::new(0));
        let p1_hits_srv = Arc::clone(&p1_hits);
        let p1_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = p1_listener.accept().await {
                let req = read_http_request(&mut stream).await;
                p1_hits_srv.fetch_add(1, Ordering::SeqCst);
                let lower = req.to_ascii_lowercase();
                assert!(
                    !lower.contains("\r\ncookie:"),
                    "anonymous scanner must never send Cookie header: {req}"
                );
                assert!(
                    lower.contains("x-valve-request-type: queryaction"),
                    "missing queryAction header: {req}"
                );
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        // Proxy 2: GeoIP mismatch (returns EUR while target is USD=1) -> must be excluded!
        let p2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p2_addr = p2_listener.local_addr().unwrap();
        let p2_hits = Arc::new(AtomicUsize::new(0));
        let p2_hits_srv = Arc::clone(&p2_hits);
        let p2_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = p2_listener.accept().await {
                let _ = read_http_request(&mut stream).await;
                p2_hits_srv.fetch_add(1, Ordering::SeqCst);
                let body = json!({
                    "data": {
                        "total_count": 12,
                        "results": [{
                            "cSellOrders": 20,
                            "unMinSellSubtotal": 150,
                            "strMinSellSubtotal": "€1,50",
                            "asset_description": {
                                "market_hash_name": "Euro Egg",
                                "tags": [
                                    { "category": "tmw_filter_kind", "internal_name": "f_egg" },
                                    { "category": "tmw_filter_egg", "internal_name": "f_egg-eu" }
                                ]
                            }
                        }]
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        // Proxy 3: serves 2 valid USD pages, with page 1 containing a duplicate hash_name from page 0
        let p3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p3_addr = p3_listener.local_addr().unwrap();
        let p3_hits = Arc::new(AtomicUsize::new(0));
        let p3_hits_srv = Arc::clone(&p3_hits);
        let p3_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut stream, _)) = p3_listener.accept().await else {
                    break;
                };
                let req = read_http_request(&mut stream).await;
                let hit = p3_hits_srv.fetch_add(1, Ordering::SeqCst);
                let lower = req.to_ascii_lowercase();
                assert!(!lower.contains("\r\ncookie:"), "must never send Cookie");
                assert!(lower.contains("x-valve-request-type: queryaction"));

                let payload = if hit == 0 {
                    let mut results = Vec::new();
                    for i in 0..10 {
                        results.push(json!({
                            "cSellOrders": 12 + i,
                            "unMinSellSubtotal": 50 + i,
                            "strMinSellSubtotal": format!("$0.{}", 50 + i),
                            "asset_description": {
                                "market_hash_name": format!("Epic Egg {i}"),
                                "tags": [
                                    { "category": "tmw_filter_kind", "internal_name": "f_egg" },
                                    { "category": "tmw_filter_egg", "internal_name": format!("f_egg-{i}") }
                                ]
                            }
                        }));
                    }
                    json!({ "data": { "total_count": 13, "results": results } })
                } else {
                    json!({
                        "data": {
                            "total_count": 13,
                            "results": [
                                // Duplicate from page 0 -> must be deduplicated!
                                {
                                    "cSellOrders": 12,
                                    "unMinSellSubtotal": 50,
                                    "strMinSellSubtotal": "$0.50",
                                    "asset_description": {
                                        "market_hash_name": "Epic Egg 0",
                                        "tags": [
                                            { "category": "tmw_filter_kind", "internal_name": "f_egg" },
                                            { "category": "tmw_filter_egg", "internal_name": "f_egg-0" }
                                        ]
                                    }
                                },
                                {
                                    "cSellOrders": 3,
                                    "unMinSellSubtotal": 250,
                                    "strMinSellSubtotal": "$2.50",
                                    "asset_description": {
                                        "market_hash_name": "Rare Darkling",
                                        "tags": [
                                            { "category": "tmw_filter_kind", "internal_name": "f_monster" },
                                            { "category": "tmw_filter_species", "internal_name": "f_m-dark-15" },
                                            { "category": "tmw_filter_rarity", "internal_name": "f_rare" },
                                            { "category": "tmw_filter_variant", "internal_name": "f_normal" }
                                        ]
                                    }
                                },
                                {
                                    "cSellOrders": 5,
                                    "unMinSellSubtotal": 99,
                                    "strMinSellSubtotal": "0.99",
                                    "asset_description": {
                                        "market_hash_name": "Ambiguous Currency Item",
                                        "tags": [
                                            { "category": "tmw_filter_kind", "internal_name": "f_egg" },
                                            { "category": "tmw_filter_egg", "internal_name": "f_egg-x" }
                                        ]
                                    }
                                }
                            ]
                        }
                    })
                };

                let body = payload.to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let proxies = vec![
            ProxySpec::ProxyUrl {
                url: format!("http://{p1_addr}"),
            },
            ProxySpec::ProxyUrl {
                url: format!("http://{p2_addr}"),
            },
            ProxySpec::ProxyUrl {
                url: format!("http://{p3_addr}"),
            },
        ];
        let cfg = MarketScanConfig {
            origin: "http://127.0.0.1:9".to_string(),
            appid: A3_STEAM_APP_ID,
            page_size: 10,
            max_pages: 5,
            page_gap_ms: 0,
            default_currency: 1,
            timeout_ms: 5_000,
            proxy_cooldown_ms: 30_000,
            fetch_app_facets: None,
            cookie_header: None,
        };

        let report = scan_app_market_with_proxies(&proxies, &cfg).await.unwrap();
        p1_task.await.unwrap();
        p2_task.await.unwrap();
        p3_task.await.unwrap();

        assert_eq!(p1_hits.load(Ordering::SeqCst), 1);
        assert_eq!(p2_hits.load(Ordering::SeqCst), 1);
        assert_eq!(p3_hits.load(Ordering::SeqCst), 2);
        assert_eq!(report.pages_scanned, 2);
        assert!(!report.throttled);
        assert_eq!(report.failed_proxies, 2);
        assert_eq!(report.proxy_switches, 2);
        // 10 from page 0 + 1 new valid from page 1 (duplicate Epic Egg 0 dropped, ambiguous dropped)
        assert_eq!(report.items.len(), 11);
        assert!(report.items.iter().all(|i| i.currency_id == 1 && i.sampled_at_ms > 0));
        assert_eq!(report.skipped_unverified_currency, 1);
        assert!(report.currency_ids_seen.contains(&1));
        assert!(report.currency_ids_seen.contains(&3));
    }

    #[tokio::test]
    async fn two_proxies_returning_429_retry_after_1_exit_bounded_without_loop() {
        let p1_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p1_addr = p1_listener.local_addr().unwrap();
        let p1_hits = Arc::new(AtomicUsize::new(0));
        let p1_hits_srv = Arc::clone(&p1_hits);
        let p1_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = p1_listener.accept().await {
                let _ = read_http_request(&mut stream).await;
                p1_hits_srv.fetch_add(1, Ordering::SeqCst);
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let p2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p2_addr = p2_listener.local_addr().unwrap();
        let p2_hits = Arc::new(AtomicUsize::new(0));
        let p2_hits_srv = Arc::clone(&p2_hits);
        let p2_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = p2_listener.accept().await {
                let _ = read_http_request(&mut stream).await;
                p2_hits_srv.fetch_add(1, Ordering::SeqCst);
                // Delay > 1s so proxy 1's Retry-After: 1 cooldown expires before proxy 2 finishes!
                // Even so, per-page tried_for_page MUST bound attempts to <= proxies.len() (2).
                tokio::time::sleep(Duration::from_millis(1_150)).await;
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let proxies = vec![
            ProxySpec::ProxyUrl {
                url: format!("http://{p1_addr}"),
            },
            ProxySpec::ProxyUrl {
                url: format!("http://{p2_addr}"),
            },
        ];
        let mut cfg = MarketScanConfig::default();
        cfg.origin = "http://127.0.0.1:9".to_string();
        cfg.page_size = 10;
        cfg.max_pages = 3;
        cfg.page_gap_ms = 0;
        cfg.timeout_ms = 5_000;

        let report = scan_app_market_with_proxies(&proxies, &cfg).await.unwrap();
        p1_task.await.unwrap();
        p2_task.await.unwrap();

        assert!(report.throttled);
        assert_eq!(report.pages_scanned, 0);
        assert_eq!(p1_hits.load(Ordering::SeqCst), 1);
        assert_eq!(p2_hits.load(Ordering::SeqCst), 1);
        assert_eq!(report.failed_proxies, 2);
    }

    #[tokio::test]
    async fn optional_cookie_header_is_forwarded_only_when_explicitly_set() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let req = read_http_request(&mut stream).await;
                assert!(
                    req.contains("cookie: steamLoginSecure=test-cookie")
                        || req.contains("Cookie: steamLoginSecure=test-cookie"),
                    "expected explicit Cookie header: {req}"
                );
                let body = json!({ "data": { "total_count": 0, "results": [] } }).to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let mut cfg = MarketScanConfig::default();
        cfg.origin = format!("http://{addr}");
        cfg.page_size = 10;
        cfg.max_pages = 1;
        cfg.page_gap_ms = 0;
        cfg.cookie_header = Some("steamLoginSecure=test-cookie".into());
        let report = scan_app_market_with_proxies(&[ProxySpec::Direct], &cfg)
            .await
            .unwrap();
        srv.await.unwrap();
        assert_eq!(report.pages_scanned, 1);
        assert!(!report.throttled);
    }

    #[tokio::test]
    async fn appfacets_dictionary_maps_live_tagless_valve_2026_payloads_deterministically() {
        let facets_body = json!({
            "success": true,
            "facets": {
                "tmw_filter_rarity": {
                    "tags": {
                        "f_epic": { "localized_name": "Epic" },
                        "f_legendary": { "localized_name": "Legendary" },
                        "f_mythic": { "localized_name": "Mythic" }
                    }
                },
                "tmw_filter_element": {
                    "tags": {
                        "f_fire": { "localized_name": "Fire" },
                        "f_spirit": { "localized_name": "Soul" }
                    }
                },
                "tmw_filter_slot": {
                    "tags": {
                        "f_body": { "localized_name": "Heart Charm" },
                        "f_weapon": { "localized_name": "Sword Charm" }
                    }
                },
                "tmw_filter_stars": {
                    "tags": {
                        "f_2": { "localized_name": "★★" },
                        "f_6": { "localized_name": "★★★★★★" }
                    }
                },
                "tmw_filter_egg": {
                    "tags": { "f_egg-m": { "localized_name": "Mythic Egg" } }
                },
                "tmw_filter_bread": {
                    "tags": { "f_exp-bread-xl": { "localized_name": "Experience Bread (XL)" } }
                },
                "tmw_filter_variant": {
                    "tags": {
                        "f_normal": { "localized_name": "Normal" },
                        "f_fierce": { "localized_name": "Fierce (Atk +5%)" }
                    }
                },
                "tmw_filter_species": {
                    "tags": {
                        "f_m-dark-15": { "localized_name": "Voiddrake" },
                        "f_m-nature-20": { "localized_name": "Gaiarex" }
                    }
                }
            }
        })
        .to_string();

        let search_body = json!({
            "data": {
                "start": 0,
                "total_count": 7,
                "results": [
                    { "strHash": "Mythic Egg", "eCurrency": 1, "strMinSellSubtotal": "$1.55", "cSellOrders": 31, "asset_description": { "name_color": "FB6B99", "tags": [] } },
                    { "strHash": "Experience Bread (XL)", "eCurrency": 1, "strMinSellSubtotal": "$0.05", "cSellOrders": 227, "asset_description": { "name_color": "C2A7FF", "tags": [] } },
                    { "strHash": "Phantom Arena Key (Mythic)", "eCurrency": 1, "strMinSellSubtotal": "$0.12", "cSellOrders": 30, "asset_description": { "name_color": "FB6B99", "tags": [] } },
                    { "strHash": "Fire Heart Charm (★★★★★★)", "eCurrency": 1, "strMinSellSubtotal": "$1.44", "cSellOrders": 5, "asset_description": { "name_color": "FB6B99", "tags": [] } },
                    { "strHash": "Voiddrake", "eCurrency": 1, "strMinSellSubtotal": "$0.04", "cSellOrders": 146, "asset_description": { "name_color": "C2A7FF", "tags": [] } },
                    { "strHash": "Fierce Gaiarex", "eCurrency": 1, "strMinSellSubtotal": "$12.48", "cSellOrders": 1, "asset_description": { "name_color": "FB6B99", "tags": [] } },
                    { "strHash": "Unknown Mystery Relic", "eCurrency": 1, "strMinSellSubtotal": "$9.99", "cSellOrders": 1, "asset_description": { "name_color": "FB6B99", "tags": [] } }
                ]
            }
        })
        .to_string();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..2 {
                if let Ok((mut stream, _)) = listener.accept().await {
                    let req = read_http_request(&mut stream).await;
                    let body = if req.contains("/market/appfacets/") {
                        &facets_body
                    } else {
                        &search_body
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            }
        });

        let mut cfg = MarketScanConfig::default();
        cfg.origin = format!("http://{addr}");
        cfg.page_size = 10;
        cfg.max_pages = 1;
        cfg.page_gap_ms = 0;
        cfg.fetch_app_facets = Some(true);
        let report = scan_app_market_with_proxies(&[ProxySpec::Direct], &cfg)
            .await
            .unwrap();
        srv.await.unwrap();

        assert_eq!(report.pages_scanned, 1);
        assert_eq!(report.items.len(), 7);
        let by_hash: BTreeMap<&str, &[String]> = report
            .items
            .iter()
            .map(|i| (i.hash_name.as_str(), i.canonical_keys.as_slice()))
            .collect();
        assert_eq!(by_hash["Mythic Egg"], &["egg:EGG-M".to_string()]);
        assert_eq!(
            by_hash["Experience Bread (XL)"],
            &["bread:EXP-BREAD-XL".to_string()]
        );
        assert_eq!(
            by_hash["Phantom Arena Key (Mythic)"],
            &["arenakey:mythic:spirit".to_string()]
        );
        assert_eq!(
            by_hash["Fire Heart Charm (★★★★★★)"],
            &["equipment:body:fire:star-6".to_string()]
        );
        assert_eq!(
            by_hash["Voiddrake"],
            &[
                "monster:M-DARK-15:epic:normal".to_string(),
                "monster:M-DARK-15:epic".to_string()
            ]
        );
        assert_eq!(
            by_hash["Fierce Gaiarex"],
            &["monster:M-NATURE-20:mythic:fierce".to_string()]
        );
        assert!(by_hash["Unknown Mystery Relic"].is_empty());
    }
}
