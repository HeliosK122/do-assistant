//! Statistics aggregation, CNY FX conversion cache, and 30-day market price-history views.
//!
//! Aligns byte-for-byte with the reused Cyber frontend contracts:
//! - `GET /api/daily-statistics?from=YYYY-MM-DD&to=YYYY-MM-DD`
//! - `GET /api/market-price-history?hours=24|168|720&hash=...`
//!
//! Safety & isolation invariants:
//! - Pure local replay mode (`allow_network = false`) NEVER issues external HTTP calls.
//! - Live pool mode caches FX rates in `<data_dir>/daily-income-fx.json` (6h TTL, atomic rename,
//!   60s retry backoff, >24h `stale` flag). Primary source is Frankfurter (ECB); when a trade uses
//!   a currency not covered by ECB (e.g. KZT/TWD/UAH/VND), falls back to public `open.er-api.com`
//!   only for missing codes. Any still-missing currency fails closed (`cnyFen: null`, counted in
//!   `missingRates`) and is NEVER treated as zero revenue.
//! - All disk I/O runs inside `tokio::task::spawn_blocking` or pure sync helpers invoked from it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use a3_ledger::{MarketSaleLedgerRecord, MarketSalesSyncRecord};
use chrono::{NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::market_history::{china_day_from_ms, normalize_steam_currency_id};

const BEIJING_OFFSET_MS: i64 = 8 * 60 * 60 * 1_000;
const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
const HOUR_MS: i64 = 60 * 60 * 1_000;
const FX_CACHE_TTL_MS: i64 = 6 * HOUR_MS;
const FX_STALE_AFTER_MS: i64 = 24 * HOUR_MS;
const FX_RETRY_BACKOFF_MS: i64 = 60 * 1_000;
const FX_CACHE_FILENAME: &str = "daily-income-fx.json";
const FRANKFURTER_URL: &str = "https://api.frankfurter.dev/v2/rates?base=CNY";
const ER_API_FALLBACK_URL: &str = "https://open.er-api.com/v6/latest/CNY";

/// Valve/Cyber Steam wallet currency code table matching `app/public/market-currency.js`.
pub fn steam_currency_iso_code(currency_id: i64) -> String {
    match normalize_steam_currency_id(currency_id).unwrap_or(currency_id) {
        1 => "USD".into(),
        2 => "GBP".into(),
        3 => "EUR".into(),
        4 => "CHF".into(),
        5 => "RUB".into(),
        6 => "PLN".into(),
        7 => "BRL".into(),
        8 => "JPY".into(),
        9 => "NOK".into(),
        10 => "IDR".into(),
        11 => "MYR".into(),
        12 => "PHP".into(),
        13 => "SGD".into(),
        14 => "THB".into(),
        15 => "VND".into(),
        16 => "KRW".into(),
        17 => "TRY".into(),
        18 => "UAH".into(),
        19 => "MXN".into(),
        20 => "CAD".into(),
        21 => "AUD".into(),
        22 => "NZD".into(),
        23 => "CNY".into(),
        24 => "INR".into(),
        25 => "CLP".into(),
        26 => "PEN".into(),
        27 => "COP".into(),
        28 => "ZAR".into(),
        29 => "HKD".into(),
        30 => "TWD".into(),
        31 => "SAR".into(),
        32 => "AED".into(),
        35 => "ILS".into(),
        37 => "KZT".into(),
        38 => "KWD".into(),
        39 => "QAR".into(),
        40 => "CRC".into(),
        41 => "UYU".into(),
        other => other.to_string(),
    }
}

/// Parses `"YYYY-MM-DD"` into Beijing midnight (`00:00:00+08:00`) epoch milliseconds.
pub fn china_day_start_ms(day: &str) -> Result<i64, String> {
    let trimmed = day.trim();
    if trimmed.len() != 10 {
        return Err("日期格式无效".into());
    }
    let parsed = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .map_err(|_| "日期无效".to_string())?;
    let naive_dt = parsed
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| "日期无效".to_string())?;
    let utc_ms = Utc.from_utc_datetime(&naive_dt).timestamp_millis();
    let start_ms = utc_ms.saturating_sub(BEIJING_OFFSET_MS);
    if china_day_from_ms(start_ms) != trimmed {
        return Err("日期无效".into());
    }
    Ok(start_ms)
}

/// Validates and resolves `[start_ms, end_ms)` for Beijing calendar range `from..=to`.
pub fn resolve_income_range(from: &str, to: &str, now_ms: i64) -> Result<(i64, i64), String> {
    let start = china_day_start_ms(from)?;
    let to_start = china_day_start_ms(to)?;
    let end = to_start.saturating_add(DAY_MS);
    if end <= start || end - start > 366 * DAY_MS {
        return Err("请选择一年以内的有效日期范围".into());
    }
    if to_start > now_ms {
        return Err("请选择今天或过去的日期".into());
    }
    Ok((start, end))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct FxQuote {
    pub rate: f64,
    pub date: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FxRateSnapshot {
    pub source: String,
    pub url: String,
    pub checked_at: i64,
    pub rates: BTreeMap<String, FxQuote>,
}

impl FxRateSnapshot {
    pub fn cny_only(now_ms: i64, source: &str) -> Self {
        let mut rates = BTreeMap::new();
        rates.insert(
            "CNY".into(),
            FxQuote {
                rate: 1.0,
                date: china_day_from_ms(now_ms),
            },
        );
        Self {
            source: source.into(),
            url: "https://frankfurter.dev/".into(),
            checked_at: now_ms,
            rates,
        }
    }

    fn is_valid(&self) -> bool {
        self.checked_at > 0
            && self
                .rates
                .get("CNY")
                .is_some_and(|q| (q.rate - 1.0).abs() < 1e-9)
            && self.rates.iter().all(|(code, q)| {
                code.len() == 3
                    && code.bytes().all(|b| b.is_ascii_uppercase())
                    && q.rate.is_finite()
                    && q.rate > 0.0
                    && q.date.len() == 10
            })
    }
}

/// Reads persisted `<data_dir>/daily-income-fx.json` synchronously (zero network; call inside `spawn_blocking`).
pub fn load_cached_fx_snapshot(data_dir: &Path) -> Option<FxRateSnapshot> {
    read_fx_cache_file(&data_dir.join(FX_CACHE_FILENAME))
}

/// Converts `amount_minor` (in hundredths of major unit) from `from_currency` to `to_currency`
/// using cached CNY-based FX rates (`rate = CNY per 1 unit of currency`).
pub fn convert_minor_between_currencies(
    amount_minor: i64,
    from_currency: i64,
    to_currency: i64,
    fx: Option<&FxRateSnapshot>,
) -> Option<i64> {
    let from_id = normalize_steam_currency_id(from_currency).unwrap_or(from_currency);
    let to_id = normalize_steam_currency_id(to_currency).unwrap_or(to_currency);
    if from_id == to_id {
        return Some(amount_minor);
    }
    let snap = fx?;
    let rate_for = |cid: i64| -> Option<f64> {
        let code = steam_currency_iso_code(cid);
        if code == "CNY" {
            Some(1.0)
        } else {
            snap.rates
                .get(&code)
                .map(|q| q.rate)
                .filter(|r| r.is_finite() && *r > 0.0)
        }
    };
    let from_cny = rate_for(from_id)?;
    let to_cny = rate_for(to_id)?;
    let converted = (amount_minor as f64) * (from_cny / to_cny);
    if !converted.is_finite() {
        return None;
    }
    Some(converted.round() as i64)
}

/// Returns a raised USD-cents export floor for currencies whose Steam Community Market
/// minimum valid buyer price is structurally high (notably `UYU` currency 41 where Steam
/// enforces whole-peso `1.00 UYU` steps → `3.00 UYU ≈ $0.074 USD` minimum buyer price).
/// Returns `None` for normal low-floor currencies (`USD`, `CNY`, `JPY`, etc.) so they stay
/// anchored purely to the pool's configured anchor (e.g. Experience Bread King).
pub fn compute_wallet_min_export_usd_cents(
    currency: i64,
    market_minimum: Option<i64>,
    currency_increment: Option<i64>,
    fx: Option<&FxRateSnapshot>,
) -> Option<i64> {
    let cur = normalize_steam_currency_id(currency).unwrap_or(currency);
    let step = match (market_minimum, currency_increment) {
        (Some(m), Some(inc)) if m >= 1 && inc >= 1 => m.max(inc),
        (Some(m), None) if m >= 1 => m,
        (None, Some(inc)) if inc >= 1 => inc,
        _ if cur == 41 => 100, // Steam UYU whole-peso step = 1.00 UYU
        _ => return None,
    };
    // Steam minimum buyer price = seller(step) + steam_fee(step) + pub_fee(step) = 3 * step.
    let min_buyer_minor = step.saturating_mul(3);
    let usd_cents_f = if cur == 1 {
        min_buyer_minor as f64
    } else if let Some(snap) = fx {
        let code = steam_currency_iso_code(cur);
        let cur_cny = if code == "CNY" {
            Some(1.0)
        } else {
            snap.rates
                .get(&code)
                .map(|q| q.rate)
                .filter(|r| r.is_finite() && *r > 0.0)
        };
        let usd_cny = snap
            .rates
            .get("USD")
            .map(|q| q.rate)
            .filter(|r| r.is_finite() && *r > 0.0);
        match (cur_cny, usd_cny) {
            (Some(c), Some(u)) => (min_buyer_minor as f64) * (c / u),
            _ if cur == 41 => (min_buyer_minor as f64) * 0.025, // conservative fallback 1 UYU ≈ $0.025
            _ => return None,
        }
    } else if cur == 41 {
        (min_buyer_minor as f64) * 0.025
    } else {
        return None;
    };
    if !usd_cents_f.is_finite() || usd_cents_f <= 6.0 {
        return None;
    }
    // Ceil to integer USD cents + 1 cent cushion so exported items can realistically clear above the floor.
    Some((usd_cents_f.ceil() as i64).saturating_add(1))
}

#[derive(Default)]
struct FxCacheState {
    snapshot: Option<FxRateSnapshot>,
    retry_after_ms: i64,
    loaded_from_disk: bool,
}

/// Async-safe FX rate cache with 6h TTL, atomic disk persistence, and optional open.er-api fallback
/// for non-ECB currencies (such as KZT, TWD, UAH, VND).
pub struct FxRateService {
    state: Mutex<FxCacheState>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl Default for FxRateService {
    fn default() -> Self {
        Self {
            state: Mutex::new(FxCacheState::default()),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }
}

impl FxRateService {
    pub async fn get_rates(
        &self,
        data_dir: &Path,
        needed_currencies: &BTreeSet<String>,
        allow_network: bool,
        now_ms: i64,
    ) -> Result<FxRateSnapshot, String> {
        if !allow_network {
            return Ok(FxRateSnapshot::cny_only(now_ms, "本地快照"));
        }

        let needs_foreign = needed_currencies.iter().any(|c| c != "CNY");

        // Lazy load persisted FX cache from disk once via spawn_blocking.
        let need_disk_load = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            !guard.loaded_from_disk
        };
        if need_disk_load {
            let fx_path = data_dir.join(FX_CACHE_FILENAME);
            let loaded = tokio::task::spawn_blocking(move || read_fx_cache_file(&fx_path))
                .await
                .ok()
                .flatten();
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.loaded_from_disk {
                guard.loaded_from_disk = true;
                if let Some(snap) = loaded {
                    guard.snapshot = Some(snap);
                }
            }
        }

        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(snap) = guard.snapshot.as_ref() {
                let fresh = now_ms.saturating_sub(snap.checked_at) < FX_CACHE_TTL_MS;
                let has_all_needed = needed_currencies
                    .iter()
                    .all(|c| c == "CNY" || snap.rates.contains_key(c));
                if fresh && has_all_needed {
                    return Ok(snap.clone());
                }
                if now_ms < guard.retry_after_ms {
                    return Ok(snap.clone());
                }
            } else if now_ms < guard.retry_after_ms {
                if !needs_foreign {
                    return Ok(FxRateSnapshot::cny_only(now_ms, "Frankfurter"));
                }
                return Ok(FxRateSnapshot::cny_only(now_ms, "Frankfurter（暂不可用）"));
            }
        }

        // When no foreign-currency trades exist yet, never block the UI on external FX latency:
        // return cached/CNY snapshot immediately and pre-warm FX in the background.
        if !needs_foreign {
            let fallback = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .snapshot
                    .clone()
                    .unwrap_or_else(|| FxRateSnapshot::cny_only(now_ms, "Frankfurter"))
            };
            return Ok(fallback);
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        // Re-check after acquiring single-flight refresh lock.
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(snap) = guard.snapshot.as_ref() {
                let fresh = now_ms.saturating_sub(snap.checked_at) < FX_CACHE_TTL_MS;
                let has_all_needed = needed_currencies
                    .iter()
                    .all(|c| c == "CNY" || snap.rates.contains_key(c));
                if fresh && has_all_needed {
                    return Ok(snap.clone());
                }
            }
        }

        match fetch_live_fx_rates(needed_currencies, now_ms).await {
            Ok(snap) => {
                let fx_path = data_dir.join(FX_CACHE_FILENAME);
                let to_write = snap.clone();
                let _ = tokio::task::spawn_blocking(move || write_fx_cache_file(&fx_path, &to_write))
                    .await;
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.snapshot = Some(snap.clone());
                guard.retry_after_ms = 0;
                Ok(snap)
            }
            Err(_) => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.retry_after_ms = now_ms.saturating_add(FX_RETRY_BACKOFF_MS);
                if let Some(existing) = guard.snapshot.clone() {
                    return Ok(existing);
                }
                Ok(FxRateSnapshot::cny_only(now_ms, "Frankfurter（暂不可用）"))
            }
        }
    }
}

fn read_fx_cache_file(path: &Path) -> Option<FxRateSnapshot> {
    let bytes = std::fs::read(path).ok()?;
    let snap: FxRateSnapshot = serde_json::from_slice(&bytes).ok()?;
    snap.is_valid().then_some(snap)
}

fn write_fx_cache_file(path: &Path, snap: &FxRateSnapshot) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec(snap)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, data)?;
    if let Err(_) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(path);
        std::fs::rename(&tmp, path)?;
    }
    Ok(())
}

/// Parses Frankfurter v2 `GET /v2/rates?base=CNY` response array into CNY-per-unit quotes.
pub fn parse_frankfurter_v2_rates(payload: &Value, now_ms: i64) -> Result<BTreeMap<String, FxQuote>, String> {
    let arr = payload
        .as_array()
        .ok_or_else(|| "Frankfurter 汇率格式无效".to_string())?;
    let mut rates = BTreeMap::new();
    rates.insert(
        "CNY".into(),
        FxQuote {
            rate: 1.0,
            date: china_day_from_ms(now_ms),
        },
    );
    for item in arr {
        let base = item.get("base").and_then(Value::as_str).unwrap_or("");
        let quote = item.get("quote").and_then(Value::as_str).unwrap_or("");
        let date = item.get("date").and_then(Value::as_str).unwrap_or("");
        let raw_rate = item.get("rate").and_then(Value::as_f64).unwrap_or(0.0);
        if base == "CNY"
            && quote.len() == 3
            && quote.bytes().all(|b| b.is_ascii_uppercase())
            && raw_rate.is_finite()
            && raw_rate > 0.0
            && date.len() == 10
        {
            rates.insert(
                quote.to_string(),
                FxQuote {
                    rate: 1.0 / raw_rate,
                    date: date.to_string(),
                },
            );
        }
    }
    if rates.len() < 2 {
        return Err("Frankfurter 汇率数据不足".into());
    }
    Ok(rates)
}

/// Parses `https://open.er-api.com/v6/latest/CNY` fallback response for non-ECB currencies.
pub fn parse_er_api_fallback_rates(
    payload: &Value,
    now_ms: i64,
) -> Result<BTreeMap<String, FxQuote>, String> {
    if payload.get("result").and_then(Value::as_str) != Some("success") {
        return Err("ExchangeRate-API 响应未成功".into());
    }
    let rates_obj = payload
        .get("rates")
        .and_then(Value::as_object)
        .ok_or_else(|| "ExchangeRate-API 缺少 rates 字段".to_string())?;
    let date = payload
        .get("time_last_update_unix")
        .and_then(Value::as_i64)
        .map(|s| china_day_from_ms(s.saturating_mul(1_000)))
        .unwrap_or_else(|| china_day_from_ms(now_ms));
    let mut out = BTreeMap::new();
    for (code, val) in rates_obj {
        let raw_rate = val.as_f64().unwrap_or(0.0);
        if code.len() == 3
            && code.bytes().all(|b| b.is_ascii_uppercase())
            && raw_rate.is_finite()
            && raw_rate > 0.0
        {
            out.insert(
                code.clone(),
                FxQuote {
                    rate: 1.0 / raw_rate,
                    date: date.clone(),
                },
            );
        }
    }
    Ok(out)
}

async fn fetch_live_fx_rates(
    needed_currencies: &BTreeSet<String>,
    now_ms: i64,
) -> Result<FxRateSnapshot, String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| format!("FX HTTP client init failed: {e}"))?;

    let mut source = "Frankfurter".to_string();
    let mut rates = match client.get(FRANKFURTER_URL).send().await {
        Ok(resp) if resp.status().is_success() => {
            let val: Value = resp
                .json()
                .await
                .map_err(|e| format!("Frankfurter JSON decode failed: {e}"))?;
            parse_frankfurter_v2_rates(&val, now_ms)?
        }
        _ => {
            // If Frankfurter itself failed, attempt open.er-api fallback directly.
            let resp = client
                .get(ER_API_FALLBACK_URL)
                .send()
                .await
                .map_err(|e| format!("FX fallback request failed: {e}"))?;
            if !resp.status().is_success() {
                return Err(format!("FX fallback HTTP {}", resp.status()));
            }
            let val: Value = resp
                .json()
                .await
                .map_err(|e| format!("FX fallback JSON decode failed: {e}"))?;
            let mut fallback = parse_er_api_fallback_rates(&val, now_ms)?;
            fallback.insert(
                "CNY".into(),
                FxQuote {
                    rate: 1.0,
                    date: china_day_from_ms(now_ms),
                },
            );
            if fallback.len() < 2 {
                return Err("汇率数据无效".into());
            }
            return Ok(FxRateSnapshot {
                source: "ExchangeRate-API".into(),
                url: "https://www.exchangerate-api.com/".into(),
                checked_at: now_ms,
                rates: fallback,
            });
        }
    };

    // Option A: supplement ONLY missing non-ECB currencies (e.g. KZT/TWD/UAH/VND) from open.er-api.com.
    let missing_non_ecb = needed_currencies
        .iter()
        .any(|c| c != "CNY" && !rates.contains_key(c));
    if missing_non_ecb {
        if let Ok(resp) = client.get(ER_API_FALLBACK_URL).send().await {
            if resp.status().is_success() {
                if let Ok(val) = resp.json::<Value>().await {
                    if let Ok(extra) = parse_er_api_fallback_rates(&val, now_ms) {
                        let mut added_any = false;
                        for (code, quote) in extra {
                            if !rates.contains_key(&code) {
                                rates.insert(code, quote);
                                added_any = true;
                            }
                        }
                        if added_any {
                            source = "Frankfurter + ExchangeRate-API".into();
                        }
                    }
                }
            }
        }
    }

    Ok(FxRateSnapshot {
        source,
        url: "https://frankfurter.dev/".into(),
        checked_at: now_ms,
        rates,
    })
}

#[derive(Debug, Clone)]
pub struct StatisticsAccountInfo {
    pub profile: String,
    pub steam_id: String,
    pub label: String,
    pub connected: bool,
    pub sync: Option<MarketSalesSyncRecord>,
}

/// Builds the exact JSON payload expected by Cyber's `daily-income.js` (`/api/daily-statistics`).
pub fn build_daily_statistics_view(
    trades: &[MarketSaleLedgerRecord],
    accounts: &[StatisticsAccountInfo],
    fx: &FxRateSnapshot,
    from: &str,
    to: &str,
    now_ms: i64,
) -> Result<Value, String> {
    let (start, end) = resolve_income_range(from, to, now_ms)?;
    let duration_minutes = ((end - start) as f64) / 60_000.0;

    let name_by_sid: BTreeMap<&str, &str> = accounts
        .iter()
        .map(|a| (a.steam_id.as_str(), a.label.as_str()))
        .collect();

    struct ConvertedRow {
        id: String,
        steamid: String,
        account: String,
        name: String,
        sold_at: i64,
        state: String,
        amount: i64,
        seller_fen: i64,
        currency: String,
        cny_fen: Option<i64>,
        rate: Option<f64>,
        rate_date: String,
    }

    let mut rows: Vec<ConvertedRow> = trades
        .iter()
        .filter(|t| {
            name_by_sid.contains_key(t.steam_id.as_str())
                && t.sold_at_ms >= start
                && t.sold_at_ms < end
                && matches!(t.state.as_str(), "sold" | "sold_held")
        })
        .map(|t| {
            let cur_code = steam_currency_iso_code(t.currency);
            let (rate_opt, rate_date) = if cur_code == "CNY" {
                (Some(1.0), from.to_string())
            } else if let Some(q) = fx.rates.get(&cur_code) {
                (Some(q.rate), q.date.clone())
            } else {
                (None, from.to_string())
            };
            let cny_fen = rate_opt.and_then(|r| {
                if r.is_finite() && r > 0.0 && t.seller_fen >= 0 {
                    let v = (t.seller_fen as f64 * r).round();
                    if v.is_finite() && v >= 0.0 && v <= (i64::MAX as f64) {
                        Some(v as i64)
                    } else {
                        None
                    }
                } else {
                    None
                }
            });
            let display_name = if !t.item_name.trim().is_empty() {
                t.item_name.clone()
            } else if !t.market_hash_name.trim().is_empty() {
                t.market_hash_name.clone()
            } else {
                "Traymon 物品".into()
            };
            ConvertedRow {
                id: t.trade_id.clone(),
                steamid: t.steam_id.clone(),
                account: name_by_sid
                    .get(t.steam_id.as_str())
                    .copied()
                    .unwrap_or(&t.steam_id)
                    .to_string(),
                name: display_name,
                sold_at: t.sold_at_ms,
                state: t.state.clone(),
                amount: t.amount.max(1),
                seller_fen: t.seller_fen,
                currency: cur_code,
                cny_fen,
                rate: rate_opt,
                rate_date,
            }
        })
        .collect();

    rows.sort_by(|a, b| a.sold_at.cmp(&b.sold_at).then_with(|| a.id.cmp(&b.id)));

    let mut total_fen: i64 = 0;
    let mut held_fen: i64 = 0;
    let mut curve = vec![json!({ "minute": 0.0, "cnyFen": 0 })];
    for r in &rows {
        if let Some(cny) = r.cny_fen {
            total_fen = total_fen.saturating_add(cny);
            if r.state == "sold_held" {
                held_fen = held_fen.saturating_add(cny);
            }
            let minute = ((r.sold_at - start) as f64) / 60_000.0;
            curve.push(json!({ "minute": minute, "cnyFen": total_fen }));
        }
    }
    let elapsed_min = (((now_ms - start).max(0)) as f64 / 60_000.0).min(duration_minutes);
    curve.push(json!({ "minute": elapsed_min, "cnyFen": total_fen }));

    let count: i64 = rows.iter().map(|r| r.amount).sum();
    let missing_rates = rows.iter().filter(|r| r.cny_fen.is_none()).count();
    let available_fen = total_fen.saturating_sub(held_fen);

    let coverage_target_through = end.min(now_ms).saturating_sub(15 * 60 * 1_000);
    let mut coverage = Vec::with_capacity(accounts.len());
    let mut all_complete = !accounts.is_empty();
    for acct in accounts {
        let sync = acct.sync.as_ref();
        let covered_from = sync.and_then(|s| s.covered_from_ms);
        let covered_through = sync.and_then(|s| s.covered_through_ms);
        let last_checked_at = sync.and_then(|s| s.last_checked_at_ms);
        let is_complete = sync.is_some_and(|s| {
            s.complete
                && s.covered_from_ms.is_some_and(|cf| cf <= start)
                && s.covered_through_ms
                    .is_some_and(|ct| ct >= coverage_target_through)
        });
        if !is_complete {
            all_complete = false;
        }
        let message = sync
            .map(|s| s.message.clone())
            .unwrap_or_else(|| "等待首次成交历史同步".into());
        coverage.push(json!({
            "steamid": acct.steam_id,
            "label": acct.label,
            "connected": acct.connected,
            "from": covered_from,
            "through": covered_through,
            "lastCheckedAt": last_checked_at,
            "message": message,
            "complete": is_complete,
        }));
    }

    rows.reverse();
    let rows_json: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.id,
                "steamid": r.steamid,
                "account": r.account,
                "name": r.name,
                "soldAt": r.sold_at,
                "state": r.state,
                "amount": r.amount,
                "sellerFen": r.seller_fen,
                "currency": r.currency,
                "cnyFen": r.cny_fen,
                "rate": r.rate,
                "rateDate": r.rate_date,
            })
        })
        .collect();

    let fx_stale = now_ms.saturating_sub(fx.checked_at) > FX_STALE_AFTER_MS;

    Ok(json!({
        "date": from,
        "from": from,
        "to": to,
        "durationMinutes": duration_minutes,
        "timeZone": "Asia/Shanghai",
        "generatedAt": now_ms,
        "totalFen": total_fen,
        "heldFen": held_fen,
        "availableFen": available_fen,
        "count": count,
        "missingRates": missing_rates,
        "complete": all_complete,
        "coverage": coverage,
        "curve": curve,
        "rows": rows_json,
        "fx": {
            "source": fx.source,
            "url": fx.url,
            "checkedAt": fx.checked_at,
            "stale": fx_stale,
            "rates": fx.rates,
        },
    }))
}

fn price_series_window(points: &[(i64, i64)], from: i64, to: i64) -> Vec<(i64, i64)> {
    let mut source: Vec<(i64, i64)> = points
        .iter()
        .copied()
        .filter(|&(at, minor)| at > 0 && minor > 0)
        .collect();
    source.sort_unstable_by_key(|&(at, _)| at);
    let inside: Vec<(i64, i64)> = source.into_iter().filter(|&(at, _)| at <= to).collect();
    match inside.iter().position(|&(at, _)| at >= from) {
        None => inside.last().copied().into_iter().collect(),
        Some(0) => inside,
        Some(first) => inside[first - 1..].to_vec(),
    }
}

fn basket_min_minor_for_currency(currency: i64) -> i64 {
    match normalize_steam_currency_id(currency).unwrap_or(currency) {
        23 => 30,  // CNY >= ¥0.30 (same as Cyber)
        8 => 100,  // JPY >= ¥1.00 (100 minor)
        16 => 100, // KRW
        _ => 3,    // USD/EUR/GBP >= $0.03 (includes Bread King at $0.06 = 6)
    }
}

fn build_price_index_json(
    history: &BTreeMap<String, Vec<(i64, i64)>>,
    weights: &BTreeMap<String, u64>,
    currency: i64,
    from: i64,
    to: i64,
    bucket_ms: i64,
) -> Option<Value> {
    if from >= to {
        return None;
    }
    let min_minor = basket_min_minor_for_currency(currency);

    struct WeightedItem {
        weight: f64,
        base_fen: f64,
        last_fen: f64,
    }

    // A fixed basket can only be valued once every included product has a quote.
    let mut covered_from = from;
    let mut basket = Vec::new();
    for (hash, points) in history {
        let w = weights.get(hash).copied().unwrap_or(0);
        if w == 0 {
            continue;
        }
        let mut source: Vec<(i64, i64)> = points
            .iter()
            .copied()
            .filter(|&(at, minor)| at > 0 && minor > 0 && at <= to)
            .collect();
        source.sort_unstable_by_key(|&(at, _)| at);
        let Some(&(_, latest_minor)) = source.last() else {
            continue;
        };
        if latest_minor < min_minor {
            continue;
        }
        covered_from = covered_from.max(source[0].0);
        basket.push((w, source));
    }
    if basket.is_empty() {
        return None;
    }

    let mut weighted = Vec::with_capacity(basket.len());
    let mut items_weighted_u64: u64 = 0;
    let mut flat_events: Vec<(i64, f64, usize)> = Vec::new();
    for (idx, (w, quotes)) in basket.into_iter().enumerate() {
        let first_change = quotes.partition_point(|&(at, _)| at <= covered_from);
        let base_fen = quotes[first_change - 1].1 as f64;
        weighted.push(WeightedItem {
            weight: w as f64,
            base_fen,
            last_fen: base_fen,
        });
        items_weighted_u64 = items_weighted_u64.saturating_add(w);
        for &(at, fen) in &quotes[first_change..] {
            flat_events.push((at, fen as f64, idx));
        }
    }
    let base_weight = items_weighted_u64 as f64;
    flat_events.sort_by_key(|&(at, _, _)| at);

    let step = bucket_ms.max(60_000);
    let mut ticks = Vec::new();
    let mut cur_t = covered_from.saturating_add(step);
    while cur_t < to {
        ticks.push(cur_t);
        cur_t = cur_t.saturating_add(step);
    }
    if covered_from < to {
        ticks.push(to);
    }

    let mut samples: Vec<Value> = Vec::with_capacity(ticks.len() + 1);
    samples.push(json!([covered_from, 100.0]));
    let mut numerator = base_weight;
    let mut ev_idx = 0usize;
    let mut high = 100.0f64;
    let mut low = 100.0f64;
    let mut current = 100.0f64;

    for at in ticks {
        while ev_idx < flat_events.len() && flat_events[ev_idx].0 <= at {
            let (_, fen, item_idx) = flat_events[ev_idx];
            ev_idx += 1;
            let item = &mut weighted[item_idx];
            numerator += item.weight * (fen / item.base_fen - item.last_fen / item.base_fen);
            item.last_fen = fen;
        }
        let val = ((numerator / base_weight) * 10_000.0).round() / 100.0;
        current = val;
        if val > high {
            high = val;
        }
        if val < low {
            low = val;
        }
        samples.push(json!([at, val]));
    }

    Some(json!({
        "base": 100,
        "coveredFrom": covered_from,
        "current": current,
        "changePercent": ((current - 100.0) * 100.0).round() / 100.0,
        "high": high,
        "low": low,
        "productsIncluded": weighted.len(),
        "itemsWeighted": items_weighted_u64,
        "method": "inventory-quantity",
        "series": samples,
    }))
}

/// Builds the exact JSON payload expected by Cyber's `price-history.js` (`/api/market-price-history`).
pub fn build_price_history_view(
    history: &BTreeMap<String, Vec<(i64, i64)>>,
    active_weights: &BTreeMap<String, u64>,
    currency: i64,
    hours: i64,
    selected_hash: &str,
    now_ms: i64,
) -> Result<Value, String> {
    if !matches!(hours, 24 | 168 | 720) {
        return Err("价格曲线时间范围无效".into());
    }
    if selected_hash.len() > 500 {
        return Err("价格曲线商品标识无效".into());
    }
    let norm_cur = normalize_steam_currency_id(currency).unwrap_or(23);
    let from = now_ms.saturating_sub(hours.saturating_mul(HOUR_MS));
    let bucket_ms = match hours {
        24 => 15 * 60 * 1_000,
        168 => HOUR_MS,
        _ => 6 * HOUR_MS,
    };

    // Match Cyber: prefer active inventory/listing counts; fall back to equal-weight across all scanned items.
    let mut weights: BTreeMap<String, u64> = active_weights
        .iter()
        .filter(|(k, &v)| v > 0 && history.contains_key(k.as_str()))
        .map(|(k, &v)| (k.clone(), v))
        .collect();
    if weights.is_empty() {
        for hash in history.keys() {
            weights.insert(hash.clone(), 1);
        }
    }

    let index = build_price_index_json(history, &weights, norm_cur, from, now_ms, bucket_ms);

    struct ProductSummary {
        hash: String,
        active: bool,
        latest_fen: i64,
        latest_at: i64,
        change_fen: i64,
        change_percent: f64,
        high_fen: i64,
        low_fen: i64,
        samples: usize,
        series: Vec<(i64, i64)>,
    }

    let mut summaries: Vec<ProductSummary> = Vec::with_capacity(history.len());
    for (hash, points) in history {
        let series = price_series_window(points, from, now_ms);
        let Some(&(latest_at, latest_fen)) = series.last() else {
            continue;
        };
        let first_fen = series.first().map(|&(_, m)| m).unwrap_or(latest_fen);
        let high_fen = series.iter().map(|&(_, m)| m).max().unwrap_or(latest_fen);
        let low_fen = series.iter().map(|&(_, m)| m).min().unwrap_or(latest_fen);
        let change_fen = latest_fen.saturating_sub(first_fen);
        let change_percent = if first_fen > 0 {
            ((change_fen as f64) / (first_fen as f64)) * 100.0
        } else {
            0.0
        };
        let is_active = active_weights.get(hash).copied().unwrap_or(0) > 0;
        summaries.push(ProductSummary {
            hash: hash.clone(),
            active: is_active,
            latest_fen,
            latest_at,
            change_fen,
            change_percent,
            high_fen,
            low_fen,
            samples: series.len(),
            series,
        });
    }

    summaries.sort_by(|a, b| {
        b.active
            .cmp(&a.active)
            .then_with(|| b.latest_at.cmp(&a.latest_at))
            .then_with(|| a.hash.cmp(&b.hash))
    });

    let products: Vec<Value> = summaries
        .iter()
        .map(|s| {
            json!({
                "hash": s.hash,
                "name": s.hash,
                "active": s.active,
                "latestFen": s.latest_fen,
                "latestAt": s.latest_at,
                "changeFen": s.change_fen,
                "changePercent": s.change_percent,
                "highFen": s.high_fen,
                "lowFen": s.low_fen,
                "samples": s.samples,
                "hasHistory": s.series.len() > 1,
            })
        })
        .collect();

    let product = if selected_hash.is_empty() {
        Value::Null
    } else if let Some(s) = summaries.iter().find(|s| s.hash == selected_hash) {
        let series_json: Vec<Value> = s.series.iter().map(|&(t, m)| json!([t, m])).collect();
        json!({
            "hash": s.hash,
            "name": s.hash,
            "active": s.active,
            "currency": norm_cur,
            "latestFen": s.latest_fen,
            "latestAt": s.latest_at,
            "changeFen": s.change_fen,
            "changePercent": s.change_percent,
            "highFen": s.high_fen,
            "lowFen": s.low_fen,
            "samples": s.samples,
            "series": series_json,
        })
    } else {
        Value::Null
    };

    Ok(json!({
        "generatedAt": now_ms,
        "hours": hours,
        "currency": norm_cur,
        "from": from,
        "to": now_ms,
        "index": index,
        "products": products,
        "product": product,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_statistics_converts_multi_currency_tracks_missing_fx_and_builds_step_curve() {
        let day_start = china_day_start_ms("2026-11-29").unwrap();
        let now_ms = day_start + 3 * HOUR_MS;
        let accounts = vec![
            StatisticsAccountInfo {
                profile: "m-76561190000001001".into(),
                steam_id: "76561190000001001".into(),
                label: "acct-jpy".into(),
                connected: true,
                sync: Some(MarketSalesSyncRecord {
                    profile: "m-76561190000001001".into(),
                    steam_id: "76561190000001001".into(),
                    last_checked_at_ms: Some(now_ms),
                    covered_from_ms: Some(day_start),
                    covered_through_ms: Some(now_ms),
                    complete: true,
                    message: "已同步".into(),
                    updated_at_ms: now_ms,
                }),
            },
            StatisticsAccountInfo {
                profile: "m-76561190000001002".into(),
                steam_id: "76561190000001002".into(),
                label: "acct-kzt".into(),
                connected: true,
                sync: None,
            },
        ];

        let trades = vec![
            MarketSaleLedgerRecord {
                trade_id: "76561190000001001:p1".into(),
                profile: "m-76561190000001001".into(),
                steam_id: "76561190000001001".into(),
                purchase_id: "p1".into(),
                listing_id: "l1".into(),
                asset_id: "a1".into(),
                market_hash_name: "Nature Heart Charm (★★★)".into(),
                item_name: "Nature Heart Charm (★★★)".into(),
                amount: 1,
                currency: 8, // JPY
                seller_fen: 1000, // ¥10 JPY
                fee_fen: Some(400),
                buyer_fen: Some(1400),
                sold_at_ms: day_start + 60 * 60_000,
                day: "2026-11-29".into(),
                state: "sold".into(),
                first_seen_at_ms: day_start + 60 * 60_000,
                checked_at_ms: now_ms,
            },
            MarketSaleLedgerRecord {
                trade_id: "76561190000001002:p2".into(),
                profile: "m-76561190000001002".into(),
                steam_id: "76561190000001002".into(),
                purchase_id: "p2".into(),
                listing_id: "l2".into(),
                asset_id: "a2".into(),
                market_hash_name: "Experience Bread (King)".into(),
                item_name: "Experience Bread (King)".into(),
                amount: 1,
                currency: 37, // KZT (missing from fx below -> fail-closed missingRates=1)
                seller_fen: 2500,
                fee_fen: Some(375),
                buyer_fen: Some(2875),
                sold_at_ms: day_start + 90 * 60_000,
                day: "2026-11-29".into(),
                state: "sold_held".into(),
                first_seen_at_ms: day_start + 90 * 60_000,
                checked_at_ms: now_ms,
            },
        ];

        let mut fx = FxRateSnapshot::cny_only(now_ms, "Frankfurter");
        fx.rates.insert(
            "JPY".into(),
            FxQuote {
                rate: 0.048,
                date: "2026-11-28".into(),
            },
        );

        let view = build_daily_statistics_view(&trades, &accounts, &fx, "2026-11-29", "2026-11-29", now_ms)
            .unwrap();
        assert_eq!(view["totalFen"], 48); // round(1000 * 0.048) = 48 CNY fen
        assert_eq!(view["availableFen"], 48);
        assert_eq!(view["heldFen"], 0);
        assert_eq!(view["count"], 2);
        assert_eq!(view["missingRates"], 1);
        assert_eq!(view["complete"], false); // acct-kzt has no sync metadata
        assert_eq!(view["rows"].as_array().unwrap().len(), 2);
        assert!(view["rows"][0]["cnyFen"].is_null()); // newest first (p2)
        assert_eq!(view["rows"][1]["cnyFen"], 48);
        assert_eq!(view["curve"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn fx_parsers_extract_frankfurter_and_er_api_fallback() {
        let now_ms = 1_795_890_000_000;
        let ff = json!([
            { "base": "CNY", "quote": "USD", "rate": 0.14, "date": "2026-11-28" },
            { "base": "CNY", "quote": "JPY", "rate": 21.0, "date": "2026-11-28" }
        ]);
        let rates = parse_frankfurter_v2_rates(&ff, now_ms).unwrap();
        assert!((rates["USD"].rate - (1.0 / 0.14)).abs() < 1e-6);
        assert!((rates["JPY"].rate - (1.0 / 21.0)).abs() < 1e-6);

        let er = json!({
            "result": "success",
            "time_last_update_unix": 1795824000,
            "rates": { "KZT": 68.5, "TWD": 4.45 }
        });
        let extra = parse_er_api_fallback_rates(&er, now_ms).unwrap();
        assert!((extra["KZT"].rate - (1.0 / 68.5)).abs() < 1e-6);
        assert!((extra["TWD"].rate - (1.0 / 4.45)).abs() < 1e-6);
    }

    #[test]
    fn price_history_view_builds_usd_index_including_bread_king_and_product_series() {
        let now_ms = 1_795_890_000_000;
        let mut history = BTreeMap::new();
        history.insert(
            "Experience Bread (King)".to_string(),
            vec![
                (now_ms - 12 * HOUR_MS, 6),
                (now_ms - 6 * HOUR_MS, 9),
                (now_ms - HOUR_MS, 12),
            ],
        );
        let mut weights = BTreeMap::new();
        weights.insert("Experience Bread (King)".to_string(), 10);

        let view = build_price_history_view(
            &history,
            &weights,
            1, // USD
            24,
            "Experience Bread (King)",
            now_ms,
        )
        .unwrap();
        assert_eq!(view["currency"], 1);
        assert_eq!(view["index"]["productsIncluded"], 1);
        assert_eq!(view["index"]["itemsWeighted"], 10);
        assert_eq!(view["index"]["current"], 200.0); // 6 -> 12 = +100% -> index 200
        assert_eq!(view["index"]["coveredFrom"], now_ms - 12 * HOUR_MS);
        assert_eq!(
            view["index"]["series"][0],
            json!([now_ms - 12 * HOUR_MS, 100.0])
        );
        assert_eq!(view["product"]["latestFen"], 12);
        assert_eq!(view["product"]["changeFen"], 6);
        assert_eq!(view["product"]["highFen"], 12);
        assert_eq!(view["product"]["lowFen"], 6);
        assert_eq!(view["product"]["samples"], 3);
    }

    #[test]
    fn fixed_basket_starts_when_all_items_have_quotes_and_rebases_the_early_item() {
        let history = BTreeMap::from([
            (
                "early".into(),
                vec![(HOUR_MS, 5), (3 * HOUR_MS, 10), (5 * HOUR_MS, 20)],
            ),
            ("late".into(), vec![(4 * HOUR_MS, 20)]),
        ]);
        let weights = BTreeMap::from([("early".into(), 1), ("late".into(), 3)]);
        let index =
            build_price_index_json(&history, &weights, 1, 2 * HOUR_MS, 5 * HOUR_MS, HOUR_MS)
                .unwrap();
        assert_eq!(index["coveredFrom"], 4 * HOUR_MS);
        assert_eq!(
            index["series"],
            json!([[4 * HOUR_MS, 100.0], [5 * HOUR_MS, 125.0]])
        );

        // If both items were already observed, the requested window is fully covered.
        let start = 4 * HOUR_MS + 1;
        let covered =
            build_price_index_json(&history, &weights, 1, start, 5 * HOUR_MS, HOUR_MS).unwrap();
        assert_eq!(
            covered["series"],
            json!([[start, 100.0], [5 * HOUR_MS, 125.0]])
        );

        // A first shared quote at the right edge is a single valuation.
        let last = build_price_index_json(&history, &weights, 1, 2 * HOUR_MS, 4 * HOUR_MS, HOUR_MS)
            .unwrap();
        assert_eq!(last["series"], json!([[4 * HOUR_MS, 100.0]]));
    }

    #[test]
    fn uyu_high_floor_export_guard_and_cross_currency_conversion() {
        let mut rates = BTreeMap::new();
        rates.insert(
            "CNY".to_string(),
            FxQuote {
                rate: 1.0,
                date: "2026-11-29".into(),
            },
        );
        rates.insert(
            "USD".to_string(),
            FxQuote {
                rate: 7.2,
                date: "2026-11-29".into(),
            },
        );
        rates.insert(
            "JPY".to_string(),
            FxQuote {
                rate: 0.048,
                date: "2026-11-29".into(),
            },
        );
        rates.insert(
            "UYU".to_string(),
            FxQuote {
                rate: 0.175,
                date: "2026-11-29".into(),
            },
        );
        let fx = FxRateSnapshot {
            source: "test".into(),
            url: "".into(),
            checked_at: 1_795_900_000_000,
            rates,
        };
        assert_eq!(
            compute_wallet_min_export_usd_cents(41, Some(100), Some(100), Some(&fx)),
            Some(9)
        );
        assert_eq!(
            compute_wallet_min_export_usd_cents(41, None, None, None),
            Some(9)
        );
        assert_eq!(
            compute_wallet_min_export_usd_cents(1, Some(1), Some(1), Some(&fx)),
            None
        );
        assert_eq!(
            compute_wallet_min_export_usd_cents(8, Some(100), Some(100), Some(&fx)),
            None
        );
        assert_eq!(
            compute_wallet_min_export_usd_cents(23, Some(1), Some(1), Some(&fx)),
            None
        );
        // $0.10 USD -> CNY: 10 * 7.2 = 72 fen
        assert_eq!(
            convert_minor_between_currencies(10, 1, 23, Some(&fx)),
            Some(72)
        );
        // $0.10 USD -> JPY: 10 * 7.2 / 0.048 = 1500 minor (15.00 JPY)
        assert_eq!(
            convert_minor_between_currencies(10, 1, 8, Some(&fx)),
            Some(1500)
        );
        // $0.10 USD -> UYU: 10 * 7.2 / 0.175 = 411 minor (4.11 UYU)
        assert_eq!(
            convert_minor_between_currencies(10, 1, 41, Some(&fx)),
            Some(411)
        );
        // Same currency works even without FX snapshot
        assert_eq!(convert_minor_between_currencies(13, 1, 1, None), Some(13));
    }
}
