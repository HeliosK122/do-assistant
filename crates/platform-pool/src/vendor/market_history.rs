use chrono::{TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const BEIJING_OFFSET_MS: i64 = 8 * 60 * 60 * 1000;

/// Converts epoch milliseconds to Beijing (UTC+8, `Asia/Shanghai`) calendar date `"YYYY-MM-DD"`.
pub fn china_day_from_ms(epoch_ms: i64) -> String {
    let shifted_secs = epoch_ms.saturating_add(BEIJING_OFFSET_MS).div_euclid(1000);
    Utc.timestamp_opt(shifted_secs, 0)
        .single()
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "1970-01-01".to_string())
}

/// Normalizes a Steam market currency ID (`2023 -> 23`, `2008 -> 8`, `2041 -> 41`, `23 -> 23`).
pub fn normalize_steam_currency_id(raw: i64) -> Option<i64> {
    let norm = if raw >= 2000 && raw < 3000 {
        raw - 2000
    } else {
        raw
    };
    if norm > 0 && norm < 1000 {
        Some(norm)
    } else {
        None
    }
}

/// Human-readable currency code for common Steam wallet currencies.
pub fn steam_currency_code(currency_id: i64) -> String {
    match normalize_steam_currency_id(currency_id).unwrap_or(currency_id) {
        1 => "USD".into(),
        2 => "GBP".into(),
        3 => "EUR".into(),
        5 => "RUB".into(),
        7 => "BRL".into(),
        8 => "JPY".into(),
        18 => "UAH".into(),
        23 => "CNY".into(),
        29 => "HKD".into(),
        30 => "TWD".into(),
        41 => "KZT".into(),
        other => format!("CUR-{other}"),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketSaleTradeRecord {
    /// Globally unique idempotent key: `"{steam_id}:{purchase_id}"`.
    pub trade_id: String,
    pub steam_id: String,
    pub purchase_id: String,
    pub listing_id: String,
    pub asset_id: String,
    pub hash: String,
    pub name: String,
    pub amount: i64,
    /// Normalized Steam currency ID (e.g. `23` CNY, `8` JPY, `41` KZT).
    pub currency: i64,
    /// Seller received minor units (`received_amount`, or `original_price` if reversed).
    pub seller_fen: i64,
    #[serde(default)]
    pub fee_fen: Option<i64>,
    #[serde(default)]
    pub buyer_fen: Option<i64>,
    pub sold_at_ms: i64,
    /// Beijing natural calendar day (`Asia/Shanghai`, `"YYYY-MM-DD"`).
    pub day: String,
    /// `"sold"` | `"sold_held"` | `"reversed"`.
    pub state: String,
    pub first_seen_at_ms: i64,
    pub checked_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CurrencyIncomeBucket {
    pub currency: i64,
    pub currency_code: String,
    pub sold_count: i64,
    pub reversed_count: i64,
    pub net_fen: i64,
    pub available_fen: i64,
    pub held_fen: i64,
    pub fee_fen: i64,
    pub unknown_fee_count: i64,
    pub today_sold_count: i64,
    pub today_net_fen: i64,
    pub today_available_fen: i64,
    pub today_held_fen: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountIncomeBucket {
    pub profile: String,
    pub steamid: String,
    pub currency: i64,
    pub currency_code: String,
    pub sold_count: i64,
    pub reversed_count: i64,
    pub net_fen: i64,
    pub available_fen: i64,
    pub held_fen: i64,
    pub today_sold_count: i64,
    pub today_net_fen: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DailyIncomeBucket {
    pub day: String,
    pub currency: i64,
    pub currency_code: String,
    pub sold_count: i64,
    pub reversed_count: i64,
    pub net_fen: i64,
    pub available_fen: i64,
    pub held_fen: i64,
    pub fee_fen: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketSalesSummary {
    pub time_zone: String,
    pub today: String,
    pub total_trades: usize,
    pub by_currency: Vec<CurrencyIncomeBucket>,
    pub by_account: Vec<AccountIncomeBucket>,
    pub daily: Vec<DailyIncomeBucket>,
    pub recent_trades: Vec<MarketSaleTradeRecord>,
}

/// Aggregates verified trades across accounts without ever mixing distinct currencies.
pub fn aggregate_sales_summary(
    trades: &[MarketSaleTradeRecord],
    now_ms: i64,
) -> MarketSalesSummary {
    let today = china_day_from_ms(now_ms);
    let mut by_cur: BTreeMap<i64, CurrencyIncomeBucket> = BTreeMap::new();
    let mut by_acct: BTreeMap<(String, i64), AccountIncomeBucket> = BTreeMap::new();
    let mut by_day: BTreeMap<(String, i64), DailyIncomeBucket> = BTreeMap::new();

    for t in trades {
        let cur = normalize_steam_currency_id(t.currency).unwrap_or(t.currency);
        let code = steam_currency_code(cur);
        let is_today = t.day == today;
        let is_reversed = t.state == "reversed";
        let is_held = t.state == "sold_held";

        let cb = by_cur.entry(cur).or_insert_with(|| CurrencyIncomeBucket {
            currency: cur,
            currency_code: code.clone(),
            sold_count: 0,
            reversed_count: 0,
            net_fen: 0,
            available_fen: 0,
            held_fen: 0,
            fee_fen: 0,
            unknown_fee_count: 0,
            today_sold_count: 0,
            today_net_fen: 0,
            today_available_fen: 0,
            today_held_fen: 0,
        });
        let ab = by_acct
            .entry((t.steam_id.clone(), cur))
            .or_insert_with(|| AccountIncomeBucket {
                profile: format!("m-{}", t.steam_id),
                steamid: t.steam_id.clone(),
                currency: cur,
                currency_code: code.clone(),
                sold_count: 0,
                reversed_count: 0,
                net_fen: 0,
                available_fen: 0,
                held_fen: 0,
                today_sold_count: 0,
                today_net_fen: 0,
            });
        let db = by_day
            .entry((t.day.clone(), cur))
            .or_insert_with(|| DailyIncomeBucket {
                day: t.day.clone(),
                currency: cur,
                currency_code: code,
                sold_count: 0,
                reversed_count: 0,
                net_fen: 0,
                available_fen: 0,
                held_fen: 0,
                fee_fen: 0,
            });

        if is_reversed {
            cb.reversed_count += 1;
            ab.reversed_count += 1;
            db.reversed_count += 1;
            continue;
        }

        cb.sold_count += t.amount;
        cb.net_fen = cb.net_fen.saturating_add(t.seller_fen);
        if is_held {
            cb.held_fen = cb.held_fen.saturating_add(t.seller_fen);
        } else {
            cb.available_fen = cb.available_fen.saturating_add(t.seller_fen);
        }
        if let Some(f) = t.fee_fen {
            cb.fee_fen = cb.fee_fen.saturating_add(f);
        } else {
            cb.unknown_fee_count += 1;
        }
        if is_today {
            cb.today_sold_count += t.amount;
            cb.today_net_fen = cb.today_net_fen.saturating_add(t.seller_fen);
            if is_held {
                cb.today_held_fen = cb.today_held_fen.saturating_add(t.seller_fen);
            } else {
                cb.today_available_fen = cb.today_available_fen.saturating_add(t.seller_fen);
            }
        }

        ab.sold_count += t.amount;
        ab.net_fen = ab.net_fen.saturating_add(t.seller_fen);
        if is_held {
            ab.held_fen = ab.held_fen.saturating_add(t.seller_fen);
        } else {
            ab.available_fen = ab.available_fen.saturating_add(t.seller_fen);
        }
        if is_today {
            ab.today_sold_count += t.amount;
            ab.today_net_fen = ab.today_net_fen.saturating_add(t.seller_fen);
        }

        db.sold_count += t.amount;
        db.net_fen = db.net_fen.saturating_add(t.seller_fen);
        if is_held {
            db.held_fen = db.held_fen.saturating_add(t.seller_fen);
        } else {
            db.available_fen = db.available_fen.saturating_add(t.seller_fen);
        }
        if let Some(f) = t.fee_fen {
            db.fee_fen = db.fee_fen.saturating_add(f);
        }
    }

    let mut by_account: Vec<AccountIncomeBucket> = by_acct.into_values().collect();
    by_account.sort_by(|a, b| {
        b.net_fen
            .cmp(&a.net_fen)
            .then_with(|| a.profile.cmp(&b.profile))
    });

    let mut daily: Vec<DailyIncomeBucket> = by_day.into_values().collect();
    daily.sort_by(|a, b| b.day.cmp(&a.day).then_with(|| a.currency.cmp(&b.currency)));
    daily.truncate(60);

    let mut recent: Vec<MarketSaleTradeRecord> = trades.to_vec();
    recent.sort_by(|a, b| {
        b.sold_at_ms
            .cmp(&a.sold_at_ms)
            .then_with(|| a.trade_id.cmp(&b.trade_id))
    });
    recent.truncate(100);

    MarketSalesSummary {
        time_zone: "Asia/Shanghai".into(),
        today,
        total_trades: trades.len(),
        by_currency: by_cur.into_values().collect(),
        by_account,
        daily,
        recent_trades: recent,
    }
}
