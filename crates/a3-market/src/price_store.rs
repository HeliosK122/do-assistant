//! Local SQLite persistence for Steam Community Market price samples and rolling-median baselines.
//!
//! Stores time-windowed samples in `<data_dir>/market-prices.sqlite` (WAL mode) using
//! `a3_win::sqlite::SqliteConnection`, computes exact `i128`-safe integer rolling medians
//! per `(currency_id, canonical_key)`, tracks multi-item key collisions (`collided`), and
//! hydrates `SharedPriceCache` with depth + collision metadata so rare or collided assets
//! are protected from automated disposal.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use a3_win::sqlite::{SqlValue, SqliteConnection};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::listing::currency_id;
use crate::scanner::MarketSearchItem;
use crate::{CachedMarketPrice, SharedPriceCache};

pub const MARKET_PRICES_DB_FILENAME: &str = "market-prices.sqlite";
pub const DEFAULT_RETENTION_MS: i64 = 72 * 60 * 60 * 1_000;
pub const DEFAULT_PRICE_HISTORY_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
pub const DEFAULT_BASELINE_MAX_AGE_MS: i64 = 60 * 60 * 1_000;
pub const DEFAULT_MIN_LISTINGS_FOR_DISPOSAL: u32 = 10;
const BASELINE_MAX_FUTURE_SKEW_MS: i64 = 5_000;
const PRICE_HISTORY_MAX_POINTS_PER_SERIES: usize = 480;
const PRICE_HISTORY_FUTURE_TOLERANCE_MS: i64 = 5 * 60 * 1_000;
const PRICE_HISTORY_BASE_BUCKET_MS: i64 = 15 * 60 * 1_000;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS price_samples (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    currency_id INTEGER NOT NULL,
    canonical_key TEXT NOT NULL,
    hash_name TEXT NOT NULL,
    lowest_minor INTEGER NOT NULL,
    sell_listings INTEGER NOT NULL,
    sampled_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_price_samples_cur_key_ts
    ON price_samples(currency_id, canonical_key, sampled_at_ms);
CREATE INDEX IF NOT EXISTS idx_price_samples_ts
    ON price_samples(sampled_at_ms);

CREATE TABLE IF NOT EXISTS price_baselines (
    currency_id INTEGER NOT NULL,
    canonical_key TEXT NOT NULL,
    hash_name TEXT NOT NULL,
    latest_lowest_minor INTEGER NOT NULL,
    rolling_median_minor INTEGER NOT NULL,
    sell_listings INTEGER NOT NULL,
    sample_count INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    collided INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (currency_id, canonical_key)
);
CREATE INDEX IF NOT EXISTS idx_price_baselines_cur_updated
    ON price_baselines(currency_id, updated_at_ms);

CREATE TABLE IF NOT EXISTS price_history_points (
    currency_id INTEGER NOT NULL,
    hash_name TEXT NOT NULL,
    bucket_ts_ms INTEGER NOT NULL,
    sampled_at_ms INTEGER NOT NULL,
    lowest_minor INTEGER NOT NULL,
    PRIMARY KEY (currency_id, hash_name, bucket_ts_ms)
);
CREATE INDEX IF NOT EXISTS idx_price_history_cur_ts
    ON price_history_points(currency_id, sampled_at_ms);
"#;

#[derive(Debug, Error)]
pub enum PriceStoreError {
    #[error("invalid price store parameter: {0}")]
    InvalidInput(String),
    #[error("price store SQLite error: {0}")]
    Sqlite(#[from] a3_win::WinError),
}

pub type PriceStoreResult<T> = std::result::Result<T, PriceStoreError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredPriceBaseline {
    pub currency_id: i64,
    pub canonical_key: String,
    pub hash_name: String,
    pub latest_lowest_minor: i64,
    pub rolling_median_minor: i64,
    pub sell_listings: u32,
    pub sample_count: u32,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub collided: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceStoreUpdateSummary {
    pub samples_inserted: usize,
    pub expired_samples_pruned: usize,
    pub baselines_updated: usize,
    pub baselines_pruned: usize,
}

/// Computes an exact integer median (for even counts, averages the two middle elements in `i128`
/// to prevent integer overflow). Returns `None` for an empty slice.
pub fn compute_integer_median(values: &[i64]) -> Option<i64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    if n % 2 == 1 {
        Some(sorted[n / 2])
    } else {
        let lo = i128::from(sorted[n / 2 - 1]);
        let hi = i128::from(sorted[n / 2]);
        i64::try_from((lo + hi) / 2).ok()
    }
}

fn has_collided_column(conn: &SqliteConnection) -> PriceStoreResult<bool> {
    let mut stmt = conn.prepare("PRAGMA table_info(price_baselines);")?;
    let cols = stmt.query_map(&[], |row| row.get_string(1))?;
    Ok(cols.iter().any(|c| c == "collided"))
}

fn ensure_schema_and_migrations(conn: &SqliteConnection) -> PriceStoreResult<()> {
    conn.exec_batch(SCHEMA_SQL)?;
    if !has_collided_column(conn)? {
        conn.exec_batch(
            "ALTER TABLE price_baselines ADD COLUMN collided INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct AggregatedScanSample {
    hash_name: String,
    lowest_minor: i64,
    sell_listings: u32,
    sampled_at_ms: i64,
    collided: bool,
}

/// Persists a batch of scanned market items into `price_samples` in a single atomic transaction,
/// prunes samples older than `sampled_at_ms - retention_ms`, and recomputes exact rolling-median
/// baselines per `(currency_id, canonical_key)` in `price_baselines`.
///
/// Safety invariants:
/// - When multiple distinct `hash_name` items collide onto the same `(currency_id, canonical_key)`,
///   sets `collided = 1` and takes `min(sell_listings)` instead of summing, preventing cheap items
///   from inflating depth and triggering automated disposal of rare variants.
/// - After 72h window pruning, recomputes `rolling_median_minor` and `sample_count` for ALL
///   remaining baselines (and deletes any baseline whose samples have all expired).
pub fn record_scan_samples(
    path: &Path,
    items: &[MarketSearchItem],
    sampled_at_ms: i64,
    retention_ms: i64,
) -> PriceStoreResult<PriceStoreUpdateSummary> {
    if sampled_at_ms <= 0 {
        return Err(PriceStoreError::InvalidInput(
            "sampled_at_ms must be positive".into(),
        ));
    }
    if retention_ms <= 0 {
        return Err(PriceStoreError::InvalidInput(
            "retention_ms must be positive".into(),
        ));
    }

    // Pre-aggregate items within this scan by (currency_id, canonical_key).
    // Distinct hash_names mapping to the same key mark `collided = true` and NEVER sum listings.
    let mut batch: BTreeMap<(i64, String), AggregatedScanSample> = BTreeMap::new();
    let mut history_batch: BTreeMap<(i64, String, i64), (i64, i64)> = BTreeMap::new();
    let mut seen_hashes_per_key: BTreeMap<(i64, String), BTreeSet<String>> = BTreeMap::new();
    let mut raw_samples: Vec<(i64, String, String, i64, u32, i64)> = Vec::new();
    for item in items {
        let Some(norm_cur) = currency_id(item.currency_id) else {
            continue;
        };
        if item.lowest_minor <= 0 {
            continue;
        }
        let hash_name = item.hash_name.trim();
        if hash_name.is_empty() {
            continue;
        }
        let item_ts = if item.sampled_at_ms > 0 {
            item.sampled_at_ms
        } else {
            sampled_at_ms
        };
        let bucket_ts = item_ts.div_euclid(PRICE_HISTORY_BASE_BUCKET_MS) * PRICE_HISTORY_BASE_BUCKET_MS;
        history_batch
            .entry((norm_cur, hash_name.to_string(), bucket_ts))
            .and_modify(|(prev_ts, prev_minor)| {
                if item_ts >= *prev_ts {
                    *prev_ts = item_ts;
                    *prev_minor = item.lowest_minor;
                }
            })
            .or_insert((item_ts, item.lowest_minor));
        for raw_key in &item.canonical_keys {
            let key = raw_key.trim();
            if key.is_empty() {
                continue;
            }
            let map_key = (norm_cur, key.to_string());
            let hash_set = seen_hashes_per_key.entry(map_key.clone()).or_default();
            let inserted_new_hash = hash_set.insert(hash_name.to_string());
            if inserted_new_hash {
                raw_samples.push((
                    norm_cur,
                    key.to_string(),
                    hash_name.to_string(),
                    item.lowest_minor,
                    item.sell_listings,
                    item_ts,
                ));
            }
            let is_collided = hash_set.len() > 1;

            batch
                .entry(map_key)
                .and_modify(|existing| {
                    if is_collided {
                        existing.collided = true;
                    }
                    if item.lowest_minor < existing.lowest_minor
                        || (item.lowest_minor == existing.lowest_minor
                            && hash_name < existing.hash_name.as_str())
                    {
                        existing.lowest_minor = item.lowest_minor;
                        existing.hash_name = hash_name.to_string();
                    }
                    if existing.collided {
                        // Never sum listings across collided distinct items; keep conservative min.
                        existing.sell_listings = existing.sell_listings.min(item.sell_listings);
                    } else if inserted_new_hash {
                        existing.sell_listings = item.sell_listings;
                    }
                    existing.sampled_at_ms = existing.sampled_at_ms.max(item_ts);
                })
                .or_insert_with(|| AggregatedScanSample {
                    hash_name: hash_name.to_string(),
                    lowest_minor: item.lowest_minor,
                    sell_listings: item.sell_listings,
                    sampled_at_ms: item_ts,
                    collided: is_collided,
                });
        }
    }

    let conn = SqliteConnection::open_readwrite_create(path)?;
    ensure_schema_and_migrations(&conn)?;

    let tx = conn.begin_immediate()?;
    let cutoff_ms = sampled_at_ms.saturating_sub(retention_ms);

    let mut samples_inserted = 0usize;
    {
        let mut insert_stmt = tx.prepare(
            "INSERT INTO price_samples \
             (currency_id, canonical_key, hash_name, lowest_minor, sell_listings, sampled_at_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
        )?;
        for (cur, key, hash_name, lowest_minor, sell_listings, item_ts) in &raw_samples {
            insert_stmt.execute(&[
                SqlValue::Int(*cur),
                SqlValue::Text(key.as_str()),
                SqlValue::Text(hash_name.as_str()),
                SqlValue::Int(*lowest_minor),
                SqlValue::Int(i64::from(*sell_listings)),
                SqlValue::Int(*item_ts),
            ])?;
            samples_inserted += 1;
        }
    }

    let expired_samples_pruned = tx.execute(
        "DELETE FROM price_samples WHERE sampled_at_ms < ?1;",
        &[SqlValue::Int(cutoff_ms)],
    )?;

    if !history_batch.is_empty() {
        let mut upsert_hist_stmt = tx.prepare(
            "INSERT INTO price_history_points \
             (currency_id, hash_name, bucket_ts_ms, sampled_at_ms, lowest_minor) \
             VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT(currency_id, hash_name, bucket_ts_ms) DO UPDATE SET \
                lowest_minor = CASE WHEN excluded.sampled_at_ms >= price_history_points.sampled_at_ms THEN excluded.lowest_minor ELSE price_history_points.lowest_minor END, \
                sampled_at_ms = CASE WHEN excluded.sampled_at_ms >= price_history_points.sampled_at_ms THEN excluded.sampled_at_ms ELSE price_history_points.sampled_at_ms END;",
        )?;
        for ((cur, hash_name, bucket_ts), (ts, minor)) in &history_batch {
            upsert_hist_stmt.execute(&[
                SqlValue::Int(*cur),
                SqlValue::Text(hash_name.as_str()),
                SqlValue::Int(*bucket_ts),
                SqlValue::Int(*ts),
                SqlValue::Int(*minor),
            ])?;
        }
    }
    let history_cutoff_ms = sampled_at_ms.saturating_sub(DEFAULT_PRICE_HISTORY_RETENTION_MS);
    let _ = tx.execute(
        "DELETE FROM price_history_points WHERE sampled_at_ms < ?1;",
        &[SqlValue::Int(history_cutoff_ms)],
    )?;

    let mut baselines_pruned = tx.execute(
        "DELETE FROM price_baselines WHERE updated_at_ms < ?1;",
        &[SqlValue::Int(cutoff_ms)],
    )?;

    let mut baselines_updated = 0usize;
    {
        // Single-pass scan over retained `price_samples` avoids 2*N indexed lookups + SQL sorts
        // when recomputing rolling medians on 100K-1M+ sample tables.
        struct SampleGroup {
            prices: Vec<i64>,
            first_hash: Option<String>,
            multi_hash: bool,
        }

        let existing_keys: Vec<(i64, String, bool)> = if expired_samples_pruned > 0 {
            let mut list_existing_stmt = tx.prepare(
                "SELECT currency_id, canonical_key, collided FROM price_baselines;",
            )?;
            list_existing_stmt.query_map(&[], |row| {
                Ok((row.get_i64(0)?, row.get_string(1)?, row.get_i64(2)? != 0))
            })?
        } else {
            Vec::new()
        };

        let mut groups_by_cur: HashMap<i64, HashMap<String, SampleGroup>> = HashMap::new();
        for (cur, key) in batch.keys() {
            groups_by_cur
                .entry(*cur)
                .or_default()
                .entry(key.clone())
                .or_insert_with(|| SampleGroup {
                    prices: Vec::new(),
                    first_hash: None,
                    multi_hash: false,
                });
        }
        for (cur, key, _) in &existing_keys {
            groups_by_cur
                .entry(*cur)
                .or_default()
                .entry(key.clone())
                .or_insert_with(|| SampleGroup {
                    prices: Vec::new(),
                    first_hash: None,
                    multi_hash: false,
                });
        }

        if !groups_by_cur.is_empty() {
            let mut scan_samples_stmt = tx.prepare(
                "SELECT currency_id, canonical_key, lowest_minor, hash_name FROM price_samples;",
            )?;
            scan_samples_stmt.query_each(&[], |row| {
                let cur = row.get_i64(0)?;
                let Some(cur_map) = groups_by_cur.get_mut(&cur) else {
                    return Ok(());
                };
                let key = row.get_str(1)?;
                let Some(group) = cur_map.get_mut(key) else {
                    return Ok(());
                };
                group.prices.push(row.get_i64(2)?);
                if !group.multi_hash {
                    let hash_name = row.get_str(3)?;
                    match group.first_hash.as_deref() {
                        None => group.first_hash = Some(hash_name.to_owned()),
                        Some(prev) if prev != hash_name => group.multi_hash = true,
                        Some(_) => {}
                    }
                }
                Ok(())
            })?;
        }

        let mut upsert_baseline_stmt = tx.prepare(
            "INSERT INTO price_baselines \
             (currency_id, canonical_key, hash_name, latest_lowest_minor, rolling_median_minor, \
              sell_listings, sample_count, updated_at_ms, collided) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) \
             ON CONFLICT(currency_id, canonical_key) DO UPDATE SET \
                hash_name = CASE WHEN excluded.updated_at_ms >= price_baselines.updated_at_ms THEN excluded.hash_name ELSE price_baselines.hash_name END, \
                latest_lowest_minor = CASE WHEN excluded.updated_at_ms >= price_baselines.updated_at_ms THEN excluded.latest_lowest_minor ELSE price_baselines.latest_lowest_minor END, \
                rolling_median_minor = excluded.rolling_median_minor, \
                sell_listings = CASE WHEN excluded.updated_at_ms >= price_baselines.updated_at_ms THEN excluded.sell_listings ELSE price_baselines.sell_listings END, \
                sample_count = excluded.sample_count, \
                updated_at_ms = CASE WHEN excluded.updated_at_ms >= price_baselines.updated_at_ms THEN excluded.updated_at_ms ELSE price_baselines.updated_at_ms END, \
                collided = MAX(price_baselines.collided, excluded.collided);",
        )?;

        for ((cur, key), sample) in &batch {
            let Some(group) = groups_by_cur.get(cur).and_then(|m| m.get(key)) else {
                continue;
            };
            let Some(median) = compute_integer_median(&group.prices) else {
                continue;
            };
            let collided = sample.collided || group.multi_hash;
            let sample_count = i64::try_from(group.prices.len()).unwrap_or(i64::MAX);
            upsert_baseline_stmt.execute(&[
                SqlValue::Int(*cur),
                SqlValue::Text(key.as_str()),
                SqlValue::Text(sample.hash_name.as_str()),
                SqlValue::Int(sample.lowest_minor),
                SqlValue::Int(median),
                SqlValue::Int(i64::from(sample.sell_listings)),
                SqlValue::Int(sample_count),
                SqlValue::Int(sample.sampled_at_ms),
                SqlValue::Int(if collided { 1 } else { 0 }),
            ])?;
            baselines_updated += 1;
        }

        // When any expired samples were pruned, recompute rolling_median_minor, sample_count, and
        // collided for all other baselines still in `price_baselines` (deleting any with 0 samples).
        if expired_samples_pruned > 0 {
            let mut update_existing_stmt = tx.prepare(
                "UPDATE price_baselines \
                 SET rolling_median_minor = ?3, sample_count = ?4, collided = ?5 \
                 WHERE currency_id = ?1 AND canonical_key = ?2;",
            )?;
            let mut delete_empty_stmt = tx.prepare(
                "DELETE FROM price_baselines WHERE currency_id = ?1 AND canonical_key = ?2;",
            )?;

            for (cur, key, prev_collided) in existing_keys {
                if batch.contains_key(&(cur, key.clone())) {
                    continue;
                }
                let group_opt = groups_by_cur.get(&cur).and_then(|m| m.get(&key));
                if let Some((group, median)) =
                    group_opt.and_then(|g| compute_integer_median(&g.prices).map(|m| (g, m)))
                {
                    let collided = prev_collided || group.multi_hash;
                    let sample_count = i64::try_from(group.prices.len()).unwrap_or(i64::MAX);
                    update_existing_stmt.execute(&[
                        SqlValue::Int(cur),
                        SqlValue::Text(key.as_str()),
                        SqlValue::Int(median),
                        SqlValue::Int(sample_count),
                        SqlValue::Int(if collided { 1 } else { 0 }),
                    ])?;
                    baselines_updated += 1;
                } else {
                    baselines_pruned += delete_empty_stmt
                        .execute(&[SqlValue::Int(cur), SqlValue::Text(key.as_str())])?;
                }
            }
        }
    }

    tx.commit()?;

    Ok(PriceStoreUpdateSummary {
        samples_inserted,
        expired_samples_pruned,
        baselines_updated,
        baselines_pruned,
    })
}

/// Loads all non-expired baselines for a specific `currency_id` with positive `latest_lowest_minor`.
pub fn load_fresh_baselines(
    path: &Path,
    currency: i64,
    now_ms: i64,
    max_age_ms: i64,
) -> PriceStoreResult<Vec<StoredPriceBaseline>> {
    let norm_cur = currency_id(currency)
        .ok_or_else(|| PriceStoreError::InvalidInput(format!("invalid currency_id: {currency}")))?;
    if max_age_ms <= 0 {
        return Ok(Vec::new());
    }

    let conn = SqliteConnection::open_readonly(path)?;
    let with_collided = has_collided_column(&conn)?;
    let min_updated = now_ms.saturating_sub(max_age_ms);
    let max_updated = now_ms.saturating_add(BASELINE_MAX_FUTURE_SKEW_MS);

    let sql = if with_collided {
        "SELECT currency_id, canonical_key, hash_name, latest_lowest_minor, \
                rolling_median_minor, sell_listings, sample_count, updated_at_ms, collided \
         FROM price_baselines \
         WHERE currency_id = ?1 \
           AND latest_lowest_minor > 0 \
           AND updated_at_ms >= ?2 \
           AND updated_at_ms <= ?3 \
         ORDER BY canonical_key ASC;"
    } else {
        "SELECT currency_id, canonical_key, hash_name, latest_lowest_minor, \
                rolling_median_minor, sell_listings, sample_count, updated_at_ms, 0 \
         FROM price_baselines \
         WHERE currency_id = ?1 \
           AND latest_lowest_minor > 0 \
           AND updated_at_ms >= ?2 \
           AND updated_at_ms <= ?3 \
         ORDER BY canonical_key ASC;"
    };

    let mut stmt = conn.prepare(sql)?;

    let rows = stmt.query_map(
        &[
            SqlValue::Int(norm_cur),
            SqlValue::Int(min_updated),
            SqlValue::Int(max_updated),
        ],
        |row| {
            let cur = row.get_i64(0)?;
            let canonical_key = row.get_string(1)?;
            let hash_name = row.get_string(2)?;
            let latest_lowest_minor = row.get_i64(3)?;
            let rolling_median_minor = row.get_i64(4)?;
            let sell_listings = u32::try_from(row.get_i64(5)?.max(0)).unwrap_or(u32::MAX);
            let sample_count = u32::try_from(row.get_i64(6)?.max(0)).unwrap_or(u32::MAX);
            let updated_at_ms = row.get_i64(7)?;
            let collided = row.get_i64(8)? != 0;
            Ok(StoredPriceBaseline {
                currency_id: cur,
                canonical_key,
                hash_name,
                latest_lowest_minor,
                rolling_median_minor,
                sell_listings,
                sample_count,
                updated_at_ms,
                collided,
            })
        },
    )?;

    Ok(rows)
}

/// Injects persisted baselines into `SharedPriceCache`, preserving `sell_listings`,
/// `rolling_median_minor`, `hash_name`, and `collided` metadata for depth-gated valuation snapshots.
pub fn hydrate_price_cache(cache: &SharedPriceCache, baselines: &[StoredPriceBaseline]) -> usize {
    let mut hydrated = 0usize;
    for b in baselines {
        if b.latest_lowest_minor <= 0 || b.canonical_key.trim().is_empty() {
            continue;
        }
        cache.put(CachedMarketPrice {
            market_hash_name: b.canonical_key.clone(),
            currency: b.currency_id,
            lowest_price_minor: Some(b.latest_lowest_minor),
            median_price_minor: (b.rolling_median_minor > 0).then_some(b.rolling_median_minor),
            volume: Some(i64::from(b.sample_count)),
            fetched_at_ms: b.updated_at_ms,
            sell_listings: b.sell_listings,
            hash_name: (!b.hash_name.trim().is_empty()).then(|| b.hash_name.clone()),
            collided: b.collided,
        });
        hydrated += 1;
    }
    hydrated
}

fn has_table_readonly(conn: &SqliteConnection, table_name: &str) -> PriceStoreResult<bool> {
    let mut stmt =
        conn.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1;")?;
    Ok(stmt
        .query_one_opt(&[SqlValue::Text(table_name)], |row| row.get_i64(0))?
        .is_some())
}

/// Compacts raw `(timestamp_ms, lowest_minor)` points using Cyber's 3-tier retention buckets:
/// - `age <= 24h`: 15-minute buckets
/// - `24h < age <= 7d`: 1-hour buckets
/// - `7d < age <= 30d`: 6-hour buckets
/// Keeps the latest observation in each bucket, drops points older than 30 days or >5m in the future,
/// and caps each series at 480 points.
pub fn compact_price_history_points(points: &[(i64, i64)], now_ms: i64) -> Vec<(i64, i64)> {
    const HOUR_MS: i64 = 3_600_000;
    const DAY_MS: i64 = 24 * HOUR_MS;
    let mut buckets: BTreeMap<(i64, i64), (i64, i64)> = BTreeMap::new();
    for &(at, minor) in points {
        if at <= 0 || minor <= 0 {
            continue;
        }
        if at > now_ms.saturating_add(PRICE_HISTORY_FUTURE_TOLERANCE_MS) {
            continue;
        }
        let age = now_ms.saturating_sub(at);
        if age > DEFAULT_PRICE_HISTORY_RETENTION_MS {
            continue;
        }
        let bucket_size = if age <= DAY_MS {
            15 * 60 * 1_000
        } else if age <= 7 * DAY_MS {
            HOUR_MS
        } else {
            6 * HOUR_MS
        };
        let key = (bucket_size, at.div_euclid(bucket_size));
        buckets
            .entry(key)
            .and_modify(|prev| {
                if at >= prev.0 {
                    *prev = (at, minor);
                }
            })
            .or_insert((at, minor));
    }
    let mut out: Vec<(i64, i64)> = buckets.into_values().collect();
    out.sort_unstable_by_key(|&(at, _)| at);
    if out.len() > PRICE_HISTORY_MAX_POINTS_PER_SERIES {
        let drop_n = out.len() - PRICE_HISTORY_MAX_POINTS_PER_SERIES;
        out.drain(0..drop_n);
    }
    out
}

/// Strictly read-only loader returning compacted 30-day price history series per `hash_name`
/// for `currency`. Merges `price_history_points` with existing `price_samples` so historical
/// scans recorded before schema upgrade appear immediately.
pub fn load_price_history_series(
    path: &Path,
    currency: i64,
    now_ms: i64,
) -> PriceStoreResult<BTreeMap<String, Vec<(i64, i64)>>> {
    let norm_cur = currency_id(currency)
        .ok_or_else(|| PriceStoreError::InvalidInput(format!("invalid currency_id: {currency}")))?;
    if !path.is_file() {
        return Ok(BTreeMap::new());
    }
    let conn = SqliteConnection::open_readonly(path)?;
    let min_ts = now_ms.saturating_sub(DEFAULT_PRICE_HISTORY_RETENTION_MS);
    let max_ts = now_ms.saturating_add(PRICE_HISTORY_FUTURE_TOLERANCE_MS);
    let mut raw: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();

    if has_table_readonly(&conn, "price_history_points")? {
        let mut stmt = conn.prepare(
            "SELECT hash_name, sampled_at_ms, lowest_minor \
             FROM price_history_points \
             WHERE currency_id = ?1 \
               AND lowest_minor > 0 \
               AND sampled_at_ms >= ?2 \
               AND sampled_at_ms <= ?3 \
             ORDER BY sampled_at_ms ASC;",
        )?;
        let rows = stmt.query_map(
            &[
                SqlValue::Int(norm_cur),
                SqlValue::Int(min_ts),
                SqlValue::Int(max_ts),
            ],
            |row| Ok((row.get_string(0)?, row.get_i64(1)?, row.get_i64(2)?)),
        )?;
        for (hash_name, ts, minor) in rows {
            let trimmed = hash_name.trim();
            if !trimmed.is_empty() {
                raw.entry(trimmed.to_string()).or_default().push((ts, minor));
            }
        }
    }

    if has_table_readonly(&conn, "price_samples")? {
        let mut stmt = conn.prepare(
            "SELECT hash_name, sampled_at_ms, MIN(lowest_minor) \
             FROM price_samples \
             WHERE currency_id = ?1 \
               AND lowest_minor > 0 \
               AND sampled_at_ms >= ?2 \
               AND sampled_at_ms <= ?3 \
             GROUP BY hash_name, sampled_at_ms \
             ORDER BY sampled_at_ms ASC;",
        )?;
        let rows = stmt.query_map(
            &[
                SqlValue::Int(norm_cur),
                SqlValue::Int(min_ts),
                SqlValue::Int(max_ts),
            ],
            |row| Ok((row.get_string(0)?, row.get_i64(1)?, row.get_i64(2)?)),
        )?;
        for (hash_name, ts, minor) in rows {
            let trimmed = hash_name.trim();
            if !trimmed.is_empty() {
                raw.entry(trimmed.to_string()).or_default().push((ts, minor));
            }
        }
    }

    let mut compacted = BTreeMap::new();
    for (hash_name, pts) in raw {
        let series = compact_price_history_points(&pts, now_ms);
        if !series.is_empty() {
            compacted.insert(hash_name, series);
        }
    }
    Ok(compacted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn temp_db_path() -> std::path::PathBuf {
        std::env::temp_dir()
            .join(format!("a3-market-price-store-{}", Uuid::new_v4()))
            .join(MARKET_PRICES_DB_FILENAME)
    }

    fn make_item(
        hash_name: &str,
        currency_id: i64,
        lowest_minor: i64,
        sell_listings: u32,
        canonical_keys: &[&str],
    ) -> MarketSearchItem {
        MarketSearchItem {
            hash_name: hash_name.to_string(),
            currency_id,
            lowest_minor,
            sell_listings,
            canonical_keys: canonical_keys.iter().map(|s| (*s).to_string()).collect(),
            tags: Vec::new(),
            sampled_at_ms: 0,
        }
    }

    #[test]
    fn integer_median_handles_odd_even_and_large_i64_without_overflow() {
        assert_eq!(compute_integer_median(&[]), None);
        assert_eq!(compute_integer_median(&[42]), Some(42));
        assert_eq!(compute_integer_median(&[30, 10, 20]), Some(20));
        assert_eq!(compute_integer_median(&[10, 20, 30, 40]), Some(25));
        assert_eq!(
            compute_integer_median(&[i64::MAX - 2, i64::MAX]),
            Some(i64::MAX - 1)
        );
    }

    #[test]
    fn sqlite_store_prunes_72h_window_recomputes_untouched_baselines_and_protects_collisions() {
        let db_path = temp_db_path();
        let parent = db_path.parent().unwrap().to_path_buf();
        let hour = 3_600_000_i64;
        let t0 = 1_700_000_000_000_i64;

        // Scan 1 at t0:
        // - egg:EGG-E (will be updated later)
        // - bread:EXP-BREAD-KING (will have 1 sample at t0 + 1 sample at t0+30h, then untouched at t0+73h)
        // - collided equipment key with two distinct hash_names (cheap thick + expensive thin)
        record_scan_samples(
            &db_path,
            &[
                make_item("Epic Egg", 1, 900, 25, &["egg:EGG-E"]),
                make_item("King Bread", 1, 800, 30, &["bread:EXP-BREAD-KING"]),
                make_item(
                    "Cheap Fire Boots",
                    1,
                    3,
                    20,
                    &["equipment:shoes:fire:star-5:epic"],
                ),
                make_item(
                    "Godly Dragon Fire Boots",
                    1,
                    5000,
                    1,
                    &["equipment:shoes:fire:star-5:epic"],
                ),
            ],
            t0,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();

        // Verify collided key is flagged and did NOT sum sell_listings (20 + 1 -> min = 1)!
        let b0 = load_fresh_baselines(&db_path, 1, t0 + 1_000, hour).unwrap();
        let boots = b0
            .iter()
            .find(|b| b.canonical_key == "equipment:shoes:fire:star-5:epic")
            .unwrap();
        assert!(boots.collided);
        assert_eq!(boots.sell_listings, 1);

        // Scan 2 at t0 + 30h: add second sample for King Bread (200) and Epic Egg (100)
        record_scan_samples(
            &db_path,
            &[
                make_item("Epic Egg", 1, 100, 20, &["egg:EGG-E"]),
                make_item("King Bread", 1, 200, 30, &["bread:EXP-BREAD-KING"]),
            ],
            t0 + 30 * hour,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();
        let b30 = load_fresh_baselines(&db_path, 1, t0 + 30 * hour, 48 * hour).unwrap();
        let bread30 = b30
            .iter()
            .find(|b| b.canonical_key == "bread:EXP-BREAD-KING")
            .unwrap();
        assert_eq!(bread30.sample_count, 2);
        assert_eq!(bread30.rolling_median_minor, 500); // median(200, 800)

        // Scan 3 at t0 + 73h: only scans Epic Egg (300).
        // t0 samples expire! Untouched `bread:EXP-BREAD-KING` MUST recompute its rolling median
        // from [200] (sample_count=1, rolling_median_minor=200), and expired collided boots baseline is pruned.
        let s3 = record_scan_samples(
            &db_path,
            &[make_item("Epic Egg", 1, 300, 14, &["egg:EGG-E"])],
            t0 + 73 * hour,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();
        assert!(s3.expired_samples_pruned >= 3);

        let b73 = load_fresh_baselines(&db_path, 1, t0 + 73 * hour + 1_000, 48 * hour).unwrap();
        let bread73 = b73
            .iter()
            .find(|b| b.canonical_key == "bread:EXP-BREAD-KING")
            .unwrap();
        assert_eq!(bread73.sample_count, 1);
        assert_eq!(bread73.rolling_median_minor, 200);

        let egg73 = b73
            .iter()
            .find(|b| b.canonical_key == "egg:EGG-E")
            .unwrap();
        assert_eq!(egg73.sample_count, 2);
        assert_eq!(egg73.rolling_median_minor, 200); // median(100, 300)

        // Hydrate cache and verify flash-crash + collision protection in snapshot_valuation_quotes
        let cache = SharedPriceCache::new(4 * hour);
        hydrate_price_cache(&cache, &b73);
        // Simulate a flash-crash entry (lowest=10, median=100 -> median > lowest * 2)
        cache.put(CachedMarketPrice {
            market_hash_name: "monster:M-DARK-15:epic".into(),
            currency: 1,
            lowest_price_minor: Some(10),
            median_price_minor: Some(100),
            volume: Some(10),
            fetched_at_ms: t0 + 73 * hour,
            sell_listings: 50,
            hash_name: Some("Darkling".into()),
            collided: false,
        });
        // Simulate a collided thick-market entry (sell_listings=50 >= 10, but collided=true!)
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:weapon:dark:star-5:epic".into(),
            currency: 1,
            lowest_price_minor: Some(5),
            median_price_minor: Some(5),
            volume: Some(10),
            fetched_at_ms: t0 + 73 * hour,
            sell_listings: 50,
            hash_name: Some("Dark Blade".into()),
            collided: true,
        });

        let (prices, thin_keys) = cache.snapshot_valuation_quotes(
            1,
            t0 + 73 * hour + 1_000,
            DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
        );
        assert_eq!(prices.get("egg:EGG-E"), Some(&300));
        assert!(!thin_keys.contains("egg:EGG-E"));
        assert!(thin_keys.contains("monster:M-DARK-15:epic")); // flash-crash protected!
        assert!(thin_keys.contains("equipment:weapon:dark:star-5:epic")); // collision protected!

        // Atomic currency replacement clears stale entries when DB is removed
        cache.replace_currency_entries(1, Vec::new());
        let (after_clear, after_thin) = cache.snapshot_valuation_quotes(
            1,
            t0 + 73 * hour + 1_000,
            DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
        );
        assert!(after_clear.is_empty());
        assert!(after_thin.is_empty());

        let _ = std::fs::remove_dir_all(parent);
    }

    #[test]
    fn price_history_persists_beyond_72h_and_compacts_buckets() {
        let db_path = temp_db_path();
        let parent = db_path.parent().unwrap().to_path_buf();
        let hour = 3_600_000_i64;
        let day = 24 * hour;
        let t0 = 1_750_000_000_000_i64;

        record_scan_samples(
            &db_path,
            &[make_item("Experience Bread (King)", 1, 6, 200, &["bread:EXP-BREAD-KING"])],
            t0,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();
        // 5 days later (> 72h rolling median window, < 30d history retention)
        let t5 = t0 + 5 * day;
        record_scan_samples(
            &db_path,
            &[make_item("Experience Bread (King)", 1, 9, 210, &["bread:EXP-BREAD-KING"])],
            t5,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();
        // 10 minutes later in same 15m bucket should collapse to latest observation
        let t5b = t5 + 5 * 60_000;
        record_scan_samples(
            &db_path,
            &[make_item("Experience Bread (King)", 1, 10, 215, &["bread:EXP-BREAD-KING"])],
            t5b,
            DEFAULT_RETENTION_MS,
        )
        .unwrap();

        let series_map = load_price_history_series(&db_path, 1, t5b + 60_000).unwrap();
        let pts = series_map.get("Experience Bread (King)").expect("history present");
        assert!(pts.len() >= 2, "must retain >72h point alongside recent point: {pts:?}");
        assert_eq!(pts[0], (t0, 6));
        assert_eq!(*pts.last().unwrap(), (t5b, 10));

        let _ = std::fs::remove_dir_all(parent);
    }
}
