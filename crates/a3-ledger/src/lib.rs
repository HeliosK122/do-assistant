use a3_win::sqlite::{SqlValue, SqliteConnection};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("invalid ledger input: {0}")]
    InvalidInput(String),
    #[error("win/sqlite error: {0}")]
    Win(#[from] a3_win::WinError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, LedgerError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeRunRecord {
    pub profile: String,
    pub executed_at_ms: i64,
    pub mode: String,
    pub ok: bool,
    pub player_id: Option<String>,
    pub save_generation: Option<i64>,
    pub tamer_level: Option<u32>,
    pub clock_offset_ms: Option<i64>,
    pub summary: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountBlock {
    pub profile: String,
    pub reason_code: String,
    pub message: String,
    pub diagnostic: Value,
    pub blocked_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorResolution {
    pub profile: String,
    pub prior_reason_code: String,
    pub operator_note: String,
    pub prior_diagnostic: Value,
    pub resolved_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WriteIntentRecord {
    pub request_id: String,
    pub profile: String,
    pub op_kind: String,
    pub subject_id: String,
    pub payload_hash: String,
    /// `"in_flight"` | `"committed"` | `"aborted"`
    pub status: String,
    pub http_status: Option<u16>,
    pub receipt: Option<Value>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteIntentDecision {
    New,
    AlreadyCommitted(WriteIntentRecord),
    InFlightUnknown(WriteIntentRecord),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RunCheckpoint {
    pub profile: String,
    pub run_id: String,
    pub stage: u32,
    pub difficulty: String,
    pub total_kills: u64,
    pub total_boss_kills: u64,
    pub egg_total: u64,
    pub box_total: u64,
    pub kill_gold_earned_total: u64,
    pub next_settle_after_ms: u64,
    pub save_generation: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketListingLedgerRecord {
    pub request_id: String,
    pub profile: String,
    pub asset_kind: String,
    pub instance_id: String,
    pub export_status: String,
    pub grant_id: Option<String>,
    pub steam_item_id: Option<String>,
    pub market_hash_name: Option<String>,
    pub available_at_ms: Option<i64>,
    pub steam_listing_id: Option<String>,
    pub currency: Option<i64>,
    pub buyer_fen: Option<i64>,
    pub seller_fen: Option<i64>,
    pub fee_fen: Option<i64>,
    pub listing_status: String,
    pub confirmation_state: Option<String>,
    pub verified_on_mylistings: bool,
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketSaleLedgerRecord {
    pub trade_id: String,
    pub profile: String,
    pub steam_id: String,
    pub purchase_id: String,
    pub listing_id: String,
    pub asset_id: String,
    pub market_hash_name: String,
    pub item_name: String,
    pub amount: i64,
    pub currency: i64,
    pub seller_fen: i64,
    pub fee_fen: Option<i64>,
    pub buyer_fen: Option<i64>,
    pub sold_at_ms: i64,
    pub day: String,
    pub state: String,
    pub first_seen_at_ms: i64,
    pub checked_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketSalesSyncRecord {
    pub profile: String,
    pub steam_id: String,
    pub last_checked_at_ms: Option<i64>,
    pub covered_from_ms: Option<i64>,
    pub covered_through_ms: Option<i64>,
    pub complete: bool,
    pub message: String,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountWalletCacheRecord {
    pub profile: String,
    pub steam_id: String,
    pub currency: i64,
    pub market_minimum: Option<i64>,
    pub currency_increment: Option<i64>,
    pub balance_minor: Option<i64>,
    #[serde(default)]
    pub delayed_balance_minor: Option<i64>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketRepriceMetaRecord {
    pub request_id: String,
    pub profile: String,
    pub reprice_count: u32,
    pub last_repriced_at_ms: i64,
    pub last_checked_at_ms: i64,
    pub last_reason: Option<String>,
    pub updated_at_ms: i64,
}

pub fn initialize(path: &Path) -> Result<()> {
    let db = SqliteConnection::open_readwrite_create(path)?;
    db.exec_batch(
        "CREATE TABLE IF NOT EXISTS probe_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            profile TEXT NOT NULL,
            executed_at_ms INTEGER NOT NULL,
            mode TEXT NOT NULL,
            ok INTEGER NOT NULL CHECK(ok IN (0,1)),
            player_id TEXT,
            save_generation INTEGER,
            tamer_level INTEGER,
            clock_offset_ms INTEGER,
            summary_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS account_blocks (
            profile TEXT PRIMARY KEY,
            reason_code TEXT NOT NULL,
            message TEXT NOT NULL,
            diagnostic_json TEXT NOT NULL,
            blocked_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS operator_resolutions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            profile TEXT NOT NULL,
            prior_reason_code TEXT NOT NULL,
            operator_note TEXT NOT NULL,
            prior_diagnostic_json TEXT NOT NULL,
            resolved_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS write_intents (
            request_id TEXT PRIMARY KEY,
            profile TEXT NOT NULL,
            op_kind TEXT NOT NULL,
            subject_id TEXT NOT NULL,
            payload_hash TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('in_flight', 'committed', 'aborted')),
            http_status INTEGER,
            receipt_json TEXT,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_write_intents_profile_status
            ON write_intents(profile, status);
        CREATE INDEX IF NOT EXISTS idx_write_intents_subject
            ON write_intents(profile, op_kind, subject_id, status);
        CREATE TABLE IF NOT EXISTS run_checkpoints (
            profile TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            stage INTEGER NOT NULL,
            difficulty TEXT NOT NULL,
            total_kills INTEGER NOT NULL,
            total_boss_kills INTEGER NOT NULL,
            egg_total INTEGER NOT NULL,
            box_total INTEGER NOT NULL,
            kill_gold_earned_total INTEGER NOT NULL,
            next_settle_after_ms INTEGER NOT NULL,
            save_generation INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS market_listings (
            request_id TEXT PRIMARY KEY,
            profile TEXT NOT NULL,
            asset_kind TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            export_status TEXT NOT NULL,
            grant_id TEXT,
            steam_item_id TEXT,
            market_hash_name TEXT,
            available_at_ms INTEGER,
            steam_listing_id TEXT,
            currency INTEGER,
            buyer_fen INTEGER,
            seller_fen INTEGER,
            fee_fen INTEGER,
            listing_status TEXT NOT NULL,
            confirmation_state TEXT,
            verified_on_mylistings INTEGER NOT NULL DEFAULT 0 CHECK(verified_on_mylistings IN (0,1)),
            last_error TEXT,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_market_listings_profile
            ON market_listings(profile, updated_at_ms);
        CREATE TABLE IF NOT EXISTS market_sales (
            trade_id TEXT PRIMARY KEY,
            profile TEXT NOT NULL,
            steam_id TEXT NOT NULL,
            purchase_id TEXT NOT NULL,
            listing_id TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            market_hash_name TEXT NOT NULL,
            item_name TEXT NOT NULL,
            amount INTEGER NOT NULL,
            currency INTEGER NOT NULL,
            seller_fen INTEGER NOT NULL,
            fee_fen INTEGER,
            buyer_fen INTEGER,
            sold_at_ms INTEGER NOT NULL,
            day TEXT NOT NULL,
            state TEXT NOT NULL,
            first_seen_at_ms INTEGER NOT NULL,
            checked_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_market_sales_profile_sold_at
            ON market_sales(profile, sold_at_ms);
        CREATE TABLE IF NOT EXISTS market_sales_sync (
            profile TEXT PRIMARY KEY,
            steam_id TEXT NOT NULL,
            last_checked_at_ms INTEGER,
            covered_from_ms INTEGER,
            covered_through_ms INTEGER,
            complete INTEGER NOT NULL DEFAULT 0 CHECK(complete IN (0,1)),
            message TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS account_wallet_cache (
            profile TEXT PRIMARY KEY,
            steam_id TEXT NOT NULL,
            currency INTEGER NOT NULL,
            market_minimum INTEGER,
            currency_increment INTEGER,
            balance_minor INTEGER,
            delayed_balance_minor INTEGER,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS market_reprice_meta (
            request_id TEXT PRIMARY KEY,
            profile TEXT NOT NULL,
            reprice_count INTEGER NOT NULL DEFAULT 0,
            last_repriced_at_ms INTEGER NOT NULL DEFAULT 0,
            last_checked_at_ms INTEGER NOT NULL DEFAULT 0,
            last_reason TEXT,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_market_reprice_meta_profile
            ON market_reprice_meta(profile, updated_at_ms);",
    )?;
    if !has_column_readonly(&db, "account_wallet_cache", "delayed_balance_minor")? {
        let tx = db.begin_immediate()?;
        if !has_column_readonly(&db, "account_wallet_cache", "delayed_balance_minor")? {
            db.exec_batch(
                "ALTER TABLE account_wallet_cache ADD COLUMN delayed_balance_minor INTEGER;",
            )?;
        }
        tx.commit()?;
    }
    Ok(())
}

pub fn record_probe_run(path: &Path, record: &ProbeRunRecord) -> Result<()> {
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let summary_json = serde_json::to_string(&record.summary)?;
    let player_id = record
        .player_id
        .as_deref()
        .map(SqlValue::Text)
        .unwrap_or(SqlValue::Null);
    let save_generation = record
        .save_generation
        .map(SqlValue::Int)
        .unwrap_or(SqlValue::Null);
    let tamer_level = record
        .tamer_level
        .map(|v| SqlValue::Int(i64::from(v)))
        .unwrap_or(SqlValue::Null);
    let clock_offset = record
        .clock_offset_ms
        .map(SqlValue::Int)
        .unwrap_or(SqlValue::Null);
    db.execute(
        "INSERT INTO probe_runs (profile, executed_at_ms, mode, ok, player_id, save_generation, tamer_level, clock_offset_ms, summary_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        &[
            SqlValue::Text(&record.profile),
            SqlValue::Int(record.executed_at_ms),
            SqlValue::Text(&record.mode),
            SqlValue::Int(i64::from(record.ok)),
            player_id,
            save_generation,
            tamer_level,
            clock_offset,
            SqlValue::Text(&summary_json),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn set_account_block(path: &Path, block: &AccountBlock) -> Result<()> {
    store_account_block(path, block, true)
}

/// Record a pause without replacing an earlier unresolved block.
pub fn set_account_block_if_absent(path: &Path, block: &AccountBlock) -> Result<()> {
    store_account_block(path, block, false)
}

/// Stores a singleton reprice pause only while the exact sell intent is still unresolved.
pub fn set_reprice_sell_account_block_if_pending(
    path: &Path,
    block: &AccountBlock,
    request_id: &str,
) -> Result<bool> {
    if block.reason_code != "UNRESOLVED_WRITE_INTENT"
        || !is_reprice_sell_block_diagnostic(&block.diagnostic, request_id)
    {
        return Err(LedgerError::InvalidInput("invalid singleton reprice sell block".into()));
    }
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let pending = tx.prepare(
        "SELECT 1 FROM write_intents WHERE request_id = ?1 AND profile = ?2
           AND op_kind = 'market_reprice_sellitem' AND status = 'in_flight'",
    )?.query_one_opt(
        &[SqlValue::Text(request_id), SqlValue::Text(&block.profile)],
        |row| row.get_i64(0),
    )?.is_some();
    if pending {
        store_account_block_in_tx(&tx, block, false)?;
    }
    tx.commit()?;
    Ok(pending)
}

fn store_account_block(path: &Path, block: &AccountBlock, replace_existing: bool) -> Result<()> {
    if block.profile.trim().is_empty() || block.reason_code.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "profile and reason_code must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    store_account_block_in_tx(&tx, block, replace_existing)?;
    tx.commit()?;
    Ok(())
}

fn store_account_block_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    block: &AccountBlock,
    replace_existing: bool,
) -> Result<()> {
    let diag = serde_json::to_string(&block.diagnostic)?;
    tx.execute(
        "INSERT INTO account_blocks (profile, reason_code, message, diagnostic_json, blocked_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(profile) DO UPDATE SET
            reason_code = excluded.reason_code,
            message = excluded.message,
            diagnostic_json = excluded.diagnostic_json,
            blocked_at_ms = excluded.blocked_at_ms
         WHERE ?6",
        &[
            SqlValue::Text(&block.profile),
            SqlValue::Text(&block.reason_code),
            SqlValue::Text(&block.message),
            SqlValue::Text(&diag),
            SqlValue::Int(block.blocked_at_ms),
            SqlValue::Int(i64::from(replace_existing)),
        ],
    )?;
    Ok(())
}

pub fn get_account_block(path: &Path, profile: &str) -> Result<Option<AccountBlock>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "account_blocks")? {
        return Ok(None);
    }
    let row = db
        .prepare(
            "SELECT profile, reason_code, message, diagnostic_json, blocked_at_ms
             FROM account_blocks WHERE profile = ?1",
        )?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok((
                r.get_string(0)?,
                r.get_string(1)?,
                r.get_string(2)?,
                r.get_string(3)?,
                r.get_i64(4)?,
            ))
        })?;
    match row {
        Some((profile, reason_code, message, diagnostic_json, blocked_at_ms)) => {
            Ok(Some(AccountBlock {
                profile,
                reason_code,
                message,
                diagnostic: serde_json::from_str(&diagnostic_json)?,
                blocked_at_ms,
            }))
        }
        None => Ok(None),
    }
}

fn has_table_readonly(db: &SqliteConnection, table_name: &str) -> Result<bool> {
    Ok(db
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1")?
        .query_one_opt(&[SqlValue::Text(table_name)], |r| r.get_i64(0))?
        .is_some())
}

fn has_column_readonly(
    db: &SqliteConnection,
    table_name: &str,
    column_name: &str,
) -> Result<bool> {
    Ok(db
        .prepare("SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2")?
        .query_one_opt(&[SqlValue::Text(table_name), SqlValue::Text(column_name)], |r| {
            r.get_i64(0)
        })?
        .is_some())
}

#[derive(Debug, Clone, Default)]
pub struct AccountLedgerSummaryReadonly {
    pub block: Option<AccountBlock>,
    pub checkpoint: Option<RunCheckpoint>,
    pub in_flight_request_ids: Vec<String>,
    pub market_listings: Vec<MarketListingLedgerRecord>,
}

/// Opens the SQLite ledger once inside a consistent `BEGIN DEFERRED` read-only snapshot
/// (via native `SqliteConnection::open_readonly` with `PRAGMA query_only=ON`, `WAL_READ_LOCK`,
/// `busy_timeout=5000`, and `temp_store=MEMORY` — never `?immutable=1` and never `%TEMP%` copy)
/// and gathers block, checkpoint, in-flight intent request IDs (checking both canonical and
/// alternate keys), and market listings for `profile` (tolerating missing tables).
pub fn read_account_ledger_summary_readonly(
    path: &Path,
    profile: &str,
    alt_block_key: Option<&str>,
) -> Result<AccountLedgerSummaryReadonly> {
    if !path.is_file() {
        return Ok(AccountLedgerSummaryReadonly::default());
    }
    let db = SqliteConnection::open_readonly(path)?;
    db.execute("BEGIN DEFERRED", &[])?;
    let res = (|| -> Result<AccountLedgerSummaryReadonly> {
        let mut out = AccountLedgerSummaryReadonly::default();
        let mut keys = vec![profile];
        if let Some(alt) = alt_block_key.filter(|k| *k != profile) {
            keys.push(alt);
        }

        if has_table_readonly(&db, "account_blocks")? {
            for key in &keys {
                let row = db
                    .prepare(
                        "SELECT profile, reason_code, message, diagnostic_json, blocked_at_ms
                         FROM account_blocks WHERE profile = ?1",
                    )?
                    .query_one_opt(&[SqlValue::Text(key)], |r| {
                        Ok((
                            r.get_string(0)?,
                            r.get_string(1)?,
                            r.get_string(2)?,
                            r.get_string(3)?,
                            r.get_i64(4)?,
                        ))
                    })?;
                if let Some((p, reason_code, message, diagnostic_json, blocked_at_ms)) = row {
                    out.block = Some(AccountBlock {
                        profile: p,
                        reason_code,
                        message,
                        diagnostic: serde_json::from_str(&diagnostic_json).unwrap_or(Value::Null),
                        blocked_at_ms,
                    });
                    break;
                }
            }
        }

        if has_table_readonly(&db, "run_checkpoints")? {
            out.checkpoint = db
                .prepare(
                    "SELECT profile, run_id, stage, difficulty, total_kills, total_boss_kills,
                            egg_total, box_total, kill_gold_earned_total, next_settle_after_ms,
                            save_generation, updated_at_ms
                     FROM run_checkpoints WHERE profile = ?1",
                )?
                .query_one_opt(&[SqlValue::Text(profile)], |r| {
                    Ok(RunCheckpoint {
                        profile: r.get_string(0)?,
                        run_id: r.get_string(1)?,
                        stage: r.get_i64(2)?.max(0) as u32,
                        difficulty: r.get_string(3)?,
                        total_kills: r.get_i64(4)?.max(0) as u64,
                        total_boss_kills: r.get_i64(5)?.max(0) as u64,
                        egg_total: r.get_i64(6)?.max(0) as u64,
                        box_total: r.get_i64(7)?.max(0) as u64,
                        kill_gold_earned_total: r.get_i64(8)?.max(0) as u64,
                        next_settle_after_ms: r.get_i64(9)?.max(0) as u64,
                        save_generation: r.get_i64(10)?,
                        updated_at_ms: r.get_i64(11)?,
                    })
                })?;
        }

        if has_table_readonly(&db, "write_intents")? {
            for key in &keys {
                let ids = db
                    .prepare(
                        "SELECT request_id FROM write_intents
                         WHERE profile = ?1 AND status = 'in_flight'
                         ORDER BY created_at_ms ASC",
                    )?
                    .query_map(&[SqlValue::Text(key)], |r| r.get_string(0))?;
                for id in ids {
                    if !out.in_flight_request_ids.contains(&id) {
                        out.in_flight_request_ids.push(id);
                    }
                }
            }
        }

        if has_table_readonly(&db, "market_listings")? {
            for key in &keys {
                let rows = db
                    .prepare(
                        "SELECT request_id, profile, asset_kind, instance_id, export_status,
                                grant_id, steam_item_id, market_hash_name, available_at_ms,
                                steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
                                listing_status, confirmation_state, verified_on_mylistings,
                                last_error, created_at_ms, updated_at_ms
                         FROM market_listings WHERE profile = ?1 ORDER BY updated_at_ms DESC",
                    )?
                    .query_map(&[SqlValue::Text(key)], decode_market_listing_row)?;
                for row in rows {
                    if !out
                        .market_listings
                        .iter()
                        .any(|r| r.request_id == row.request_id)
                    {
                        out.market_listings.push(row);
                    }
                }
            }
        }

        Ok(out)
    })();
    let _ = db.execute("COMMIT", &[]);
    res
}

pub fn list_account_blocks(path: &Path) -> Result<Vec<AccountBlock>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "account_blocks")? {
        return Ok(Vec::new());
    }
    let rows = db
        .prepare(
            "SELECT profile, reason_code, message, diagnostic_json, blocked_at_ms
             FROM account_blocks ORDER BY blocked_at_ms DESC",
        )?
        .query_map(&[], |r| {
            Ok((
                r.get_string(0)?,
                r.get_string(1)?,
                r.get_string(2)?,
                r.get_string(3)?,
                r.get_i64(4)?,
            ))
        })?;
    let mut out = Vec::with_capacity(rows.len());
    for (profile, reason_code, message, diagnostic_json, blocked_at_ms) in rows {
        out.push(AccountBlock {
            profile,
            reason_code,
            message,
            diagnostic: serde_json::from_str(&diagnostic_json)?,
            blocked_at_ms,
        });
    }
    Ok(out)
}

/// Controlled manual clear of a fail-closed account block with mandatory operator audit note.
pub fn clear_account_block_with_audit(
    path: &Path,
    profile: &str,
    operator_note: &str,
    resolved_at_ms: i64,
) -> Result<OperatorResolution> {
    let note = operator_note.trim();
    if note.is_empty() || note.chars().count() > 240 {
        return Err(LedgerError::InvalidInput(
            "operator_note must be non-empty and <= 240 characters".into(),
        ));
    }
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let existing = db
        .prepare("SELECT reason_code, diagnostic_json FROM account_blocks WHERE profile = ?1")?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok((r.get_string(0)?, r.get_string(1)?))
        })?
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!("no active block found for profile {profile}"))
        })?;
    let (prior_reason_code, prior_diag_raw) = existing;
    db.execute(
        "INSERT INTO operator_resolutions (profile, prior_reason_code, operator_note, prior_diagnostic_json, resolved_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        &[
            SqlValue::Text(profile),
            SqlValue::Text(&prior_reason_code),
            SqlValue::Text(note),
            SqlValue::Text(&prior_diag_raw),
            SqlValue::Int(resolved_at_ms),
        ],
    )?;
    db.execute(
        "DELETE FROM account_blocks WHERE profile = ?1",
        &[SqlValue::Text(profile)],
    )?;
    let has_write_intents = db
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'write_intents'")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .is_some();
    if has_write_intents {
        let clear_reason = serde_json::to_string(&serde_json::json!({
            "clearedByOperator": true,
            "operatorNote": note,
        }))?;
        db.execute(
            "UPDATE write_intents
             SET status = 'aborted', receipt_json = ?2, updated_at_ms = ?3
             WHERE profile = ?1 AND status = 'in_flight'",
            &[
                SqlValue::Text(profile),
                SqlValue::Text(&clear_reason),
                SqlValue::Int(resolved_at_ms),
            ],
        )?;
    }
    tx.commit()?;
    Ok(OperatorResolution {
        profile: profile.to_string(),
        prior_reason_code,
        operator_note: note.to_string(),
        prior_diagnostic: serde_json::from_str(&prior_diag_raw)?,
        resolved_at_ms,
    })
}

/// CAS-verified block clearance for interactive Web control plane.
/// Fails closed if:
/// - The block's `reason_code` or `blocked_at_ms` has changed since the operator reviewed it (`BLOCK_CHANGED`),
/// - Any `in_flight` write_intent exists for `profile` that is not explicitly listed in `abort_in_flight_request_ids` (`IN_FLIGHT_INTENTS_PRESENT`).
pub fn clear_account_block_with_audit_cas(
    path: &Path,
    profile: &str,
    extra_profile_keys: &[&str],
    note: &str,
    resolved_at_ms: i64,
    expected_reason_code: &str,
    expected_blocked_at_ms: i64,
    abort_in_flight_request_ids: &[String],
) -> Result<(OperatorResolution, usize)> {
    let note = note.trim();
    if note.is_empty() || note.chars().count() > 240 {
        return Err(LedgerError::InvalidInput(
            "operator_note must be non-empty and <= 240 characters".into(),
        ));
    }
    let mut keys: Vec<&str> = vec![profile];
    for extra in extra_profile_keys {
        if !extra.trim().is_empty() && !keys.contains(extra) {
            keys.push(extra);
        }
    }

    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let mut matched_block: Option<(&str, String, String, i64)> = None;
    for key in &keys {
        if let Some((reason_code, diag_raw, blocked_at_ms)) = db
            .prepare("SELECT reason_code, diagnostic_json, blocked_at_ms FROM account_blocks WHERE profile = ?1")?
            .query_one_opt(&[SqlValue::Text(key)], |r| {
                Ok((r.get_string(0)?, r.get_string(1)?, r.get_i64(2)?))
            })?
        {
            if reason_code == expected_reason_code && blocked_at_ms == expected_blocked_at_ms {
                matched_block = Some((*key, reason_code, diag_raw, blocked_at_ms));
                break;
            }
            return Err(LedgerError::InvalidInput(format!(
                "BLOCK_CHANGED: current block ({reason_code} @ {blocked_at_ms}) differs from reviewed ({expected_reason_code} @ {expected_blocked_at_ms}); refresh before clearing"
            )));
        }
    }
    let (block_key, prior_reason_code, prior_diag_raw, _actual_blocked_at_ms) = matched_block
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!("no active block found for profile {profile}"))
        })?;

    let has_write_intents = has_table_readonly(&db, "write_intents")?;
    let mut aborted_count = 0usize;
    if has_write_intents {
        let mut active_in_flight: Vec<(String, String)> = Vec::new();
        for key in &keys {
            let rows = db
                .prepare(
                    "SELECT request_id FROM write_intents
                     WHERE profile = ?1 AND status = 'in_flight'
                     ORDER BY created_at_ms ASC",
                )?
                .query_map(&[SqlValue::Text(key)], |r| r.get_string(0))?;
            for req_id in rows {
                active_in_flight.push(((*key).to_string(), req_id));
            }
        }

        let approved: std::collections::BTreeSet<&str> = abort_in_flight_request_ids
            .iter()
            .map(String::as_str)
            .collect();
        let unapproved: Vec<&String> = active_in_flight
            .iter()
            .map(|(_, id)| id)
            .filter(|id| !approved.contains(id.as_str()))
            .collect();
        if !unapproved.is_empty() {
            return Err(LedgerError::InvalidInput(format!(
                "IN_FLIGHT_INTENTS_PRESENT: {} unapproved in-flight write intent(s) require explicit review before aborting",
                unapproved.len()
            )));
        }
        if !active_in_flight.is_empty() {
            let clear_reason = serde_json::to_string(&serde_json::json!({
                "clearedByOperator": true,
                "operatorNote": note,
            }))?;
            for (intent_key, req_id) in &active_in_flight {
                db.execute(
                    "UPDATE write_intents
                     SET status = 'aborted', receipt_json = ?2, updated_at_ms = ?3
                     WHERE profile = ?1 AND request_id = ?4 AND status = 'in_flight'",
                    &[
                        SqlValue::Text(intent_key),
                        SqlValue::Text(&clear_reason),
                        SqlValue::Int(resolved_at_ms),
                        SqlValue::Text(req_id),
                    ],
                )?;
                aborted_count += 1;
            }
        }
    }

    db.execute(
        "INSERT INTO operator_resolutions (profile, prior_reason_code, operator_note, prior_diagnostic_json, resolved_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        &[
            SqlValue::Text(block_key),
            SqlValue::Text(&prior_reason_code),
            SqlValue::Text(note),
            SqlValue::Text(&prior_diag_raw),
            SqlValue::Int(resolved_at_ms),
        ],
    )?;
    db.execute(
        "DELETE FROM account_blocks WHERE profile = ?1",
        &[SqlValue::Text(block_key)],
    )?;
    tx.commit()?;
    Ok((
        OperatorResolution {
            profile: block_key.to_string(),
            prior_reason_code,
            operator_note: note.to_string(),
            prior_diagnostic: serde_json::from_str(&prior_diag_raw).unwrap_or(Value::Null),
            resolved_at_ms,
        },
        aborted_count,
    ))
}

fn is_one_shot_subject_op(op_kind: &str) -> bool {
    matches!(
        op_kind,
        "start_incubation"
            | "hatch_claim"
            | "release_monster"
            | "select_starters"
            | "purchase_mastery"
            | "disassemble"
            | "run_settle"
            | "marketplace_export"
            | "market_confirm_2fa"
    )
}

fn is_market_write_intent_op(op_kind: &str) -> bool {
    op_kind.starts_with("market_") || op_kind == "marketplace_export"
}

/// Legacy pre-fix `price_refresh` accidentally called `begin_write_intent(db, req_id, profile, "market_sell_item", asset_id, ...)`,
/// storing `profile = listing_request_id`, `op_kind = canonical_profile`, `subject_id = "market_sell_item"`,
/// `request_id = asset_id` inside the per-account ledger DB.
fn is_legacy_swapped_market_sell_intent(row: &WriteIntentRecord, canonical_profile: &str) -> bool {
    row.op_kind == canonical_profile && row.subject_id == "market_sell_item"
}

fn is_market_or_ambiguous_in_flight_row(row: &WriteIntentRecord, canonical_profile: &str) -> bool {
    if row.profile == canonical_profile {
        is_market_write_intent_op(&row.op_kind)
    } else {
        // Any in-flight row in this account's DB whose `profile != canonical_profile` is either a
        // recognized legacy swapped-arg `market_sell_item` row or an ambiguous malformed row;
        // both must block fresh market writes fail-closed.
        true
    }
}

fn query_unresolved_market_intents_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    profile: &str,
    exclude_request_id: Option<&str>,
) -> Result<Vec<WriteIntentRecord>> {
    let rows = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE status = 'in_flight'
             ORDER BY created_at_ms ASC",
        )?
        .query_map(&[], decode_intent_row)?;
    Ok(rows
        .into_iter()
        .filter(|r| {
            exclude_request_id.is_none_or(|ex| r.request_id != ex)
                && is_market_or_ambiguous_in_flight_row(r, profile)
        })
        .collect())
}

/// Strictly read-only account-wide lookup of unresolved market (and legacy swapped-arg / ambiguous)
/// in-flight write intents in the per-account ledger DB.
pub fn list_unresolved_market_write_intents_readonly(
    path: &Path,
    profile: &str,
) -> Result<Vec<WriteIntentRecord>> {
    if !path.is_file() || profile.trim().is_empty() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(Vec::new());
    }
    let rows = db
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE status = 'in_flight'
             ORDER BY created_at_ms ASC",
        )?
        .query_map(&[], decode_intent_row)?;
    Ok(rows
        .into_iter()
        .filter(|r| is_market_or_ambiguous_in_flight_row(r, profile))
        .collect())
}

/// Returns `true` if the per-account ledger DB contains ANY unresolved market write intent
/// (canonical, legacy swapped-argument `market_sell_item`, or ambiguous non-canonical row).
pub fn has_unresolved_market_write_intents(path: &Path, profile: &str) -> Result<bool> {
    Ok(!list_unresolved_market_write_intents_readonly(path, profile)?.is_empty())
}

fn classify_in_flight_market_sell_intents(
    rows: Vec<WriteIntentRecord>,
    profile: &str,
    listing_request_id: &str,
    asset_id: &str,
) -> Result<Option<WriteIntentRecord>> {
    let mut exact_matches: Vec<WriteIntentRecord> = Vec::new();
    for row in rows {
        if row.profile != profile {
            if is_legacy_swapped_market_sell_intent(&row, profile) {
                let matches_req = row.profile == listing_request_id;
                let matches_asset = !asset_id.is_empty() && row.request_id == asset_id;
                if matches_req && matches_asset {
                    exact_matches.push(row);
                } else if matches_req || matches_asset {
                    return Err(LedgerError::InvalidInput(format!(
                        "quarantined ambiguous legacy market_sell_item intent (profile={}, request_id={}) for listing={} asset={}",
                        row.profile, row.request_id, listing_request_id, asset_id
                    )));
                }
            } else {
                return Err(LedgerError::InvalidInput(format!(
                    "quarantined ambiguous non-canonical in_flight write_intent (profile={}, op_kind={}, subject_id={}, request_id={})",
                    row.profile, row.op_kind, row.subject_id, row.request_id
                )));
            }
            continue;
        }
        if row.op_kind != "market_sell_item" {
            continue;
        }
        let receipt_listing_req = row
            .receipt
            .as_ref()
            .and_then(|v| v.get("listingRequestId").and_then(Value::as_str));
        let matches_req = row.request_id == listing_request_id
            || receipt_listing_req == Some(listing_request_id);
        let matches_asset = !asset_id.is_empty() && row.subject_id == asset_id;
        if matches_req && (matches_asset || asset_id.is_empty()) {
            exact_matches.push(row);
        } else if matches_asset && receipt_listing_req.is_none() {
            exact_matches.push(row);
        } else if matches_req || matches_asset {
            return Err(LedgerError::InvalidInput(format!(
                "quarantined ambiguous canonical market_sell_item intent (request_id={}, subject_id={}) for listing={} asset={}",
                row.request_id, row.subject_id, listing_request_id, asset_id
            )));
        }
    }
    match exact_matches.len() {
        0 => Ok(None),
        1 => Ok(exact_matches.into_iter().next()),
        n => Err(LedgerError::InvalidInput(format!(
            "quarantined {n} duplicate in-flight market_sell_item intents for listing={listing_request_id} asset={asset_id}"
        ))),
    }
}

/// Strictly read-only lookup for the unique in-flight `market_sell_item` intent belonging to
/// `(profile, listing_request_id, asset_id)`. Recognizes both canonical and exact legacy
/// swapped-argument rows, and returns `Err` (fail-closed quarantine) on any ambiguous row.
pub fn find_in_flight_market_sell_intent_readonly(
    path: &Path,
    profile: &str,
    listing_request_id: &str,
    asset_id: &str,
) -> Result<Option<WriteIntentRecord>> {
    if !path.is_file() || profile.trim().is_empty() || listing_request_id.trim().is_empty() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(None);
    }
    let rows = db
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE status = 'in_flight'
             ORDER BY created_at_ms ASC",
        )?
        .query_map(&[], decode_intent_row)?;
    classify_in_flight_market_sell_intents(rows, profile, listing_request_id, asset_id)
}

/// Strictly read-only discovery helper: joins unresolved in-flight `market_sell_item` intents
/// (canonical OR legacy swapped-argument rows where `op_kind == profile && subject_id == "market_sell_item"`)
/// to their exact matching `market_listings.request_id`, even when the listing row is already
/// `verified_active` or `verified_sold`.
pub fn find_listing_ids_with_stranded_market_sell_intents_readonly(
    path: &Path,
    profile: &str,
    listings: &[MarketListingLedgerRecord],
) -> Result<Vec<String>> {
    if !path.is_file() || profile.trim().is_empty() || listings.is_empty() {
        return Ok(Vec::new());
    }
    let intents = list_unresolved_market_write_intents_readonly(path, profile)?;
    if intents.is_empty() {
        return Ok(Vec::new());
    }
    let mut matched_req_ids: Vec<String> = Vec::new();
    for intent in &intents {
        let is_legacy = intent.profile != profile && is_legacy_swapped_market_sell_intent(intent, profile);
        let is_canonical = intent.profile == profile && intent.op_kind == "market_sell_item";
        if !is_legacy && !is_canonical {
            continue;
        }
        let receipt_listing_req = intent
            .receipt
            .as_ref()
            .and_then(|v| v.get("listingRequestId").and_then(Value::as_str));
        let matching_listings: Vec<&MarketListingLedgerRecord> = listings
            .iter()
            .filter(|l| {
                if l.profile != profile {
                    return false;
                }
                let asset = l.steam_item_id.as_deref().map(str::trim).unwrap_or("");
                if is_legacy {
                    l.request_id == intent.profile && !asset.is_empty() && intent.request_id == asset
                } else {
                    let matches_req = intent.request_id == l.request_id
                        || receipt_listing_req == Some(l.request_id.as_str());
                    let matches_asset = !asset.is_empty() && intent.subject_id == asset;
                    (matches_req && (matches_asset || asset.is_empty()))
                        || (matches_asset && receipt_listing_req.is_none())
                }
            })
            .collect();
        if matching_listings.len() == 1 {
            let rid = &matching_listings[0].request_id;
            if !matched_req_ids.iter().any(|existing| existing == rid) {
                matched_req_ids.push(rid.clone());
            }
        }
    }
    Ok(matched_req_ids)
}

/// Strictly read-only discovery helper: joins unresolved in-flight `market_confirm_2fa` intents
/// to their exact matching `market_listings.request_id` (by `subject_id == steam_listing_id` or
/// `receipt.listingRequestId == request_id`), even when the listing row is already `verified_active`
/// or `verified_sold`.
pub fn find_listing_ids_with_in_flight_confirmations_readonly(
    path: &Path,
    profile: &str,
    listings: &[MarketListingLedgerRecord],
) -> Result<Vec<String>> {
    if !path.is_file() || profile.trim().is_empty() || listings.is_empty() {
        return Ok(Vec::new());
    }
    let intents = list_unresolved_market_write_intents_readonly(path, profile)?;
    let mut matched_req_ids: Vec<String> = Vec::new();
    for intent in &intents {
        if intent.profile != profile || intent.op_kind != "market_confirm_2fa" {
            continue;
        }
        let receipt_req = intent
            .receipt
            .as_ref()
            .and_then(|v| v.get("listingRequestId").and_then(Value::as_str));
        let matching_listings: Vec<&MarketListingLedgerRecord> = listings
            .iter()
            .filter(|l| {
                if l.profile != profile {
                    return false;
                }
                let by_req = receipt_req == Some(l.request_id.as_str());
                let by_lid = l
                    .steam_listing_id
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|lid| !lid.is_empty() && lid == intent.subject_id);
                by_req || by_lid
            })
            .collect();
        if matching_listings.len() == 1 {
            let rid = &matching_listings[0].request_id;
            if !matched_req_ids.iter().any(|existing| existing == rid) {
                matched_req_ids.push(rid.clone());
            }
        }
    }
    Ok(matched_req_ids)
}

/// Strictly read-only lookup for the latest durable sell dispatch timestamp (`dispatchedAtMs` or
/// intent `created_at_ms`) matching `(profile, listing_request_id, asset_id)` across committed or
/// in-flight `market_sell_item`, `market_reprice_sellitem`, and legacy swapped-arg intents.
pub fn find_latest_market_sell_dispatch_ms_readonly(
    path: &Path,
    profile: &str,
    listing_request_id: &str,
    asset_id: &str,
) -> Result<Option<i64>> {
    if !path.is_file() || profile.trim().is_empty() || listing_request_id.trim().is_empty() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(None);
    }
    let rows = db
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE status IN ('committed', 'in_flight')
             ORDER BY created_at_ms DESC",
        )?
        .query_map(&[], decode_intent_row)?;
    let asset = asset_id.trim();
    for row in rows {
        let matched = if row.profile != profile {
            is_legacy_swapped_market_sell_intent(&row, profile)
                && row.profile == listing_request_id
                && !asset.is_empty()
                && row.request_id == asset
        } else if row.op_kind == "market_sell_item" {
            let receipt_req = row
                .receipt
                .as_ref()
                .and_then(|v| v.get("listingRequestId").and_then(Value::as_str));
            let matches_req = row.request_id == listing_request_id
                || receipt_req == Some(listing_request_id);
            let matches_asset = !asset.is_empty() && row.subject_id == asset;
            (matches_req && (matches_asset || asset.is_empty()))
                || (matches_asset && receipt_req.is_none())
        } else if row.op_kind == "market_reprice_sellitem" {
            let receipt_req = row
                .receipt
                .as_ref()
                .and_then(|v| v.get("repriceRequestId").and_then(Value::as_str));
            let matches_req = receipt_req == Some(listing_request_id);
            let matches_asset = !asset.is_empty() && row.subject_id == asset;
            matches_req || (matches_asset && receipt_req.is_none())
        } else {
            false
        };
        if matched {
            let ts = row
                .receipt
                .as_ref()
                .and_then(|v| v.get("dispatchedAtMs").and_then(Value::as_i64))
                .filter(|&ms| ms > 0)
                .or_else(|| (row.created_at_ms > 0).then_some(row.created_at_ms));
            if ts.is_some() {
                return Ok(ts);
            }
        }
    }
    Ok(None)
}

/// Phase-1 durable write-ahead intent registration.
/// Never permits blind replay if an identical `(request_id)` or active `(profile, op_kind, subject_id)`
/// is already `in_flight` or `committed`.
pub fn begin_write_intent(
    path: &Path,
    profile: &str,
    op_kind: &str,
    subject_id: &str,
    request_id: &str,
    payload_hash: &str,
    now_ms: i64,
) -> Result<WriteIntentDecision> {
    validate_write_intent_ids(profile, op_kind, subject_id, request_id)?;
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let decision = begin_write_intent_in_tx(
        &tx, profile, op_kind, subject_id, request_id, payload_hash, None, now_ms,
    )?;
    tx.commit()?;
    Ok(decision)
}

fn validate_write_intent_ids(
    profile: &str,
    op_kind: &str,
    subject_id: &str,
    request_id: &str,
) -> Result<()> {
    if profile.trim().is_empty()
        || op_kind.trim().is_empty()
        || subject_id.trim().is_empty()
        || request_id.trim().is_empty()
    {
        return Err(LedgerError::InvalidInput(
            "write intent identifiers must be non-empty".into(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn begin_write_intent_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    profile: &str,
    op_kind: &str,
    subject_id: &str,
    request_id: &str,
    payload_hash: &str,
    checkpoint: Option<&Value>,
    now_ms: i64,
) -> Result<WriteIntentDecision> {
    if let Some(existing) = query_intent_by_request_id(tx, request_id)? {
        if existing.payload_hash != payload_hash {
            return Err(LedgerError::InvalidInput(format!(
                "write intent request_id {request_id} reused with mismatched payload_hash"
            )));
        }
        return match existing.status.as_str() {
            "committed" => Ok(WriteIntentDecision::AlreadyCommitted(existing)),
            "in_flight" => Ok(WriteIntentDecision::InFlightUnknown(existing)),
            "aborted" => Err(LedgerError::InvalidInput(format!(
                "write intent request_id {request_id} was already aborted; generate a new request_id"
            ))),
            other => Err(LedgerError::InvalidInput(format!(
                "write intent request_id {request_id} has unexpected status {other}"
            ))),
        };
    }

    if let Some(in_flight) = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status, receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND op_kind = ?2 AND subject_id = ?3 AND status = 'in_flight'
             LIMIT 1",
        )?
        .query_one_opt(
            &[
                SqlValue::Text(profile),
                SqlValue::Text(op_kind),
                SqlValue::Text(subject_id),
            ],
            decode_intent_row,
        )?
    {
        return Ok(WriteIntentDecision::InFlightUnknown(in_flight));
    }

    if is_one_shot_subject_op(op_kind) {
        if let Some(committed) = tx
            .prepare(
                "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status, receipt_json, created_at_ms, updated_at_ms
                 FROM write_intents
                 WHERE profile = ?1 AND op_kind = ?2 AND subject_id = ?3 AND status = 'committed'
                 LIMIT 1",
            )?
            .query_one_opt(
                &[
                    SqlValue::Text(profile),
                    SqlValue::Text(op_kind),
                    SqlValue::Text(subject_id),
                ],
                decode_intent_row,
            )?
        {
            return Ok(WriteIntentDecision::AlreadyCommitted(committed));
        }
    }

    let checkpoint_json = checkpoint.map(serde_json::to_string).transpose()?;
    tx.execute(
        "INSERT INTO write_intents (request_id, profile, op_kind, subject_id, payload_hash, status, http_status, receipt_json, created_at_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 'in_flight', NULL, ?6, ?7, ?7)",
        &[
            SqlValue::Text(request_id),
            SqlValue::Text(profile),
            SqlValue::Text(op_kind),
            SqlValue::Text(subject_id),
            SqlValue::Text(payload_hash),
            checkpoint_json.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(now_ms),
        ],
    )?;
    Ok(WriteIntentDecision::New)
}

/// Phase-2 commit once server receipt (or reconciled server state evidence) is verified.
pub fn commit_write_intent(
    path: &Path,
    request_id: &str,
    http_status: u16,
    receipt: &Value,
    now_ms: i64,
) -> Result<()> {
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let receipt_json = serde_json::to_string(receipt)?;
    db.execute(
        "UPDATE write_intents
         SET status = 'committed', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND status = 'in_flight'",
        &[
            SqlValue::Text(request_id),
            SqlValue::Int(i64::from(http_status)),
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Marks a write intent aborted ONLY when definitive evidence confirms it never executed (e.g., pre-dispatch error or 4xx business rejection).
pub fn abort_write_intent(
    path: &Path,
    request_id: &str,
    http_status: Option<u16>,
    reason: &Value,
    now_ms: i64,
) -> Result<()> {
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let reason_json = serde_json::to_string(reason)?;
    let status_val = http_status
        .map(|s| SqlValue::Int(i64::from(s)))
        .unwrap_or(SqlValue::Null);
    db.execute(
        "UPDATE write_intents
         SET status = 'aborted', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND status = 'in_flight'",
        &[
            SqlValue::Text(request_id),
            status_val,
            SqlValue::Text(&reason_json),
            SqlValue::Int(now_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Named-parameter request for atomically claiming a `market_listings` row and recording
/// its `market_sell_item` write-ahead intent in a single SQLite transaction.
#[derive(Debug, Clone)]
pub struct MarketSellAttemptRequest {
    pub profile: String,
    pub listing_request_id: String,
    pub attempt_request_id: String,
    pub asset_id: String,
    pub payload_hash: String,
    pub listing: MarketListingLedgerRecord,
    pub now_ms: i64,
}

/// Outcome of a 2FA mobile confirmation attempt for `finish_market_confirmation_attempt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketConfirmAttemptOutcome {
    Accepted,
    Unknown,
    RejectedBeforeDispatch,
}

fn merge_json_object(base: Option<Value>, patch: &Value, protected_keys: &[&str]) -> Value {
    let mut merged = match base {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    match patch {
        Value::Object(map) => {
            for (k, v) in map {
                if !protected_keys.contains(&k.as_str()) {
                    merged.insert(k.clone(), v.clone());
                }
            }
        }
        other => {
            merged.insert("detail".into(), other.clone());
        }
    }
    Value::Object(merged)
}

fn update_market_listing_exact_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    rec: &MarketListingLedgerRecord,
) -> Result<usize> {
    let changed = tx.execute(
        "UPDATE market_listings
         SET export_status = ?3,
             grant_id = COALESCE(?4, grant_id),
             steam_item_id = COALESCE(?5, steam_item_id),
             market_hash_name = COALESCE(?6, market_hash_name),
             available_at_ms = COALESCE(?7, available_at_ms),
             steam_listing_id = ?8,
             currency = COALESCE(?9, currency),
             buyer_fen = COALESCE(?10, buyer_fen),
             seller_fen = COALESCE(?11, seller_fen),
             fee_fen = COALESCE(?12, fee_fen),
             listing_status = ?13,
             confirmation_state = ?14,
             verified_on_mylistings = ?15,
             last_error = ?16,
             updated_at_ms = ?17
         WHERE request_id = ?1 AND profile = ?2",
        &[
            SqlValue::Text(&rec.request_id),
            SqlValue::Text(&rec.profile),
            SqlValue::Text(&rec.export_status),
            rec.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.steam_item_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.steam_listing_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Text(&rec.listing_status),
            rec.confirmation_state.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(rec.verified_on_mylistings)),
            rec.last_error.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    Ok(changed)
}

/// Atomically claims the `market_listings` row (updating an existing resumable row or inserting
/// a direct-listing row) and creates the `write_intents` row with exact
/// `(profile, "market_sell_item", asset_id, attempt_request_id)` alignment in ONE transaction.
pub fn begin_market_sell_attempt(
    path: &Path,
    req: &MarketSellAttemptRequest,
) -> Result<WriteIntentDecision> {
    let op = "market_sell_item";
    validate_write_intent_ids(&req.profile, op, &req.asset_id, &req.attempt_request_id)?;
    if req.listing_request_id.trim().is_empty() || req.payload_hash.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market sell attempt listing_request_id and payload_hash must be non-empty".into(),
        ));
    }
    if req.listing.request_id != req.listing_request_id || req.listing.profile != req.profile {
        return Err(LedgerError::InvalidInput(
            "market sell attempt listing identity mismatch".into(),
        ));
    }
    if req.listing.steam_item_id.as_deref() != Some(req.asset_id.as_str()) {
        return Err(LedgerError::InvalidInput(
            "market sell attempt listing steam_item_id must match asset_id".into(),
        ));
    }
    if req.listing.listing_status != "sellitem_dispatched" {
        return Err(LedgerError::InvalidInput(
            "market sell attempt listing_status must be sellitem_dispatched".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    // Account-wide fail-closed guard: block any fresh market sell while ANY unresolved market
    // intent (canonical, legacy swapped-arg, or ambiguous) exists in this account's ledger DB.
    if let Some(existing) = query_unresolved_market_intents_in_tx(
        &tx,
        &req.profile,
        Some(&req.attempt_request_id),
    )?
    .into_iter()
    .next()
    {
        tx.commit()?;
        return Ok(WriteIntentDecision::InFlightUnknown(existing));
    }
    let resolved_app_id: u32 = req
        .listing
        .asset_kind
        .trim()
        .strip_prefix("app:")
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|&id| id > 0)
        .unwrap_or(5_045_040u32);
    let checkpoint = serde_json::json!({
        "listingRequestId": req.listing_request_id,
        "appId": resolved_app_id,
        "contextId": "2",
        "assetId": req.asset_id,
        "marketHashName": req.listing.market_hash_name,
        "amount": 1i64,
        "currency": req.listing.currency,
        "buyerFen": req.listing.buyer_fen,
        "sellerFen": req.listing.seller_fen,
        "feeFen": req.listing.fee_fen,
        "dispatchedAtMs": req.now_ms,
    });
    let decision = begin_write_intent_in_tx(
        &tx,
        &req.profile,
        op,
        &req.asset_id,
        &req.attempt_request_id,
        &req.payload_hash,
        Some(&checkpoint),
        req.now_ms,
    )?;
    if decision != WriteIntentDecision::New {
        tx.commit()?;
        return Ok(decision);
    }

    let existing_row = tx
        .prepare("SELECT profile, listing_status, verified_on_mylistings FROM market_listings WHERE request_id = ?1")?
        .query_one_opt(&[SqlValue::Text(&req.listing_request_id)], |r| {
            Ok((r.get_string(0)?, r.get_string(1)?, r.get_i64(2)? != 0))
        })?;
    if let Some((existing_profile, existing_status, verified)) = existing_row {
        if existing_profile != req.profile {
            return Err(LedgerError::InvalidInput(format!(
                "market listing {} belongs to different profile",
                req.listing_request_id
            )));
        }
        if verified {
            return Err(LedgerError::InvalidInput(format!(
                "market listing {} is already verified_on_mylistings",
                req.listing_request_id
            )));
        }
        let changed = tx.execute(
            "UPDATE market_listings
             SET export_status = ?3,
                 grant_id = COALESCE(?4, grant_id),
                 steam_item_id = ?5,
                 market_hash_name = COALESCE(?6, market_hash_name),
                 available_at_ms = COALESCE(?7, available_at_ms),
                 steam_listing_id = NULL,
                 currency = ?8,
                 buyer_fen = ?9,
                 seller_fen = ?10,
                 fee_fen = ?11,
                 listing_status = 'sellitem_dispatched',
                 confirmation_state = NULL,
                 verified_on_mylistings = 0,
                 last_error = NULL,
                 updated_at_ms = ?12
             WHERE request_id = ?1
               AND profile = ?2
               AND verified_on_mylistings = 0
               AND listing_status IN (
                   'export_pending', 'awaiting_hold_release', 'inventory_ready',
                   'exported_ready', 'sellitem_rejected', 'sellitem_aborted'
               )",
            &[
                SqlValue::Text(&req.listing_request_id),
                SqlValue::Text(&req.profile),
                SqlValue::Text(&req.listing.export_status),
                req.listing.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
                SqlValue::Text(&req.asset_id),
                req.listing.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
                req.listing.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                SqlValue::Int(req.now_ms),
            ],
        )?;
        if changed != 1 {
            return Err(LedgerError::InvalidInput(format!(
                "market listing {} cannot be claimed from status {}",
                req.listing_request_id, existing_status
            )));
        }
    } else {
        let inserted = tx.execute(
            "INSERT INTO market_listings (
                request_id, profile, asset_kind, instance_id, export_status,
                grant_id, steam_item_id, market_hash_name, available_at_ms,
                steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
                listing_status, confirmation_state, verified_on_mylistings,
                last_error, created_at_ms, updated_at_ms
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                ?6, ?7, ?8, ?9,
                NULL, ?10, ?11, ?12, ?13,
                'sellitem_dispatched', NULL, 0,
                NULL, ?14, ?15
             )",
            &[
                SqlValue::Text(&req.listing.request_id),
                SqlValue::Text(&req.listing.profile),
                SqlValue::Text(&req.listing.asset_kind),
                SqlValue::Text(&req.listing.instance_id),
                SqlValue::Text(&req.listing.export_status),
                req.listing.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
                SqlValue::Text(&req.asset_id),
                req.listing.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
                req.listing.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                req.listing.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                SqlValue::Int(req.listing.created_at_ms),
                SqlValue::Int(req.now_ms),
            ],
        )?;
        if inserted != 1 {
            return Err(LedgerError::InvalidInput(format!(
                "failed to insert market listing row for {}",
                req.listing_request_id
            )));
        }
    }
    tx.commit()?;
    Ok(WriteIntentDecision::New)
}

/// Atomically commits an in-flight `market_sell_item` attempt AND updates its `market_listings`
/// row (and optionally persists a verified `market_sales` row) in ONE SQLite transaction,
/// strictly enforcing CAS `rows_affected == 1` on both intent and listing updates.
pub fn commit_market_sell_attempt_with_sale(
    path: &Path,
    profile: &str,
    attempt_request_id: &str,
    listing: &MarketListingLedgerRecord,
    sale: Option<&MarketSaleLedgerRecord>,
    http_status: u16,
    receipt: &Value,
    now_ms: i64,
) -> Result<()> {
    if profile.trim().is_empty()
        || attempt_request_id.trim().is_empty()
        || listing.request_id.trim().is_empty()
        || listing.profile != profile
    {
        return Err(LedgerError::InvalidInput(
            "invalid profile or request_id for commit_market_sell_attempt".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    if let Some(sale_rec) = sale {
        upsert_market_sale_in_tx(&tx, sale_rec)?;
    }
    let intent = query_intent_by_request_id(&tx, attempt_request_id)?
        .filter(|r| {
            r.profile == profile
                && r.op_kind == "market_sell_item"
                && r.status == "in_flight"
                && r.receipt
                    .as_ref()
                    .and_then(|v| v.get("listingRequestId").and_then(Value::as_str))
                    .is_none_or(|rid| rid == listing.request_id)
        })
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!(
                "commit_market_sell_attempt: no matching in_flight market_sell_item intent for {attempt_request_id}"
            ))
        })?;
    let merged = merge_json_object(
        intent.receipt,
        receipt,
        &["listingRequestId", "assetId", "dispatchedAtMs"],
    );
    let receipt_json = serde_json::to_string(&merged)?;
    let intent_changed = tx.execute(
        "UPDATE write_intents
         SET status = 'committed', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND profile = ?5 AND op_kind = 'market_sell_item' AND status = 'in_flight'",
        &[
            SqlValue::Text(attempt_request_id),
            SqlValue::Int(i64::from(http_status)),
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
            SqlValue::Text(profile),
        ],
    )?;
    if intent_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "commit_market_sell_attempt CAS matched {intent_changed} write_intents rows (expected 1)"
        )));
    }
    let current_status = tx
        .prepare("SELECT listing_status FROM market_listings WHERE request_id = ?1 AND profile = ?2")?
        .query_one_opt(
            &[SqlValue::Text(&listing.request_id), SqlValue::Text(profile)],
            |r| r.get_string(0),
        )?
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!(
                "commit_market_sell_attempt: missing market_listings row {}",
                listing.request_id
            ))
        })?;
    let keep_existing_stronger = current_status == "verified_sold"
        && listing.listing_status != "verified_sold";
    if !keep_existing_stronger {
        let listing_changed = update_market_listing_exact_in_tx(&tx, listing)?;
        if listing_changed != 1 {
            return Err(LedgerError::InvalidInput(format!(
                "commit_market_sell_attempt CAS matched {listing_changed} market_listings rows (expected 1)"
            )));
        }
    }
    tx.commit()?;
    Ok(())
}

/// Atomically commits an in-flight `market_sell_item` attempt AND updates its `market_listings`
/// row, strictly enforcing CAS `rows_affected == 1` on both statements.
pub fn commit_market_sell_attempt(
    path: &Path,
    profile: &str,
    attempt_request_id: &str,
    listing: &MarketListingLedgerRecord,
    http_status: u16,
    receipt: &Value,
    now_ms: i64,
) -> Result<()> {
    commit_market_sell_attempt_with_sale(
        path,
        profile,
        attempt_request_id,
        listing,
        None,
        http_status,
        receipt,
        now_ms,
    )
}

/// Atomically aborts an in-flight `market_sell_item` attempt AND updates its `market_listings`
/// row (e.g., pre-dispatch error or definitive Steam 400 rejection), enforcing CAS
/// `rows_affected == 1` on both statements.
pub fn abort_market_sell_attempt(
    path: &Path,
    profile: &str,
    attempt_request_id: &str,
    listing: &MarketListingLedgerRecord,
    http_status: Option<u16>,
    reason: &Value,
    now_ms: i64,
) -> Result<()> {
    if profile.trim().is_empty()
        || attempt_request_id.trim().is_empty()
        || listing.request_id.trim().is_empty()
        || listing.profile != profile
    {
        return Err(LedgerError::InvalidInput(
            "invalid profile or request_id for abort_market_sell_attempt".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let intent = query_intent_by_request_id(&tx, attempt_request_id)?
        .filter(|r| {
            r.profile == profile
                && r.op_kind == "market_sell_item"
                && r.status == "in_flight"
                && r.receipt
                    .as_ref()
                    .and_then(|v| v.get("listingRequestId").and_then(Value::as_str))
                    .is_none_or(|rid| rid == listing.request_id)
        })
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!(
                "abort_market_sell_attempt: no matching in_flight market_sell_item intent for {attempt_request_id}"
            ))
        })?;
    let merged = merge_json_object(intent.receipt, reason, &["listingRequestId", "assetId"]);
    let reason_json = serde_json::to_string(&merged)?;
    let status_val = http_status
        .map(|s| SqlValue::Int(i64::from(s)))
        .unwrap_or(SqlValue::Null);
    let intent_changed = tx.execute(
        "UPDATE write_intents
         SET status = 'aborted', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND profile = ?5 AND op_kind = 'market_sell_item' AND status = 'in_flight'",
        &[
            SqlValue::Text(attempt_request_id),
            status_val,
            SqlValue::Text(&reason_json),
            SqlValue::Int(now_ms),
            SqlValue::Text(profile),
        ],
    )?;
    if intent_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "abort_market_sell_attempt CAS matched {intent_changed} write_intents rows (expected 1)"
        )));
    }
    let listing_changed = update_market_listing_exact_in_tx(&tx, listing)?;
    if listing_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "abort_market_sell_attempt CAS matched {listing_changed} market_listings rows (expected 1)"
        )));
    }
    tx.commit()?;
    Ok(())
}

/// Atomically reconciles an unknown/dispatched ordinary `market_listings` row AND settles its
/// matching in-flight `market_sell_item` write intent (canonical OR exact legacy swapped-argument
/// layout) and optional verified `market_sales` row in ONE SQLite transaction.
/// Strictly requires settling at least 1 exact matching intent (`settled >= 1`) and quarantines
/// any ambiguous row by returning `Err` and rolling back.
pub fn settle_market_sell_recovery_with_sale(
    path: &Path,
    profile: &str,
    listing: &MarketListingLedgerRecord,
    sale: Option<&MarketSaleLedgerRecord>,
    settle_intent_as_committed: bool,
    evidence: &Value,
    now_ms: i64,
) -> Result<usize> {
    if profile.trim().is_empty() || listing.request_id.trim().is_empty() || listing.profile != profile {
        return Err(LedgerError::InvalidInput(
            "invalid profile or listing for settle_market_sell_recovery".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let asset_id = listing.steam_item_id.as_deref().unwrap_or("");
    let all_in_flight = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE status = 'in_flight'
             ORDER BY created_at_ms ASC",
        )?
        .query_map(&[], decode_intent_row)?;
    let intent = classify_in_flight_market_sell_intents(
        all_in_flight,
        profile,
        &listing.request_id,
        asset_id,
    )?
    .ok_or_else(|| {
        LedgerError::InvalidInput(format!(
            "settle_market_sell_recovery settled 0 intents (expected >= 1) for profile={profile} listing={} asset={asset_id}",
            listing.request_id
        ))
    })?;
    if let Some(sale_rec) = sale {
        upsert_market_sale_in_tx(&tx, sale_rec)?;
    }
    let listing_changed = update_market_listing_exact_in_tx(&tx, listing)?;
    if listing_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "settle_market_sell_recovery CAS matched {listing_changed} market_listings rows (expected 1)"
        )));
    }
    let target_status = if settle_intent_as_committed {
        "committed"
    } else {
        "aborted"
    };
    let merged = merge_json_object(
        intent.receipt,
        evidence,
        &["listingRequestId", "assetId", "dispatchedAtMs"],
    );
    let receipt_json = serde_json::to_string(&merged)?;
    let http_val = if settle_intent_as_committed {
        SqlValue::Int(200)
    } else {
        SqlValue::Null
    };
    let changed = tx.execute(
        "UPDATE write_intents
         SET status = ?2, http_status = ?3, receipt_json = ?4, updated_at_ms = ?5
         WHERE request_id = ?1 AND profile = ?6 AND op_kind = ?7 AND subject_id = ?8 AND status = 'in_flight'",
        &[
            SqlValue::Text(&intent.request_id),
            SqlValue::Text(target_status),
            http_val,
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
            SqlValue::Text(&intent.profile),
            SqlValue::Text(&intent.op_kind),
            SqlValue::Text(&intent.subject_id),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "settle_market_sell_recovery CAS matched {changed} write_intents rows (expected 1)"
        )));
    }
    tx.commit()?;
    Ok(changed)
}

/// Atomically reconciles an unknown/dispatched ordinary `market_listings` row AND settles its
/// matching in-flight `market_sell_item` write intent in ONE SQLite transaction (`settled >= 1`).
pub fn settle_market_sell_recovery(
    path: &Path,
    profile: &str,
    listing: &MarketListingLedgerRecord,
    settle_intent_as_committed: bool,
    evidence: &Value,
    now_ms: i64,
) -> Result<usize> {
    settle_market_sell_recovery_with_sale(
        path,
        profile,
        listing,
        None,
        settle_intent_as_committed,
        evidence,
        now_ms,
    )
}

/// Durably records a 2FA mobile confirmation approval attempt before dispatching the POST to Steam.
/// One-shot keyed by `(profile, steam_listing_id)`: returns `InFlightUnknown` if an attempt is
/// already in-flight and `AlreadyCommitted` if already committed so callers strictly perform
/// read-only verification instead of re-entering Steam 2FA approval.
pub fn begin_market_confirmation_attempt(
    path: &Path,
    profile: &str,
    listing_request_id: &str,
    steam_listing_id: &str,
    attempt_request_id: &str,
    payload_hash: &str,
    now_ms: i64,
) -> Result<WriteIntentDecision> {
    let op = "market_confirm_2fa";
    validate_write_intent_ids(profile, op, steam_listing_id, attempt_request_id)?;
    if listing_request_id.trim().is_empty() || payload_hash.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "confirmation attempt listing_request_id and payload_hash must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    // Account-wide fail-closed guard (legacy-aware): block authorizing a fresh 2FA approval while
    // ANY OTHER unresolved market write intent (sell, reprice, another confirmation, export,
    // legacy swapped-arg row, or ambiguous non-canonical row) exists on this account.
    // An existing in-flight `market_confirm_2fa` for THIS exact `(profile, steam_listing_id)` is
    // allowed through to `begin_write_intent_in_tx` so callers receive `InFlightUnknown` (read-only).
    let unresolved = query_unresolved_market_intents_in_tx(&tx, profile, Some(attempt_request_id))?;
    if let Some(other) = unresolved.iter().find(|r| {
        !(r.profile == profile && r.op_kind == op && r.subject_id == steam_listing_id)
    }) {
        return Err(LedgerError::InvalidInput(format!(
            "unresolved market write intent ({} on {}) blocks fresh 2FA confirmation for {}",
            other.op_kind, other.subject_id, steam_listing_id
        )));
    }
    let checkpoint = serde_json::json!({
        "listingRequestId": listing_request_id,
        "steamListingId": steam_listing_id,
    });
    let decision = begin_write_intent_in_tx(
        &tx,
        profile,
        op,
        steam_listing_id,
        attempt_request_id,
        payload_hash,
        Some(&checkpoint),
        now_ms,
    )?;
    if decision != WriteIntentDecision::New {
        tx.commit()?;
        return Ok(decision);
    }
    let changed = tx.execute(
        "UPDATE market_listings
         SET confirmation_state = 'attempting', updated_at_ms = ?3
         WHERE request_id = ?1 AND profile = ?2
           AND (confirmation_state IS NULL OR confirmation_state = 'pending')",
        &[
            SqlValue::Text(listing_request_id),
            SqlValue::Text(profile),
            SqlValue::Int(now_ms),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "begin_market_confirmation_attempt CAS matched {changed} market_listings rows (expected 1 pending/unset row)"
        )));
    }
    tx.commit()?;
    Ok(WriteIntentDecision::New)
}

/// Records the outcome of a 2FA mobile confirmation attempt atomically with the `market_listings` row.
/// On `Unknown`, intentionally keeps the `market_confirm_2fa` intent `in_flight` so subsequent
/// sweeps run read-only verification instead of re-approving.
pub fn finish_market_confirmation_attempt(
    path: &Path,
    profile: &str,
    attempt_request_id: &str,
    listing: &MarketListingLedgerRecord,
    outcome: MarketConfirmAttemptOutcome,
    detail: &Value,
    now_ms: i64,
) -> Result<()> {
    if profile.trim().is_empty()
        || attempt_request_id.trim().is_empty()
        || listing.request_id.trim().is_empty()
        || listing.profile != profile
    {
        return Err(LedgerError::InvalidInput(
            "invalid profile or listing for finish_market_confirmation_attempt".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let intent = query_intent_by_request_id(&tx, attempt_request_id)?
        .filter(|r| {
            r.profile == profile && r.op_kind == "market_confirm_2fa" && r.status == "in_flight"
        })
        .ok_or_else(|| {
            LedgerError::InvalidInput(format!(
                "finish_market_confirmation_attempt: no in_flight market_confirm_2fa intent {attempt_request_id}"
            ))
        })?;
    let merged = merge_json_object(intent.receipt, detail, &["listingRequestId", "steamListingId"]);
    let receipt_json = serde_json::to_string(&merged)?;
    let (next_status, http_val) = match outcome {
        MarketConfirmAttemptOutcome::Accepted => ("committed", SqlValue::Int(200)),
        MarketConfirmAttemptOutcome::Unknown => ("in_flight", SqlValue::Null),
        MarketConfirmAttemptOutcome::RejectedBeforeDispatch => ("aborted", SqlValue::Null),
    };
    let intent_changed = tx.execute(
        "UPDATE write_intents
         SET status = ?2, http_status = ?3, receipt_json = ?4, updated_at_ms = ?5
         WHERE request_id = ?1 AND profile = ?6 AND op_kind = 'market_confirm_2fa' AND status = 'in_flight'",
        &[
            SqlValue::Text(attempt_request_id),
            SqlValue::Text(next_status),
            http_val,
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
            SqlValue::Text(profile),
        ],
    )?;
    if intent_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "finish_market_confirmation_attempt CAS matched {intent_changed} write_intents rows (expected 1)"
        )));
    }
    let listing_changed = update_market_listing_exact_in_tx(&tx, listing)?;
    if listing_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "finish_market_confirmation_attempt CAS matched {listing_changed} market_listings rows (expected 1)"
        )));
    }
    tx.commit()?;
    Ok(())
}

/// Atomically settles a pending confirmation listing row via read-only Steam evidence and closes
/// any matching in-flight `market_confirm_2fa` intent for `steam_listing_id`.
pub fn settle_market_confirmation_readback(
    path: &Path,
    profile: &str,
    listing: &MarketListingLedgerRecord,
    steam_listing_id: &str,
    settled_as_confirmed: bool,
    evidence: &Value,
    now_ms: i64,
) -> Result<usize> {
    if profile.trim().is_empty()
        || listing.request_id.trim().is_empty()
        || listing.profile != profile
        || steam_listing_id.trim().is_empty()
    {
        return Err(LedgerError::InvalidInput(
            "invalid inputs for settle_market_confirmation_readback".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let listing_changed = update_market_listing_exact_in_tx(&tx, listing)?;
    if listing_changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "settle_market_confirmation_readback CAS matched {listing_changed} market_listings rows (expected 1)"
        )));
    }
    let intents = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND subject_id = ?2
               AND status = 'in_flight'",
        )?
        .query_map(
            &[SqlValue::Text(profile), SqlValue::Text(steam_listing_id)],
            decode_intent_row,
        )?;
    let target_status = if settled_as_confirmed {
        "committed"
    } else {
        "aborted"
    };
    let mut settled = 0usize;
    for intent in intents {
        let merged = merge_json_object(intent.receipt, evidence, &["listingRequestId", "steamListingId"]);
        let receipt_json = serde_json::to_string(&merged)?;
        let http_val = if settled_as_confirmed {
            SqlValue::Int(200)
        } else {
            SqlValue::Null
        };
        let changed = tx.execute(
            "UPDATE write_intents
             SET status = ?2, http_status = ?3, receipt_json = ?4, updated_at_ms = ?5
             WHERE request_id = ?1 AND profile = ?6 AND op_kind = 'market_confirm_2fa' AND status = 'in_flight'",
            &[
                SqlValue::Text(&intent.request_id),
                SqlValue::Text(target_status),
                http_val,
                SqlValue::Text(&receipt_json),
                SqlValue::Int(now_ms),
                SqlValue::Text(profile),
            ],
        )?;
        if changed != 1 {
            return Err(LedgerError::InvalidInput(format!(
                "settle_market_confirmation_readback CAS matched {changed} write_intents rows (expected 1)"
            )));
        }
        settled += 1;
    }
    tx.commit()?;
    Ok(settled)
}

/// Strictly read-only check for an in-flight `market_confirm_2fa` attempt matching either
/// `(profile, steam_listing_id)` or `receipt.listingRequestId == listing_request_id`.
pub fn has_in_flight_market_confirmation_for_listing_readonly(
    path: &Path,
    profile: &str,
    listing_request_id: &str,
    steam_listing_id: Option<&str>,
) -> Result<bool> {
    if !path.is_file() || profile.trim().is_empty() {
        return Ok(false);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(false);
    }
    let rows = db
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND status = 'in_flight'",
        )?
        .query_map(&[SqlValue::Text(profile)], decode_intent_row)?;
    let lid = steam_listing_id.map(str::trim).filter(|s| !s.is_empty());
    let req = listing_request_id.trim();
    Ok(rows.into_iter().any(|r| {
        lid.is_some_and(|id| r.subject_id == id)
            || (!req.is_empty()
                && r.receipt
                    .as_ref()
                    .and_then(|v| v.get("listingRequestId").and_then(Value::as_str))
                    == Some(req))
    }))
}

/// Strictly read-only check for an in-flight `market_confirm_2fa` attempt on `(profile, steam_listing_id)`.
pub fn has_in_flight_market_confirmation_readonly(
    path: &Path,
    profile: &str,
    steam_listing_id: &str,
) -> Result<bool> {
    if !path.is_file() || profile.trim().is_empty() || steam_listing_id.trim().is_empty() {
        return Ok(false);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(false);
    }
    let found = db
        .prepare(
            "SELECT 1 FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND subject_id = ?2
               AND status = 'in_flight'
             LIMIT 1",
        )?
        .query_one_opt(
            &[SqlValue::Text(profile), SqlValue::Text(steam_listing_id)],
            |r| r.get_i64(0),
        )?
        .is_some();
    Ok(found)
}

/// Strictly read-only check for ANY in-flight OR committed `market_confirm_2fa` attempt on
/// `(profile, steam_listing_id)`. Both states must route strictly to read-only verification.
pub fn has_attempted_or_committed_market_confirmation_readonly(
    path: &Path,
    profile: &str,
    steam_listing_id: &str,
) -> Result<bool> {
    if !path.is_file() || profile.trim().is_empty() || steam_listing_id.trim().is_empty() {
        return Ok(false);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(false);
    }
    let found = db
        .prepare(
            "SELECT 1 FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND subject_id = ?2
               AND status IN ('in_flight', 'committed')
             LIMIT 1",
        )?
        .query_one_opt(
            &[SqlValue::Text(profile), SqlValue::Text(steam_listing_id)],
            |r| r.get_i64(0),
        )?
        .is_some();
    Ok(found)
}

/// Atomically supersedes a stale `in_flight` `market_confirm_2fa` intent for `(profile, steam_listing_id)`
/// and resets `market_listings.confirmation_state` back to `'pending'` ONLY when:
/// 1. Caller has fresh read-only Steam `/market/mylistings/` evidence that `steam_listing_id` is STILL
///    sitting in `state == "confirmation"` (proving the prior 2FA `ajaxop` did not activate the listing);
/// 2. No OTHER unresolved market write intent exists on the account (fail-closed);
/// 3. No `market_confirm_2fa` intent for this `steam_listing_id` is already `committed`;
/// 4. Total prior dispatched 2FA attempts (`in_flight` + previously requeued) is strictly `< max_dispatched_attempts`;
/// 5. At least `min_age_ms` has elapsed since the latest dispatched attempt.
///
/// Returns `Ok(true)` if the listing was safely requeued for a bounded retry, `Ok(false)` otherwise.
pub fn requeue_stale_market_confirmation_for_retry(
    path: &Path,
    profile: &str,
    listing_request_id: &str,
    steam_listing_id: &str,
    min_age_ms: i64,
    max_dispatched_attempts: usize,
    now_ms: i64,
) -> Result<bool> {
    if profile.trim().is_empty()
        || listing_request_id.trim().is_empty()
        || steam_listing_id.trim().is_empty()
        || min_age_ms < 0
        || max_dispatched_attempts == 0
    {
        return Err(LedgerError::InvalidInput(
            "invalid inputs for requeue_stale_market_confirmation_for_retry".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;

    // Never touch 2FA state while ANY other unresolved market intent exists on this account.
    let unresolved = query_unresolved_market_intents_in_tx(&tx, profile, None)?;
    if unresolved.iter().any(|r| {
        !(r.profile == profile
            && r.op_kind == "market_confirm_2fa"
            && r.subject_id == steam_listing_id)
    }) {
        tx.commit()?;
        return Ok(false);
    }

    let intents = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND subject_id = ?2",
        )?
        .query_map(
            &[SqlValue::Text(profile), SqlValue::Text(steam_listing_id)],
            decode_intent_row,
        )?;

    let mut in_flight_rows = Vec::new();
    let mut dispatched_count = 0usize;
    let mut latest_attempt_ms = 0i64;
    for intent in intents {
        match intent.status.as_str() {
            "committed" => {
                tx.commit()?;
                return Ok(false);
            }
            "in_flight" => {
                dispatched_count += 1;
                latest_attempt_ms = latest_attempt_ms.max(intent.updated_at_ms);
                in_flight_rows.push(intent);
            }
            "aborted" => {
                if intent
                    .receipt
                    .as_ref()
                    .and_then(|v| v.get("requeuedAfterMylistingsConfirmation"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    dispatched_count += 1;
                    latest_attempt_ms = latest_attempt_ms.max(intent.updated_at_ms);
                }
            }
            _ => {}
        }
    }

    if in_flight_rows.is_empty()
        || dispatched_count >= max_dispatched_attempts
        || now_ms.saturating_sub(latest_attempt_ms) < min_age_ms
    {
        tx.commit()?;
        return Ok(false);
    }

    let evidence = serde_json::json!({
        "requeuedAfterMylistingsConfirmation": true,
        "requeuedAtMs": now_ms,
        "priorDispatchedAttempts": dispatched_count,
    });
    for intent in &in_flight_rows {
        let merged = merge_json_object(
            intent.receipt.clone(),
            &evidence,
            &["listingRequestId", "steamListingId"],
        );
        let receipt_json = serde_json::to_string(&merged)?;
        tx.execute(
            "UPDATE write_intents
             SET status = 'aborted', http_status = NULL, receipt_json = ?2, updated_at_ms = ?3
             WHERE request_id = ?1 AND profile = ?4 AND op_kind = 'market_confirm_2fa' AND status = 'in_flight'",
            &[
                SqlValue::Text(&intent.request_id),
                SqlValue::Text(&receipt_json),
                SqlValue::Int(now_ms),
                SqlValue::Text(profile),
            ],
        )?;
    }

    let changed = tx.execute(
        "UPDATE market_listings
         SET confirmation_state = 'pending', last_error = NULL, updated_at_ms = ?3
         WHERE request_id = ?1 AND profile = ?2
           AND verified_on_mylistings = 0
           AND (confirmation_state IS NULL OR confirmation_state IN ('unknown', 'attempting', 'pending'))",
        &[
            SqlValue::Text(listing_request_id),
            SqlValue::Text(profile),
            SqlValue::Int(now_ms),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "requeue_stale_market_confirmation_for_retry CAS matched {changed} market_listings rows (expected 1)"
        )));
    }
    tx.commit()?;
    Ok(true)
}

/// Persists the pre-cancel inventory checkpoint before dispatching the Steam cancellation.
pub fn begin_market_reprice_cancel(
    path: &Path,
    profile: &str,
    old_listing_id: &str,
    cancel_request_id: &str,
    payload_hash: &str,
    checkpoint: &Value,
    now_ms: i64,
) -> Result<WriteIntentDecision> {
    let op = "market_reprice_cancel";
    validate_write_intent_ids(profile, op, old_listing_id, cancel_request_id)?;
    if !checkpoint.is_object() {
        return Err(LedgerError::InvalidInput("invalid reprice cancel checkpoint".into()));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    if let Some(existing) =
        query_unresolved_market_intents_in_tx(&tx, profile, Some(cancel_request_id))?
            .into_iter()
            .next()
    {
        tx.commit()?;
        return Ok(WriteIntentDecision::InFlightUnknown(existing));
    }
    let decision = begin_write_intent_in_tx(
        &tx, profile, op, old_listing_id, cancel_request_id, payload_hash, Some(checkpoint), now_ms,
    )?;
    tx.commit()?;
    Ok(decision)
}

/// Commits the confirmed cancellation and exposes its recovery row in the same transaction.
/// The original listing ID remains as the key for its cancellation evidence until new dispatch.
pub fn commit_market_reprice_cancel(
    path: &Path,
    cancel_request_id: &str,
    market_request_id: &str,
    now_ms: i64,
) -> Result<()> {
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let intent = query_intent_by_request_id(&tx, cancel_request_id)?
        .filter(|r| r.status == "in_flight" && r.op_kind == "market_reprice_cancel")
        .ok_or_else(|| LedgerError::InvalidInput("missing in-flight reprice cancellation".into()))?;
    let mut receipt = intent.receipt.filter(Value::is_object).ok_or_else(|| {
        LedgerError::InvalidInput("missing pre-cancel reprice checkpoint".into())
    })?;
    if receipt.get("repriceRequestId").and_then(Value::as_str).is_some_and(|id| id != market_request_id) {
        return Err(LedgerError::InvalidInput("reprice cancellation request mismatch".into()));
    }
    receipt["repriceRequestId"] = Value::String(market_request_id.to_owned());
    receipt["listingId"] = Value::String(intent.subject_id.clone());
    receipt["removed"] = Value::Bool(true);
    let receipt_json = serde_json::to_string(&receipt)?;
    let changed = tx.execute(
        "UPDATE market_listings
         SET listing_status = 'reprice_relisting', verified_on_mylistings = 0,
             confirmation_state = NULL, last_error = NULL, updated_at_ms = ?4
         WHERE request_id = ?1 AND profile = ?2 AND steam_listing_id = ?3
           AND listing_status = 'verified_active'",
        &[
            SqlValue::Text(market_request_id), SqlValue::Text(&intent.profile),
            SqlValue::Text(&intent.subject_id), SqlValue::Int(now_ms),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput("reprice cancellation listing changed".into()));
    }
    tx.execute(
        "UPDATE write_intents SET status = 'committed', http_status = 200,
             receipt_json = ?2, updated_at_ms = ?3 WHERE request_id = ?1 AND status = 'in_flight'",
        &[SqlValue::Text(cancel_request_id), SqlValue::Text(&receipt_json), SqlValue::Int(now_ms)],
    )?;
    tx.commit()?;
    Ok(())
}

/// Reads the latest committed cancellation for exactly this account and original listing ID.
pub fn read_market_reprice_cancel_readonly(
    path: &Path,
    profile: &str,
    old_listing_id: &str,
) -> Result<Option<WriteIntentRecord>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(None);
    }
    let intent = db.prepare(
        "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                receipt_json, created_at_ms, updated_at_ms
         FROM write_intents
         WHERE profile = ?1 AND subject_id = ?2 AND op_kind = 'market_reprice_cancel' AND status = 'committed'
         ORDER BY updated_at_ms DESC LIMIT 1",
    )?.query_one_opt(&[SqlValue::Text(profile), SqlValue::Text(old_listing_id)], decode_intent_row)?;
    Ok(intent)
}

/// Atomically claims the recovered inventory asset and its exact sell fingerprint for dispatch.
pub fn begin_market_reprice_sell(
    path: &Path,
    prior: &MarketListingLedgerRecord,
    new: &MarketListingLedgerRecord,
    sell_request_id: &str,
    payload_hash: &str,
) -> Result<()> {
    let Some(old_listing_id) = prior.steam_listing_id.as_deref() else {
        return Err(LedgerError::InvalidInput("reprice sell has no cancelled listing ID".into()));
    };
    let (Some(asset_id), Some(currency), Some(buyer_fen), Some(seller_fen), Some(fee_fen)) = (
        new.steam_item_id.as_deref(), new.currency, new.buyer_fen, new.seller_fen, new.fee_fen,
    ) else {
        return Err(LedgerError::InvalidInput("incomplete reprice sell fingerprint".into()));
    };
    if prior.request_id != new.request_id || prior.profile != new.profile {
        return Err(LedgerError::InvalidInput("reprice sell listing identity changed".into()));
    }
    let op = "market_reprice_sellitem";
    validate_write_intent_ids(&new.profile, op, asset_id, sell_request_id)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    if let Some(existing) =
        query_unresolved_market_intents_in_tx(&tx, &new.profile, Some(sell_request_id))?
            .into_iter()
            .next()
    {
        return Err(LedgerError::InvalidInput(format!(
            "unresolved market write intent ({} on {}) blocks reprice sell",
            existing.op_kind, existing.subject_id
        )));
    }
    let checkpoint = serde_json::json!({
        "repriceRequestId": prior.request_id,
        "oldListingId": old_listing_id,
    });
    let decision = begin_write_intent_in_tx(
        &tx, &new.profile, op, asset_id, sell_request_id, payload_hash, Some(&checkpoint), new.updated_at_ms,
    )?;
    if decision != WriteIntentDecision::New {
        return Err(LedgerError::InvalidInput("reprice sell intent already recorded".into()));
    }
    let changed = tx.execute(
        "UPDATE market_listings
         SET steam_item_id = ?5, steam_listing_id = NULL, confirmation_state = NULL,
             currency = ?6, buyer_fen = ?7, seller_fen = ?8, fee_fen = ?9,
             listing_status = 'sellitem_dispatched', verified_on_mylistings = 0,
             last_error = NULL, updated_at_ms = ?10
         WHERE request_id = ?1 AND profile = ?2 AND steam_listing_id = ?3
           AND updated_at_ms = ?4 AND listing_status = 'reprice_relisting'
           AND EXISTS(SELECT 1 FROM write_intents WHERE profile = ?2 AND subject_id = ?3
               AND op_kind = 'market_reprice_cancel' AND status = 'committed' AND http_status = 200)",
        &[
            SqlValue::Text(&prior.request_id), SqlValue::Text(&prior.profile), SqlValue::Text(old_listing_id),
            SqlValue::Int(prior.updated_at_ms), SqlValue::Text(asset_id), SqlValue::Int(currency),
            SqlValue::Int(buyer_fen), SqlValue::Int(seller_fen), SqlValue::Int(fee_fen),
            SqlValue::Int(new.updated_at_ms),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput("reprice sell listing changed before dispatch".into()));
    }
    tx.commit()?;
    Ok(())
}

/// Restores the pending reprice after the local request gate proves that no sell was sent.
pub fn abort_market_reprice_sell_before_dispatch(
    path: &Path,
    prior: &MarketListingLedgerRecord,
    sell_request_id: &str,
    reason: &Value,
    now_ms: i64,
) -> Result<()> {
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let intent = query_intent_by_request_id(&tx, sell_request_id)?
        .filter(|r| r.status == "in_flight" && r.op_kind == "market_reprice_sellitem"
            && r.profile == prior.profile
            && r.receipt.as_ref().and_then(|v| v["repriceRequestId"].as_str()) == Some(prior.request_id.as_str())
            && r.receipt.as_ref().and_then(|v| v["oldListingId"].as_str()) == prior.steam_listing_id.as_deref())
        .ok_or_else(|| LedgerError::InvalidInput("missing in-flight reprice sell intent".into()))?;
    let changed = tx.execute(
        "UPDATE market_listings
         SET steam_listing_id = ?6, steam_item_id = ?7, currency = ?8,
             buyer_fen = ?9, seller_fen = ?10, fee_fen = ?11,
             listing_status = 'reprice_relisting', last_error = ?12, updated_at_ms = ?5
         WHERE request_id = ?1 AND profile = ?2 AND steam_item_id = ?3 AND updated_at_ms = ?4
           AND steam_listing_id IS NULL AND listing_status = 'sellitem_dispatched'",
        &[
            SqlValue::Text(&prior.request_id), SqlValue::Text(&prior.profile), SqlValue::Text(&intent.subject_id),
            SqlValue::Int(intent.created_at_ms), SqlValue::Int(now_ms),
            prior.steam_listing_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            prior.steam_item_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            prior.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            prior.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            prior.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            prior.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            prior.last_error.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
        ],
    )?;
    if changed != 1 {
        return Err(LedgerError::InvalidInput("reprice sell listing changed before abort".into()));
    }
    let reason_json = serde_json::to_string(reason)?;
    tx.execute(
        "UPDATE write_intents SET status = 'aborted', receipt_json = ?2, updated_at_ms = ?3
         WHERE request_id = ?1 AND status = 'in_flight'",
        &[SqlValue::Text(sell_request_id), SqlValue::Text(&reason_json), SqlValue::Int(now_ms)],
    )?;
    tx.commit()?;
    Ok(())
}

/// Settles a reprice sell intent, its market listing row, and an optional verified `market_sales`
/// row together in ONE SQLite transaction from an ACK or exact readback.
pub fn commit_market_reprice_sell_with_sale(
    path: &Path,
    sell_request_id: &str,
    row: &MarketListingLedgerRecord,
    sale: Option<&MarketSaleLedgerRecord>,
    receipt: &Value,
    now_ms: i64,
) -> Result<()> {
    let Some(asset_id) = row.steam_item_id.as_deref() else {
        return Err(LedgerError::InvalidInput("reprice sell receipt has no asset ID".into()));
    };
    if !matches!(row.listing_status.as_str(), "awaiting_confirmation" | "submitted_no_conf"
        | "unverified_on_mylistings" | "verified_active" | "verified_sold")
    {
        return Err(LedgerError::InvalidInput("invalid settled reprice sell status".into()));
    }
    let updates = receipt.as_object().ok_or_else(|| {
        LedgerError::InvalidInput("invalid reprice sell receipt".into())
    })?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let intent = query_intent_by_request_id(&tx, sell_request_id)?
        .filter(|r| r.op_kind == "market_reprice_sellitem"
            && matches!(r.status.as_str(), "in_flight" | "committed")
            && r.profile == row.profile && r.subject_id == asset_id
            && r.receipt.as_ref().and_then(|v| v["repriceRequestId"].as_str()) == Some(row.request_id.as_str()))
        .ok_or_else(|| LedgerError::InvalidInput("reprice sell intent does not match receipt".into()))?;
    let (current_status, current_listing) = tx.prepare(
        "SELECT listing_status, steam_listing_id FROM market_listings
         WHERE request_id = ?1 AND profile = ?2 AND steam_item_id = ?3",
    )?.query_one_opt(
        &[SqlValue::Text(&row.request_id), SqlValue::Text(&row.profile), SqlValue::Text(asset_id)],
        |r| Ok((r.get_string(0)?, r.get_opt_string(1)?)),
    )?.ok_or_else(|| LedgerError::InvalidInput("reprice sell listing changed before commit".into()))?;
    if !matches!(current_status.as_str(), "sellitem_dispatched" | "sellitem_unknown"
        | "awaiting_confirmation" | "submitted_no_conf" | "unverified_on_mylistings"
        | "verified_active" | "verified_sold")
        || matches!((&current_listing, &row.steam_listing_id), (Some(current), Some(next)) if current != next)
    {
        return Err(LedgerError::InvalidInput("reprice sell listing conflicts with receipt".into()));
    }
    if let Some(sale_rec) = sale {
        upsert_market_sale_in_tx(&tx, sale_rec)?;
    }

    // A simultaneous authoritative sale refresh can settle the row before this transaction.
    // Keep its stronger state, while still settling the matching intent.
    let keep_existing_state = (current_status == "verified_sold" && row.listing_status != "verified_sold")
        || (current_status == "verified_active"
            && !matches!(row.listing_status.as_str(), "verified_active" | "verified_sold"));
    if keep_existing_state && intent.status == "committed" {
        clear_resolved_reprice_sell_block(&tx, &row.profile, sell_request_id, now_ms)?;
        tx.commit()?;
        return Ok(());
    }
    let mut merged = intent.receipt.expect("receipt required by intent validation");
    for (key, value) in updates {
        if !value.is_null() && !matches!(key.as_str(), "repriceRequestId" | "oldListingId") {
            merged[key] = value.clone();
        }
    }
    let receipt_json = serde_json::to_string(&merged)?;
    if !keep_existing_state {
        upsert_market_listing_in_tx(&tx, row)?;
    }
    tx.execute(
        "UPDATE write_intents SET status = 'committed', http_status = 200, receipt_json = ?2, updated_at_ms = ?3
         WHERE request_id = ?1",
        &[SqlValue::Text(sell_request_id), SqlValue::Text(&receipt_json), SqlValue::Int(now_ms)],
    )?;
    clear_resolved_reprice_sell_block(&tx, &row.profile, sell_request_id, now_ms)?;
    tx.commit()?;
    Ok(())
}

/// Settles a reprice sell intent and its market row together from an ACK or exact readback.
pub fn commit_market_reprice_sell(
    path: &Path,
    sell_request_id: &str,
    row: &MarketListingLedgerRecord,
    receipt: &Value,
    now_ms: i64,
) -> Result<()> {
    commit_market_reprice_sell_with_sale(path, sell_request_id, row, None, receipt, now_ms)
}

fn clear_resolved_reprice_sell_block(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    profile: &str,
    sell_request_id: &str,
    now_ms: i64,
) -> Result<()> {
    let diagnostic_json = tx.prepare(
        "SELECT diagnostic_json FROM account_blocks
         WHERE profile = ?1 AND reason_code = 'UNRESOLVED_WRITE_INTENT'
           AND NOT EXISTS (SELECT 1 FROM write_intents WHERE profile = ?1 AND status = 'in_flight')",
    )?.query_one_opt(&[SqlValue::Text(profile)], |row| row.get_string(0))?;
    let Some(diagnostic_json) = diagnostic_json else {
        return Ok(());
    };
    let Ok(diagnostic) = serde_json::from_str::<Value>(&diagnostic_json) else {
        return Ok(());
    };
    if !is_reprice_sell_block_diagnostic(&diagnostic, sell_request_id) {
        return Ok(());
    }
    let note = format!("Steam listing receipt verified reprice sell intent {sell_request_id}");
    tx.execute(
        "INSERT INTO operator_resolutions (profile, prior_reason_code, operator_note, prior_diagnostic_json, resolved_at_ms)
         VALUES (?1, 'UNRESOLVED_WRITE_INTENT', ?2, ?3, ?4)",
        &[SqlValue::Text(profile), SqlValue::Text(&note), SqlValue::Text(&diagnostic_json), SqlValue::Int(now_ms)],
    )?;
    tx.execute("DELETE FROM account_blocks WHERE profile = ?1", &[SqlValue::Text(profile)])?;
    Ok(())
}

fn is_reprice_sell_block_diagnostic(diagnostic: &Value, sell_request_id: &str) -> bool {
    diagnostic["unresolvedCount"].as_u64() == Some(1)
        && diagnostic["firstRequestId"].as_str() == Some(sell_request_id)
        && diagnostic["firstOpKind"].as_str() == Some("market_reprice_sellitem")
}

/// Reads the latest submitted reprice sell for this exact account and Steam asset.
pub fn read_market_reprice_sell_readonly(
    path: &Path,
    profile: &str,
    asset_id: &str,
) -> Result<Option<WriteIntentRecord>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(None);
    }
    let intent = db.prepare(
        "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                receipt_json, created_at_ms, updated_at_ms
         FROM write_intents WHERE profile = ?1 AND subject_id = ?2 AND op_kind = 'market_reprice_sellitem'
           AND status IN ('in_flight', 'committed')
         ORDER BY created_at_ms DESC, updated_at_ms DESC LIMIT 1",
    )?.query_one_opt(&[SqlValue::Text(profile), SqlValue::Text(asset_id)], decode_intent_row)?;
    Ok(intent)
}

pub fn list_in_flight_intents(path: &Path, profile: &str) -> Result<Vec<WriteIntentRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(Vec::new());
    }
    let rows = db
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status, receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND status = 'in_flight'
             ORDER BY created_at_ms ASC",
        )?
        .query_map(&[SqlValue::Text(profile)], decode_intent_row)?;
    Ok(rows)
}

/// Atomically commits a `run_reconcile` write intent and updates `run_checkpoints` in a single transaction.
pub fn commit_reconcile_intent_and_checkpoint(
    path: &Path,
    request_id: &str,
    http_status: u16,
    receipt: &Value,
    cp: &RunCheckpoint,
    now_ms: i64,
) -> Result<()> {
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let existing_status = db
        .prepare("SELECT status FROM write_intents WHERE request_id = ?1")?
        .query_one_opt(&[SqlValue::Text(request_id)], |r| r.get_string(0))?;
    if existing_status.as_deref() != Some("in_flight") {
        return Err(LedgerError::InvalidInput(format!(
            "cannot commit reconcile intent {request_id}: expected status 'in_flight', found {existing_status:?}"
        )));
    }
    let receipt_json = serde_json::to_string(receipt)?;
    db.execute(
        "UPDATE write_intents
         SET status = 'committed', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND status = 'in_flight'",
        &[
            SqlValue::Text(request_id),
            SqlValue::Int(i64::from(http_status)),
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
        ],
    )?;
    let changed = db
        .prepare("SELECT changes()")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .unwrap_or(0);
    if changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "commit_reconcile_intent_and_checkpoint expected 1 updated row for {request_id}, got {changed}"
        )));
    }
    db.execute(
        "INSERT INTO run_checkpoints (
            profile, run_id, stage, difficulty, total_kills, total_boss_kills,
            egg_total, box_total, kill_gold_earned_total, next_settle_after_ms,
            save_generation, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(profile) DO UPDATE SET
            run_id = excluded.run_id,
            stage = excluded.stage,
            difficulty = excluded.difficulty,
            total_kills = excluded.total_kills,
            total_boss_kills = excluded.total_boss_kills,
            egg_total = excluded.egg_total,
            box_total = excluded.box_total,
            kill_gold_earned_total = excluded.kill_gold_earned_total,
            next_settle_after_ms = excluded.next_settle_after_ms,
            save_generation = excluded.save_generation,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&cp.profile),
            SqlValue::Text(&cp.run_id),
            SqlValue::Int(i64::from(cp.stage)),
            SqlValue::Text(&cp.difficulty),
            SqlValue::Int(cp.total_kills as i64),
            SqlValue::Int(cp.total_boss_kills as i64),
            SqlValue::Int(cp.egg_total as i64),
            SqlValue::Int(cp.box_total as i64),
            SqlValue::Int(cp.kill_gold_earned_total as i64),
            SqlValue::Int(cp.next_settle_after_ms as i64),
            SqlValue::Int(cp.save_generation),
            SqlValue::Int(cp.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn save_run_checkpoint(path: &Path, cp: &RunCheckpoint) -> Result<()> {
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    db.execute(
        "INSERT INTO run_checkpoints (
            profile, run_id, stage, difficulty, total_kills, total_boss_kills,
            egg_total, box_total, kill_gold_earned_total, next_settle_after_ms,
            save_generation, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(profile) DO UPDATE SET
            run_id = excluded.run_id,
            stage = excluded.stage,
            difficulty = excluded.difficulty,
            total_kills = excluded.total_kills,
            total_boss_kills = excluded.total_boss_kills,
            egg_total = excluded.egg_total,
            box_total = excluded.box_total,
            kill_gold_earned_total = excluded.kill_gold_earned_total,
            next_settle_after_ms = excluded.next_settle_after_ms,
            save_generation = excluded.save_generation,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&cp.profile),
            SqlValue::Text(&cp.run_id),
            SqlValue::Int(i64::from(cp.stage)),
            SqlValue::Text(&cp.difficulty),
            SqlValue::Int(cp.total_kills as i64),
            SqlValue::Int(cp.total_boss_kills as i64),
            SqlValue::Int(cp.egg_total as i64),
            SqlValue::Int(cp.box_total as i64),
            SqlValue::Int(cp.kill_gold_earned_total as i64),
            SqlValue::Int(cp.next_settle_after_ms as i64),
            SqlValue::Int(cp.save_generation),
            SqlValue::Int(cp.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn load_run_checkpoint(path: &Path, profile: &str) -> Result<Option<RunCheckpoint>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "run_checkpoints")? {
        return Ok(None);
    }
    let row = db
        .prepare(
            "SELECT profile, run_id, stage, difficulty, total_kills, total_boss_kills,
                    egg_total, box_total, kill_gold_earned_total, next_settle_after_ms,
                    save_generation, updated_at_ms
             FROM run_checkpoints WHERE profile = ?1",
        )?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok(RunCheckpoint {
                profile: r.get_string(0)?,
                run_id: r.get_string(1)?,
                stage: r.get_i64(2)?.max(0) as u32,
                difficulty: r.get_string(3)?,
                total_kills: r.get_i64(4)?.max(0) as u64,
                total_boss_kills: r.get_i64(5)?.max(0) as u64,
                egg_total: r.get_i64(6)?.max(0) as u64,
                box_total: r.get_i64(7)?.max(0) as u64,
                kill_gold_earned_total: r.get_i64(8)?.max(0) as u64,
                next_settle_after_ms: r.get_i64(9)?.max(0) as u64,
                save_generation: r.get_i64(10)?,
                updated_at_ms: r.get_i64(11)?,
            })
        })?;
    Ok(row)
}

/// Returns the most recent server-confirmed `(totalKills, totalStageClears)` from a committed
/// `investigate_drops` receipt for `(profile, run_id)`. Used by `a3-automation` to anchor
/// `/v1/reconcile/progress` when `run_checkpoints.total_kills` drifted far ahead of the server's
/// drop-progress watermark during a prior drop-halt window.
///
/// Receipts without a usable `progress.totalKills` (e.g. server-`rejected` investigations, which
/// carry `"progress": null`) are skipped so one trailing rejection never hides an older valid
/// watermark; `None` therefore means the run has no server-confirmed watermark at all.
pub fn load_last_drop_progress_watermark(
    path: &Path,
    profile: &str,
    run_id: &str,
) -> Result<Option<(u64, u64)>> {
    const WATERMARK_RECEIPT_SCAN_LIMIT: usize = 20;
    if !path.is_file() || run_id.trim().is_empty() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "write_intents")? {
        return Ok(None);
    }
    let prefix = format!("{run_id}:%");
    let receipts = db
        .prepare(&format!(
            "SELECT receipt_json
             FROM write_intents
             WHERE profile = ?1
               AND op_kind = 'investigate_drops'
               AND status = 'committed'
               AND subject_id LIKE ?2
               AND receipt_json IS NOT NULL
             ORDER BY created_at_ms DESC
             LIMIT {WATERMARK_RECEIPT_SCAN_LIMIT}"
        ))?
        .query_map(&[SqlValue::Text(profile), SqlValue::Text(&prefix)], |r| {
            r.get_opt_string(0)
        })?;
    for raw in receipts.into_iter().flatten() {
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let Some(prog) = val.get("progress") else {
            continue;
        };
        if let Some(resp_run) = prog.get("runId").and_then(Value::as_str) {
            if !resp_run.is_empty() && resp_run != run_id {
                continue;
            }
        }
        let Some(kills) = prog.get("totalKills").and_then(Value::as_u64) else {
            continue;
        };
        let clears = prog
            .get("totalStageClears")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        return Ok(Some((kills, clears)));
    }
    Ok(None)
}

pub fn upsert_market_listing(path: &Path, rec: &MarketListingLedgerRecord) -> Result<()> {
    if rec.request_id.trim().is_empty() || rec.profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market listing request_id and profile must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    upsert_market_listing_in_tx(&tx, rec)?;
    tx.commit()?;
    Ok(())
}

fn upsert_market_listing_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    rec: &MarketListingLedgerRecord,
) -> Result<()> {
    tx.execute(
        "INSERT INTO market_listings (
            request_id, profile, asset_kind, instance_id, export_status,
            grant_id, steam_item_id, market_hash_name, available_at_ms,
            steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
            listing_status, confirmation_state, verified_on_mylistings,
            last_error, created_at_ms, updated_at_ms
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            ?6, ?7, ?8, ?9,
            ?10, ?11, ?12, ?13, ?14,
            ?15, ?16, ?17,
            ?18, ?19, ?20
         )
         ON CONFLICT(request_id) DO UPDATE SET
            export_status = excluded.export_status,
            grant_id = COALESCE(excluded.grant_id, market_listings.grant_id),
            steam_item_id = COALESCE(excluded.steam_item_id, market_listings.steam_item_id),
            market_hash_name = COALESCE(excluded.market_hash_name, market_listings.market_hash_name),
            available_at_ms = COALESCE(excluded.available_at_ms, market_listings.available_at_ms),
            steam_listing_id = COALESCE(excluded.steam_listing_id, market_listings.steam_listing_id),
            currency = COALESCE(excluded.currency, market_listings.currency),
            buyer_fen = COALESCE(excluded.buyer_fen, market_listings.buyer_fen),
            seller_fen = COALESCE(excluded.seller_fen, market_listings.seller_fen),
            fee_fen = COALESCE(excluded.fee_fen, market_listings.fee_fen),
            listing_status = excluded.listing_status,
            confirmation_state = COALESCE(excluded.confirmation_state, market_listings.confirmation_state),
            verified_on_mylistings = excluded.verified_on_mylistings,
            last_error = excluded.last_error,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&rec.request_id),
            SqlValue::Text(&rec.profile),
            SqlValue::Text(&rec.asset_kind),
            SqlValue::Text(&rec.instance_id),
            SqlValue::Text(&rec.export_status),
            rec.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.steam_item_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.steam_listing_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Text(&rec.listing_status),
            rec.confirmation_state.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(rec.verified_on_mylistings)),
            rec.last_error.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.created_at_ms),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    Ok(())
}

/// Inserts a `market_listings` row ONLY if `request_id` does not already exist (idempotent crash/replay backfill).
/// Returns `true` if a new row was inserted, `false` if a row for `request_id` already existed.
pub fn insert_market_listing_if_absent(path: &Path, rec: &MarketListingLedgerRecord) -> Result<bool> {
    if rec.request_id.trim().is_empty() || rec.profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market listing request_id and profile must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    db.execute(
        "INSERT OR IGNORE INTO market_listings (
            request_id, profile, asset_kind, instance_id, export_status,
            grant_id, steam_item_id, market_hash_name, available_at_ms,
            steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
            listing_status, confirmation_state, verified_on_mylistings,
            last_error, created_at_ms, updated_at_ms
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            ?6, ?7, ?8, ?9,
            ?10, ?11, ?12, ?13, ?14,
            ?15, ?16, ?17,
            ?18, ?19, ?20
         )",
        &[
            SqlValue::Text(&rec.request_id),
            SqlValue::Text(&rec.profile),
            SqlValue::Text(&rec.asset_kind),
            SqlValue::Text(&rec.instance_id),
            SqlValue::Text(&rec.export_status),
            rec.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.steam_item_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.steam_listing_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Text(&rec.listing_status),
            rec.confirmation_state.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(rec.verified_on_mylistings)),
            rec.last_error.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.created_at_ms),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    let changed = db
        .prepare("SELECT changes()")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .unwrap_or(0);
    tx.commit()?;
    Ok(changed > 0)
}

/// Atomically commits an `in_flight` `marketplace_export` write intent and inserts its initial
/// `market_listings` row (if absent) within a single SQLite `BEGIN IMMEDIATE` transaction so a crash
/// can never leave a committed export orphaned from the Stage 2 listing queue.
pub fn commit_export_intent_and_insert_listing(
    path: &Path,
    request_id: &str,
    http_status: u16,
    receipt: &Value,
    rec: &MarketListingLedgerRecord,
    now_ms: i64,
) -> Result<()> {
    if rec.request_id.trim().is_empty() || rec.profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market listing request_id and profile must be non-empty".into(),
        ));
    }
    if rec.request_id != request_id {
        return Err(LedgerError::InvalidInput(format!(
            "market listing request_id {} does not match write_intent request_id {request_id}",
            rec.request_id
        )));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let existing_status = db
        .prepare("SELECT status FROM write_intents WHERE request_id = ?1")?
        .query_one_opt(&[SqlValue::Text(request_id)], |r| r.get_string(0))?;
    if existing_status.as_deref() != Some("in_flight") {
        return Err(LedgerError::InvalidInput(format!(
            "cannot commit export intent {request_id}: expected status 'in_flight', found {existing_status:?}"
        )));
    }
    let receipt_json = serde_json::to_string(receipt)?;
    db.execute(
        "UPDATE write_intents
         SET status = 'committed', http_status = ?2, receipt_json = ?3, updated_at_ms = ?4
         WHERE request_id = ?1 AND status = 'in_flight'",
        &[
            SqlValue::Text(request_id),
            SqlValue::Int(i64::from(http_status)),
            SqlValue::Text(&receipt_json),
            SqlValue::Int(now_ms),
        ],
    )?;
    let changed = db
        .prepare("SELECT changes()")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .unwrap_or(0);
    if changed != 1 {
        return Err(LedgerError::InvalidInput(format!(
            "commit_export_intent_and_insert_listing expected 1 updated write_intent row for {request_id}, got {changed}"
        )));
    }
    db.execute(
        "INSERT INTO market_listings (
            request_id, profile, asset_kind, instance_id, export_status,
            grant_id, steam_item_id, market_hash_name, available_at_ms,
            steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
            listing_status, confirmation_state, verified_on_mylistings,
            last_error, created_at_ms, updated_at_ms
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            ?6, ?7, ?8, ?9,
            ?10, ?11, ?12, ?13, ?14,
            ?15, ?16, ?17,
            ?18, ?19, ?20
         )
         ON CONFLICT(request_id) DO UPDATE SET
            export_status = excluded.export_status,
            grant_id = COALESCE(excluded.grant_id, market_listings.grant_id),
            steam_item_id = COALESCE(excluded.steam_item_id, market_listings.steam_item_id),
            market_hash_name = COALESCE(excluded.market_hash_name, market_listings.market_hash_name),
            available_at_ms = COALESCE(excluded.available_at_ms, market_listings.available_at_ms),
            listing_status = excluded.listing_status,
            last_error = COALESCE(excluded.last_error, market_listings.last_error),
            updated_at_ms = excluded.updated_at_ms
         WHERE market_listings.verified_on_mylistings = 0
           AND market_listings.listing_status IN ('export_pending', 'awaiting_hold_release')",
        &[
            SqlValue::Text(&rec.request_id),
            SqlValue::Text(&rec.profile),
            SqlValue::Text(&rec.asset_kind),
            SqlValue::Text(&rec.instance_id),
            SqlValue::Text(&rec.export_status),
            rec.grant_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.steam_item_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.market_hash_name.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.available_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.steam_listing_id.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            rec.currency.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.seller_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Text(&rec.listing_status),
            rec.confirmation_state.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(rec.verified_on_mylistings)),
            rec.last_error.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.created_at_ms),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Atomically updates ONLY `last_error` and `updated_at_ms` on a `market_listings` row IFF it is
/// still unverified and in a resumable status (`export_pending`, `awaiting_hold_release`, or
/// `inventory_ready`). Never overwrites `sellitem_dispatched`, `sellitem_unknown`, or
/// `verified_active` written by a concurrent worker.
pub fn record_resumable_listing_error_if_still_resumable(
    path: &Path,
    profile: &str,
    request_id: &str,
    last_error: Option<&str>,
    updated_at_ms: i64,
) -> Result<bool> {
    if request_id.trim().is_empty() || profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market listing request_id and profile must be non-empty".into(),
        ));
    }
    if !path.is_file() {
        return Ok(false);
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    db.execute(
        "UPDATE market_listings
         SET last_error = ?3, updated_at_ms = ?4
         WHERE request_id = ?1
           AND profile = ?2
           AND verified_on_mylistings = 0
           AND listing_status IN ('export_pending', 'awaiting_hold_release', 'inventory_ready')",
        &[
            SqlValue::Text(request_id),
            SqlValue::Text(profile),
            last_error.map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(updated_at_ms),
        ],
    )?;
    let changed = db
        .prepare("SELECT changes()")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .unwrap_or(0);
    tx.commit()?;
    Ok(changed > 0)
}

/// Returns committed `marketplace_export` write intents for `profile` that have no corresponding
/// `market_listings` row yet (legacy/upgrade backfill without relying on item candidate re-selection).
pub fn list_committed_export_intents_missing_listing(
    path: &Path,
    profile: &str,
) -> Result<Vec<WriteIntentRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let mut stmt = db.prepare(
        "SELECT wi.request_id, wi.profile, wi.op_kind, wi.subject_id, wi.payload_hash,
                wi.status, wi.http_status, wi.receipt_json, wi.created_at_ms, wi.updated_at_ms
         FROM write_intents wi
         WHERE wi.profile = ?1
           AND wi.op_kind = 'marketplace_export'
           AND wi.status = 'committed'
           AND NOT EXISTS (
               SELECT 1 FROM market_listings ml WHERE ml.request_id = wi.request_id
           )
         ORDER BY wi.created_at_ms ASC",
    )?;
    let rows = stmt.query_map(&[SqlValue::Text(profile)], decode_intent_row)?;
    Ok(rows)
}

pub fn list_market_listings(path: &Path, profile: &str) -> Result<Vec<MarketListingLedgerRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let mut stmt = db.prepare(
        "SELECT request_id, profile, asset_kind, instance_id, export_status,
                grant_id, steam_item_id, market_hash_name, available_at_ms,
                steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
                listing_status, confirmation_state, verified_on_mylistings,
                last_error, created_at_ms, updated_at_ms
         FROM market_listings WHERE profile = ?1 ORDER BY updated_at_ms DESC",
    )?;
    let rows = stmt.query_map(&[SqlValue::Text(profile)], decode_market_listing_row)?;
    Ok(rows)
}

/// Strictly read-only query of `market_listings` (never creates/mutates the SQLite file).
/// Returns an empty list if the file or table does not yet exist.
pub fn list_market_listings_readonly(
    path: &Path,
    profile: Option<&str>,
) -> Result<Vec<MarketListingLedgerRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    let has_table = db
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'market_listings'")?
        .query_one_opt(&[], |r| r.get_i64(0))?
        .is_some();
    if !has_table {
        return Ok(Vec::new());
    }
    if let Some(p) = profile {
        let mut stmt = db.prepare(
            "SELECT request_id, profile, asset_kind, instance_id, export_status,
                    grant_id, steam_item_id, market_hash_name, available_at_ms,
                    steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
                    listing_status, confirmation_state, verified_on_mylistings,
                    last_error, created_at_ms, updated_at_ms
             FROM market_listings WHERE profile = ?1 ORDER BY updated_at_ms DESC",
        )?;
        Ok(stmt.query_map(&[SqlValue::Text(p)], decode_market_listing_row)?)
    } else {
        let mut stmt = db.prepare(
            "SELECT request_id, profile, asset_kind, instance_id, export_status,
                    grant_id, steam_item_id, market_hash_name, available_at_ms,
                    steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
                    listing_status, confirmation_state, verified_on_mylistings,
                    last_error, created_at_ms, updated_at_ms
             FROM market_listings ORDER BY updated_at_ms DESC",
        )?;
        Ok(stmt.query_map(&[], decode_market_listing_row)?)
    }
}

fn decode_market_listing_row(
    r: &a3_win::sqlite::SqliteRow<'_>,
) -> std::result::Result<MarketListingLedgerRecord, a3_win::WinError> {
    Ok(MarketListingLedgerRecord {
        request_id: r.get_string(0)?,
        profile: r.get_string(1)?,
        asset_kind: r.get_string(2)?,
        instance_id: r.get_string(3)?,
        export_status: r.get_string(4)?,
        grant_id: r.get_opt_string(5)?,
        steam_item_id: r.get_opt_string(6)?,
        market_hash_name: r.get_opt_string(7)?,
        available_at_ms: r.get_opt_i64(8)?,
        steam_listing_id: r.get_opt_string(9)?,
        currency: r.get_opt_i64(10)?,
        buyer_fen: r.get_opt_i64(11)?,
        seller_fen: r.get_opt_i64(12)?,
        fee_fen: r.get_opt_i64(13)?,
        listing_status: r.get_string(14)?,
        confirmation_state: r.get_opt_string(15)?,
        verified_on_mylistings: r.get_i64(16)? != 0,
        last_error: r.get_opt_string(17)?,
        created_at_ms: r.get_i64(18)?,
        updated_at_ms: r.get_i64(19)?,
    })
}

fn query_intent_by_request_id(
    db: &SqliteConnection,
    request_id: &str,
) -> std::result::Result<Option<WriteIntentRecord>, a3_win::WinError> {
    db.prepare(
        "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status, receipt_json, created_at_ms, updated_at_ms
         FROM write_intents WHERE request_id = ?1",
    )?
    .query_one_opt(&[SqlValue::Text(request_id)], decode_intent_row)
}

fn decode_intent_row(
    r: &a3_win::sqlite::SqliteRow<'_>,
) -> std::result::Result<WriteIntentRecord, a3_win::WinError> {
    let http_status = r.get_opt_i64(6)?.and_then(|v| u16::try_from(v).ok());
    let receipt = match r.get_opt_string(7)? {
        Some(raw) => serde_json::from_str::<Value>(&raw).ok(),
        None => None,
    };
    Ok(WriteIntentRecord {
        request_id: r.get_string(0)?,
        profile: r.get_string(1)?,
        op_kind: r.get_string(2)?,
        subject_id: r.get_string(3)?,
        payload_hash: r.get_string(4)?,
        status: r.get_string(5)?,
        http_status,
        receipt,
        created_at_ms: r.get_i64(8)?,
        updated_at_ms: r.get_i64(9)?,
    })
}

/// Idempotently upserts verified seller-side Steam Community Market sales into `market_sales`.
/// Preserves the original `first_seen_at_ms` while allowing state transitions (`sold_held -> sold`
/// or `sold -> reversed`) and fee backfills.
pub fn upsert_market_sales(path: &Path, sales: &[MarketSaleLedgerRecord]) -> Result<usize> {
    if sales.is_empty() {
        return Ok(0);
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let mut written = 0usize;
    {
        let mut find_existing_ssr = db.prepare(
            "SELECT trade_id FROM market_sales
             WHERE steam_id = ?1 AND listing_id = ?2 AND asset_id = ?3
             LIMIT 1",
        )?;
        let mut stmt = db.prepare(
            "INSERT INTO market_sales (
                trade_id, profile, steam_id, purchase_id, listing_id, asset_id,
                market_hash_name, item_name, amount, currency, seller_fen, fee_fen,
                buyer_fen, sold_at_ms, day, state, first_seen_at_ms, checked_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
             ON CONFLICT(trade_id) DO UPDATE SET
                market_hash_name = CASE WHEN length(excluded.market_hash_name) > 0 THEN excluded.market_hash_name ELSE market_sales.market_hash_name END,
                item_name = CASE WHEN length(excluded.item_name) > 0 THEN excluded.item_name ELSE market_sales.item_name END,
                amount = excluded.amount,
                seller_fen = excluded.seller_fen,
                fee_fen = COALESCE(excluded.fee_fen, market_sales.fee_fen),
                buyer_fen = COALESCE(excluded.buyer_fen, market_sales.buyer_fen),
                state = excluded.state,
                checked_at_ms = MAX(market_sales.checked_at_ms, excluded.checked_at_ms)",
        )?;
        for s in sales {
            if s.trade_id.trim().is_empty() || s.profile.trim().is_empty() {
                return Err(LedgerError::InvalidInput(
                    "market_sales trade_id and profile must be non-empty".into(),
                ));
            }
            // Prevent double-counting legacy myhistory rows when Steam SSR history omits `purchaseid`.
            let effective_trade_id = if s.purchase_id.starts_with("ssr:")
                && !s.listing_id.is_empty()
                && !s.asset_id.is_empty()
            {
                find_existing_ssr
                    .query_map(
                        &[
                            SqlValue::Text(&s.steam_id),
                            SqlValue::Text(&s.listing_id),
                            SqlValue::Text(&s.asset_id),
                        ],
                        |r| r.get_string(0),
                    )?
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| s.trade_id.clone())
            } else {
                s.trade_id.clone()
            };
            stmt.execute(&[
                SqlValue::Text(&effective_trade_id),
                SqlValue::Text(&s.profile),
                SqlValue::Text(&s.steam_id),
                SqlValue::Text(&s.purchase_id),
                SqlValue::Text(&s.listing_id),
                SqlValue::Text(&s.asset_id),
                SqlValue::Text(&s.market_hash_name),
                SqlValue::Text(&s.item_name),
                SqlValue::Int(s.amount),
                SqlValue::Int(s.currency),
                SqlValue::Int(s.seller_fen),
                s.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                s.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                SqlValue::Int(s.sold_at_ms),
                SqlValue::Text(&s.day),
                SqlValue::Text(&s.state),
                SqlValue::Int(s.first_seen_at_ms),
                SqlValue::Int(s.checked_at_ms),
            ])?;
            written += 1;
        }
    }
    tx.commit()?;
    Ok(written)
}

/// Persists per-account `/market/myhistory/` sync coverage metadata.
pub fn upsert_market_sales_sync(path: &Path, sync: &MarketSalesSyncRecord) -> Result<()> {
    if sync.profile.trim().is_empty() || sync.steam_id.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market_sales_sync profile and steam_id must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    db.execute(
        "INSERT INTO market_sales_sync (
            profile, steam_id, last_checked_at_ms, covered_from_ms, covered_through_ms,
            complete, message, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(profile) DO UPDATE SET
            steam_id = excluded.steam_id,
            last_checked_at_ms = COALESCE(excluded.last_checked_at_ms, market_sales_sync.last_checked_at_ms),
            covered_from_ms = CASE
                WHEN market_sales_sync.covered_from_ms IS NULL THEN excluded.covered_from_ms
                WHEN excluded.covered_from_ms IS NULL THEN market_sales_sync.covered_from_ms
                ELSE MIN(market_sales_sync.covered_from_ms, excluded.covered_from_ms)
            END,
            covered_through_ms = CASE
                WHEN market_sales_sync.covered_through_ms IS NULL THEN excluded.covered_through_ms
                WHEN excluded.covered_through_ms IS NULL THEN market_sales_sync.covered_through_ms
                ELSE MAX(market_sales_sync.covered_through_ms, excluded.covered_through_ms)
            END,
            complete = excluded.complete,
            message = excluded.message,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&sync.profile),
            SqlValue::Text(&sync.steam_id),
            sync.last_checked_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            sync.covered_from_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            sync.covered_through_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(sync.complete)),
            SqlValue::Text(&sync.message),
            SqlValue::Int(sync.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn upsert_market_sale_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    s: &MarketSaleLedgerRecord,
) -> Result<String> {
    if s.trade_id.trim().is_empty() || s.profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market_sales trade_id and profile must be non-empty".into(),
        ));
    }
    let effective_trade_id = if s.purchase_id.starts_with("ssr:")
        && !s.listing_id.is_empty()
        && !s.asset_id.is_empty()
    {
        tx.prepare(
            "SELECT trade_id FROM market_sales
             WHERE steam_id = ?1 AND listing_id = ?2 AND asset_id = ?3
             LIMIT 1",
        )?
        .query_map(
            &[
                SqlValue::Text(&s.steam_id),
                SqlValue::Text(&s.listing_id),
                SqlValue::Text(&s.asset_id),
            ],
            |r| r.get_string(0),
        )?
        .into_iter()
        .next()
        .unwrap_or_else(|| s.trade_id.clone())
    } else {
        s.trade_id.clone()
    };
    tx.execute(
        "INSERT INTO market_sales (
            trade_id, profile, steam_id, purchase_id, listing_id, asset_id,
            market_hash_name, item_name, amount, currency, seller_fen, fee_fen,
            buyer_fen, sold_at_ms, day, state, first_seen_at_ms, checked_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(trade_id) DO UPDATE SET
            market_hash_name = CASE WHEN length(excluded.market_hash_name) > 0 THEN excluded.market_hash_name ELSE market_sales.market_hash_name END,
            item_name = CASE WHEN length(excluded.item_name) > 0 THEN excluded.item_name ELSE market_sales.item_name END,
            amount = excluded.amount,
            seller_fen = excluded.seller_fen,
            fee_fen = COALESCE(excluded.fee_fen, market_sales.fee_fen),
            buyer_fen = COALESCE(excluded.buyer_fen, market_sales.buyer_fen),
            state = excluded.state,
            checked_at_ms = MAX(market_sales.checked_at_ms, excluded.checked_at_ms)",
        &[
            SqlValue::Text(&effective_trade_id),
            SqlValue::Text(&s.profile),
            SqlValue::Text(&s.steam_id),
            SqlValue::Text(&s.purchase_id),
            SqlValue::Text(&s.listing_id),
            SqlValue::Text(&s.asset_id),
            SqlValue::Text(&s.market_hash_name),
            SqlValue::Text(&s.item_name),
            SqlValue::Int(s.amount),
            SqlValue::Int(s.currency),
            SqlValue::Int(s.seller_fen),
            s.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            s.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Int(s.sold_at_ms),
            SqlValue::Text(&s.day),
            SqlValue::Text(&s.state),
            SqlValue::Int(s.first_seen_at_ms),
            SqlValue::Int(s.checked_at_ms),
        ],
    )?;
    Ok(effective_trade_id)
}

fn settle_in_flight_market_confirm_for_sale_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    profile: &str,
    steam_listing_id: &str,
    purchase_id: &str,
    trade_id: &str,
    now_ms: i64,
) -> Result<usize> {
    let intents = tx
        .prepare(
            "SELECT request_id, profile, op_kind, subject_id, payload_hash, status, http_status,
                    receipt_json, created_at_ms, updated_at_ms
             FROM write_intents
             WHERE profile = ?1 AND op_kind = 'market_confirm_2fa' AND subject_id = ?2
               AND status = 'in_flight'",
        )?
        .query_map(
            &[SqlValue::Text(profile), SqlValue::Text(steam_listing_id)],
            decode_intent_row,
        )?;
    let evidence = serde_json::json!({
        "reconciledVia": "sales_sync_sold",
        "purchaseId": purchase_id,
        "tradeId": trade_id,
    });
    let mut settled = 0usize;
    for intent in intents {
        let merged = merge_json_object(intent.receipt, &evidence, &["listingRequestId", "steamListingId"]);
        let receipt_json = serde_json::to_string(&merged)?;
        let changed = tx.execute(
            "UPDATE write_intents
             SET status = 'committed', http_status = 200, receipt_json = ?2, updated_at_ms = ?3
             WHERE request_id = ?1 AND profile = ?4 AND op_kind = 'market_confirm_2fa' AND status = 'in_flight'",
            &[
                SqlValue::Text(&intent.request_id),
                SqlValue::Text(&receipt_json),
                SqlValue::Int(now_ms),
                SqlValue::Text(profile),
            ],
        )?;
        if changed != 1 {
            return Err(LedgerError::InvalidInput(format!(
                "sales sync confirmation settlement CAS matched {changed} write_intents rows (expected 1)"
            )));
        }
        settled += 1;
    }
    Ok(settled)
}

fn apply_market_sales_and_reconcile_in_tx(
    tx: &a3_win::sqlite::SqliteTx<'_>,
    sales: &[MarketSaleLedgerRecord],
    updated_at_ms: i64,
) -> Result<(usize, usize)> {
    let mut written = 0usize;
    let mut listings_marked_sold = 0usize;
    let mut mark_listing_stmt = tx.prepare(
        "UPDATE market_listings
         SET listing_status = 'verified_sold',
             confirmation_state = CASE
                 WHEN confirmation_state IS NOT NULL THEN 'approved'
                 ELSE confirmation_state
             END,
             verified_on_mylistings = 0,
             seller_fen = ?3,
             fee_fen = COALESCE(?4, fee_fen),
             buyer_fen = COALESCE(?5, buyer_fen),
             last_error = NULL,
             updated_at_ms = ?6
         WHERE profile = ?1
           AND steam_listing_id = ?2
           AND listing_status IN (
               'verified_active', 'submitted_no_conf', 'awaiting_confirmation',
               'unverified_on_mylistings', 'listed_pending_verify'
           )",
    )?;
    for s in sales {
        let effective_trade_id = upsert_market_sale_in_tx(tx, s)?;
        written += 1;
        if !s.listing_id.trim().is_empty() {
            let updated = mark_listing_stmt.execute(&[
                SqlValue::Text(&s.profile),
                SqlValue::Text(&s.listing_id),
                SqlValue::Int(s.seller_fen),
                s.fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                s.buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
                SqlValue::Int(updated_at_ms),
            ])?;
            listings_marked_sold += updated;
            // Authoritative sale proof by exact `steam_listing_id` also settles any in-flight
            // `market_confirm_2fa` intent for that listing in the SAME transaction.
            let _ = settle_in_flight_market_confirm_for_sale_in_tx(
                tx,
                &s.profile,
                &s.listing_id,
                &s.purchase_id,
                &effective_trade_id,
                updated_at_ms,
            )?;
        }
    }
    Ok((written, listings_marked_sold))
}

/// Persists incidental seller-side sales observations (e.g. from reprice or batch readback),
/// reconciles matched `market_listings` rows to `verified_sold`, and settles any matching
/// in-flight `market_confirm_2fa` intents in ONE SQLite transaction WITHOUT modifying
/// `market_sales_sync.complete` or advancing `market_sales_sync.last_checked_at_ms`.
pub fn record_incidental_market_sales(
    path: &Path,
    sales: &[MarketSaleLedgerRecord],
    now_ms: i64,
) -> Result<(usize, usize)> {
    if sales.is_empty() {
        return Ok((0, 0));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let res = apply_market_sales_and_reconcile_in_tx(&tx, sales, now_ms)?;
    tx.commit()?;
    Ok(res)
}

/// Atomically upserts seller-side sales into `market_sales`, reconciles matched active/pending
/// `market_listings` rows to `verified_sold`, settles any matching in-flight `market_confirm_2fa`
/// intents, and persists the `market_sales_sync` cursor in ONE SQLite transaction. Any failure
/// rolls back the entire batch so the sync cursor never advances past a failed listing update.
pub fn commit_market_sales_sync_atomic(
    path: &Path,
    sales: &[MarketSaleLedgerRecord],
    sync: &MarketSalesSyncRecord,
) -> Result<(usize, usize)> {
    if sync.profile.trim().is_empty() || sync.steam_id.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "market_sales_sync profile and steam_id must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let (written, listings_marked_sold) =
        apply_market_sales_and_reconcile_in_tx(&tx, sales, sync.updated_at_ms)?;
    tx.execute(
        "INSERT INTO market_sales_sync (
            profile, steam_id, last_checked_at_ms, covered_from_ms, covered_through_ms,
            complete, message, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(profile) DO UPDATE SET
            steam_id = excluded.steam_id,
            last_checked_at_ms = COALESCE(excluded.last_checked_at_ms, market_sales_sync.last_checked_at_ms),
            covered_from_ms = CASE
                WHEN market_sales_sync.covered_from_ms IS NULL THEN excluded.covered_from_ms
                WHEN excluded.covered_from_ms IS NULL THEN market_sales_sync.covered_from_ms
                ELSE MIN(market_sales_sync.covered_from_ms, excluded.covered_from_ms)
            END,
            covered_through_ms = CASE
                WHEN market_sales_sync.covered_through_ms IS NULL THEN excluded.covered_through_ms
                WHEN excluded.covered_through_ms IS NULL THEN market_sales_sync.covered_through_ms
                ELSE MAX(market_sales_sync.covered_through_ms, excluded.covered_through_ms)
            END,
            complete = excluded.complete,
            message = excluded.message,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&sync.profile),
            SqlValue::Text(&sync.steam_id),
            sync.last_checked_at_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            sync.covered_from_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            sync.covered_through_ms.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Int(i64::from(sync.complete)),
            SqlValue::Text(&sync.message),
            SqlValue::Int(sync.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok((written, listings_marked_sold))
}

/// Strictly read-only query for verified `market_sales` rows (gracefully returns empty on older DBs).
pub fn list_market_sales_readonly(
    path: &Path,
    profile: Option<&str>,
) -> Result<Vec<MarketSaleLedgerRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "market_sales")? {
        return Ok(Vec::new());
    }
    let sql = if profile.is_some() {
        "SELECT trade_id, profile, steam_id, purchase_id, listing_id, asset_id,
                market_hash_name, item_name, amount, currency, seller_fen, fee_fen,
                buyer_fen, sold_at_ms, day, state, first_seen_at_ms, checked_at_ms
         FROM market_sales
         WHERE profile = ?1
         ORDER BY sold_at_ms DESC, trade_id ASC"
    } else {
        "SELECT trade_id, profile, steam_id, purchase_id, listing_id, asset_id,
                market_hash_name, item_name, amount, currency, seller_fen, fee_fen,
                buyer_fen, sold_at_ms, day, state, first_seen_at_ms, checked_at_ms
         FROM market_sales
         ORDER BY sold_at_ms DESC, trade_id ASC"
    };
    let mut stmt = db.prepare(sql)?;
    let map_row = |r: &a3_win::sqlite::SqliteRow<'_>| -> a3_win::Result<MarketSaleLedgerRecord> {
        Ok(MarketSaleLedgerRecord {
            trade_id: r.get_string(0)?,
            profile: r.get_string(1)?,
            steam_id: r.get_string(2)?,
            purchase_id: r.get_string(3)?,
            listing_id: r.get_string(4)?,
            asset_id: r.get_string(5)?,
            market_hash_name: r.get_string(6)?,
            item_name: r.get_string(7)?,
            amount: r.get_i64(8)?,
            currency: r.get_i64(9)?,
            seller_fen: r.get_i64(10)?,
            fee_fen: r.get_opt_i64(11)?,
            buyer_fen: r.get_opt_i64(12)?,
            sold_at_ms: r.get_i64(13)?,
            day: r.get_string(14)?,
            state: r.get_string(15)?,
            first_seen_at_ms: r.get_i64(16)?,
            checked_at_ms: r.get_i64(17)?,
        })
    };
    let rows = if let Some(p) = profile {
        stmt.query_map(&[SqlValue::Text(p)], map_row)?
    } else {
        stmt.query_map(&[], map_row)?
    };
    Ok(rows)
}

/// Strictly read-only query for `market_sales_sync` metadata (returns `None` on older DBs).
pub fn get_market_sales_sync_readonly(
    path: &Path,
    profile: &str,
) -> Result<Option<MarketSalesSyncRecord>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "market_sales_sync")? {
        return Ok(None);
    }
    let row = db
        .prepare(
            "SELECT profile, steam_id, last_checked_at_ms, covered_from_ms, covered_through_ms,
                    complete, message, updated_at_ms
             FROM market_sales_sync WHERE profile = ?1",
        )?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok(MarketSalesSyncRecord {
                profile: r.get_string(0)?,
                steam_id: r.get_string(1)?,
                last_checked_at_ms: r.get_opt_i64(2)?,
                covered_from_ms: r.get_opt_i64(3)?,
                covered_through_ms: r.get_opt_i64(4)?,
                complete: r.get_i64(5)? != 0,
                message: r.get_string(6)?,
                updated_at_ms: r.get_i64(7)?,
            })
        })?;
    Ok(row)
}

/// Reconciles an active `market_listings` row to `verified_sold` once an authoritative `/market/myhistory/`
/// sale record confirms that `steam_listing_id` was purchased.
pub fn mark_market_listing_verified_sold_by_listing_id(
    path: &Path,
    profile: &str,
    steam_listing_id: &str,
    seller_fen: i64,
    fee_fen: Option<i64>,
    buyer_fen: Option<i64>,
    updated_at_ms: i64,
) -> Result<usize> {
    if profile.trim().is_empty() || steam_listing_id.trim().is_empty() || !path.is_file() {
        return Ok(0);
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let changed = db.execute(
        "UPDATE market_listings
         SET listing_status = 'verified_sold',
             verified_on_mylistings = 0,
             seller_fen = ?3,
             fee_fen = COALESCE(?4, fee_fen),
             buyer_fen = COALESCE(?5, buyer_fen),
             last_error = NULL,
             updated_at_ms = ?6
         WHERE profile = ?1
           AND steam_listing_id = ?2
           AND listing_status IN ('verified_active', 'submitted_no_conf', 'awaiting_confirmation', 'unverified_on_mylistings')",
        &[
            SqlValue::Text(profile),
            SqlValue::Text(steam_listing_id),
            SqlValue::Int(seller_fen),
            fee_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            buyer_fen.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Int(updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(changed)
}

/// Persists the account's latest verified Steam wallet profile metadata (currency, minimum step,
/// balance) into `account_wallet_cache` for fast read-only UI projection and UYU/high-floor export gating.
pub fn upsert_account_wallet_cache(path: &Path, rec: &AccountWalletCacheRecord) -> Result<()> {
    if rec.profile.trim().is_empty() || rec.steam_id.trim().is_empty() || !(1..=47).contains(&rec.currency) {
        return Err(LedgerError::InvalidInput(
            "profile, steam_id, and valid currency (1..=47) are required".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let delayed_balance_minor = rec.delayed_balance_minor.filter(|&v| v >= 0);
    db.execute(
        "INSERT INTO account_wallet_cache (
            profile, steam_id, currency, market_minimum, currency_increment, balance_minor, delayed_balance_minor, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(profile) DO UPDATE SET
            steam_id = excluded.steam_id,
            currency = excluded.currency,
            market_minimum = COALESCE(excluded.market_minimum, account_wallet_cache.market_minimum),
            currency_increment = COALESCE(excluded.currency_increment, account_wallet_cache.currency_increment),
            balance_minor = COALESCE(excluded.balance_minor, account_wallet_cache.balance_minor),
            delayed_balance_minor = CASE
                WHEN excluded.currency = account_wallet_cache.currency
                THEN COALESCE(excluded.delayed_balance_minor, account_wallet_cache.delayed_balance_minor)
                ELSE excluded.delayed_balance_minor
            END,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&rec.profile),
            SqlValue::Text(&rec.steam_id),
            SqlValue::Int(rec.currency),
            rec.market_minimum.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.currency_increment.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            rec.balance_minor.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            delayed_balance_minor.map(SqlValue::Int).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Strictly read-only query for `account_wallet_cache` (returns `None` on older DBs; tolerates
/// pre-migration schemas that lack `delayed_balance_minor`).
pub fn get_account_wallet_cache_readonly(
    path: &Path,
    profile: &str,
) -> Result<Option<AccountWalletCacheRecord>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "account_wallet_cache")? {
        return Ok(None);
    }
    let has_delayed = has_column_readonly(&db, "account_wallet_cache", "delayed_balance_minor")?;
    let row = if has_delayed {
        db.prepare(
            "SELECT profile, steam_id, currency, market_minimum, currency_increment, balance_minor, delayed_balance_minor, updated_at_ms
             FROM account_wallet_cache WHERE profile = ?1",
        )?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok(AccountWalletCacheRecord {
                profile: r.get_string(0)?,
                steam_id: r.get_string(1)?,
                currency: r.get_i64(2)?,
                market_minimum: r.get_opt_i64(3)?,
                currency_increment: r.get_opt_i64(4)?,
                balance_minor: r.get_opt_i64(5)?,
                delayed_balance_minor: r.get_opt_i64(6)?,
                updated_at_ms: r.get_i64(7)?,
            })
        })?
    } else {
        db.prepare(
            "SELECT profile, steam_id, currency, market_minimum, currency_increment, balance_minor, updated_at_ms
             FROM account_wallet_cache WHERE profile = ?1",
        )?
        .query_one_opt(&[SqlValue::Text(profile)], |r| {
            Ok(AccountWalletCacheRecord {
                profile: r.get_string(0)?,
                steam_id: r.get_string(1)?,
                currency: r.get_i64(2)?,
                market_minimum: r.get_opt_i64(3)?,
                currency_increment: r.get_opt_i64(4)?,
                balance_minor: r.get_opt_i64(5)?,
                delayed_balance_minor: None,
                updated_at_ms: r.get_i64(6)?,
            })
        })?
    };
    Ok(row)
}

/// Persists per-listing auto-reprice counters and cooldown timestamps in `market_reprice_meta`.
pub fn upsert_market_reprice_meta(path: &Path, rec: &MarketRepriceMetaRecord) -> Result<()> {
    if rec.request_id.trim().is_empty() || rec.profile.trim().is_empty() {
        return Err(LedgerError::InvalidInput(
            "request_id and profile must be non-empty".into(),
        ));
    }
    initialize(path)?;
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    db.execute(
        "INSERT INTO market_reprice_meta (
            request_id, profile, reprice_count, last_repriced_at_ms, last_checked_at_ms, last_reason, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(request_id) DO UPDATE SET
            profile = excluded.profile,
            reprice_count = excluded.reprice_count,
            last_repriced_at_ms = excluded.last_repriced_at_ms,
            last_checked_at_ms = excluded.last_checked_at_ms,
            last_reason = excluded.last_reason,
            updated_at_ms = excluded.updated_at_ms",
        &[
            SqlValue::Text(&rec.request_id),
            SqlValue::Text(&rec.profile),
            SqlValue::Int(i64::from(rec.reprice_count)),
            SqlValue::Int(rec.last_repriced_at_ms),
            SqlValue::Int(rec.last_checked_at_ms),
            rec.last_reason.as_deref().map(SqlValue::Text).unwrap_or(SqlValue::Null),
            SqlValue::Int(rec.updated_at_ms),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Strictly read-only query for all `market_reprice_meta` entries for `profile`.
pub fn list_market_reprice_meta_readonly(
    path: &Path,
    profile: Option<&str>,
) -> Result<Vec<MarketRepriceMetaRecord>> {
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let db = SqliteConnection::open_readonly(path)?;
    if !has_table_readonly(&db, "market_reprice_meta")? {
        return Ok(Vec::new());
    }
    let sql = if profile.is_some() {
        "SELECT request_id, profile, reprice_count, last_repriced_at_ms, last_checked_at_ms, last_reason, updated_at_ms
         FROM market_reprice_meta WHERE profile = ?1 ORDER BY updated_at_ms DESC"
    } else {
        "SELECT request_id, profile, reprice_count, last_repriced_at_ms, last_checked_at_ms, last_reason, updated_at_ms
         FROM market_reprice_meta ORDER BY updated_at_ms DESC"
    };
    let mut stmt = db.prepare(sql)?;
    let map_row = |r: &a3_win::sqlite::SqliteRow<'_>| -> a3_win::Result<MarketRepriceMetaRecord> {
        Ok(MarketRepriceMetaRecord {
            request_id: r.get_string(0)?,
            profile: r.get_string(1)?,
            reprice_count: u32::try_from(r.get_i64(2)?.max(0)).unwrap_or(u32::MAX),
            last_repriced_at_ms: r.get_i64(3)?,
            last_checked_at_ms: r.get_i64(4)?,
            last_reason: r.get_opt_string(5)?,
            updated_at_ms: r.get_i64(6)?,
        })
    };
    let rows = if let Some(p) = profile {
        stmt.query_map(&[SqlValue::Text(p)], map_row)?
    } else {
        stmt.query_map(&[], map_row)?
    };
    Ok(rows)
}

/// Default retention window for committed `run_reconcile` heartbeat receipts (7 days).
pub const DEFAULT_RECONCILE_INTENT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Minimum number of latest committed `run_reconcile` receipts always retained per ledger.
pub const MIN_RETAINED_RECONCILE_INTENTS: usize = 100;

/// Prunes old committed `run_reconcile` heartbeat rows from `write_intents` to prevent unbounded
/// ledger bloat while strictly preserving:
/// - All non-`committed` rows (e.g. `in_flight` / `aborted`)
/// - All non-`run_reconcile` operations (market exports, reprices, investigations, hatches, etc.)
/// - At least `keep_min_rows.max(MIN_RETAINED_RECONCILE_INTENTS)` most recent `run_reconcile` rows
///   plus all rows with `updated_at_ms >= cutoff_ms`.
pub fn prune_committed_reconcile_intents(
    path: &Path,
    cutoff_ms: i64,
    keep_min_rows: usize,
) -> Result<usize> {
    if !path.is_file() || cutoff_ms <= 0 {
        return Ok(0);
    }
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let keep = keep_min_rows.max(MIN_RETAINED_RECONCILE_INTENTS) as i64;
    let tx = db.begin_immediate()?;
    let deleted = db.execute(
        "DELETE FROM write_intents
         WHERE op_kind = 'run_reconcile'
           AND status = 'committed'
           AND updated_at_ms < ?1
           AND rowid NOT IN (
               SELECT rowid FROM write_intents
               WHERE op_kind = 'run_reconcile' AND status = 'committed'
               ORDER BY updated_at_ms DESC, rowid DESC
               LIMIT ?2
           )",
        &[SqlValue::Int(cutoff_ms), SqlValue::Int(keep)],
    )?;
    tx.commit()?;
    if deleted >= 500 {
        let _ = db.exec_batch("PRAGMA wal_checkpoint(PASSIVE);");
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn account_block_persists_and_clears_with_audit_trail() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("session.sqlite");
        let _ = std::fs::remove_file(&db);

        let block = AccountBlock {
            profile: "m-76561190000001001".into(),
            reason_code: "SESSION_CHANGED".into(),
            message: "player session changed during request".into(),
            diagnostic: json!({"httpStatus": 401}),
            blocked_at_ms: 1_795_700_000_000,
        };
        set_account_block(&db, &block).unwrap();
        assert_eq!(
            get_account_block(&db, &block.profile).unwrap(),
            Some(block.clone())
        );

        assert!(matches!(
            clear_account_block_with_audit(&db, &block.profile, "   ", 1_795_700_001_000),
            Err(LedgerError::InvalidInput(_))
        ));
        assert!(get_account_block(&db, &block.profile).unwrap().is_some());

        let res = clear_account_block_with_audit(
            &db,
            &block.profile,
            "verified re-login after conflict",
            1_795_700_002_000,
        )
        .unwrap();
        assert_eq!(res.prior_reason_code, "SESSION_CHANGED");
        assert_eq!(get_account_block(&db, &block.profile).unwrap(), None);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn write_intents_enforce_two_phase_idempotency_and_checkpoints_roundtrip() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-intent-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("intents.sqlite");
        let _ = std::fs::remove_file(&db);

        let profile = "m-76561190000002002";
        // 1. Fresh write intent -> New
        let d1 = begin_write_intent(
            &db,
            profile,
            "start_incubation",
            "app-1",
            "req-1",
            "hash-a",
            1000,
        )
        .unwrap();
        assert_eq!(d1, WriteIntentDecision::New);

        // 2. Crash before commit -> duplicate request OR new request for same subject MUST yield InFlightUnknown (no blind replay)
        let d2 = begin_write_intent(
            &db,
            profile,
            "start_incubation",
            "app-1",
            "req-2",
            "hash-a",
            1050,
        )
        .unwrap();
        assert!(matches!(d2, WriteIntentDecision::InFlightUnknown(ref r) if r.request_id == "req-1"));
        assert_eq!(list_in_flight_intents(&db, profile).unwrap().len(), 1);

        // 3. Reconcile & commit -> AlreadyCommitted on repeat
        commit_write_intent(&db, "req-1", 200, &json!({"incubationId": "inc-1"}), 1100).unwrap();
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());
        let d3 = begin_write_intent(
            &db,
            profile,
            "start_incubation",
            "app-1",
            "req-1",
            "hash-a",
            1200,
        )
        .unwrap();
        assert!(matches!(d3, WriteIntentDecision::AlreadyCommitted(ref r) if r.http_status == Some(200)));

        // 4. Checkpoint roundtrip
        let cp = RunCheckpoint {
            profile: profile.into(),
            run_id: "run-99".into(),
            stage: 1,
            difficulty: "normal".into(),
            total_kills: 150,
            total_boss_kills: 2,
            egg_total: 1,
            box_total: 3,
            kill_gold_earned_total: 500,
            next_settle_after_ms: 30_000,
            save_generation: 4,
            updated_at_ms: 1300,
        };
        save_run_checkpoint(&db, &cp).unwrap();
        assert_eq!(load_run_checkpoint(&db, profile).unwrap(), Some(cp));

        // 5. Same request_id with mismatched payload_hash -> InvalidInput
        assert!(matches!(
            begin_write_intent(&db, profile, "start_incubation", "app-1", "req-1", "hash-DIFFERENT", 1350),
            Err(LedgerError::InvalidInput(_))
        ));

        // 6. One-shot subject op with NEW request_id after committed -> AlreadyCommitted
        let d4 = begin_write_intent(&db, profile, "start_incubation", "app-1", "req-new-after-commit", "hash-a", 1400).unwrap();
        assert!(matches!(d4, WriteIntentDecision::AlreadyCommitted(ref r) if r.request_id == "req-1"));

        // 7. abort_write_intent must NOT overwrite an already committed intent
        abort_write_intent(&db, "req-1", Some(400), &json!({"code": "LATE"}), 1450).unwrap();
        let d5 = begin_write_intent(&db, profile, "start_incubation", "app-1", "req-1", "hash-a", 1500).unwrap();
        assert!(matches!(d5, WriteIntentDecision::AlreadyCommitted(_)));

        // 8. Aborted intent distinguishes from in_flight and cannot be committed later
        assert_eq!(
            begin_write_intent(&db, profile, "release_monster", "mon-9", "req-abort", "hash-rel", 1600).unwrap(),
            WriteIntentDecision::New
        );
        abort_write_intent(&db, "req-abort", Some(404), &json!({"code": "NOT_FOUND"}), 1650).unwrap();
        assert!(matches!(
            begin_write_intent(&db, profile, "release_monster", "mon-9", "req-abort", "hash-rel", 1700),
            Err(LedgerError::InvalidInput(_))
        ));
        commit_write_intent(&db, "req-abort", 200, &json!({"late": true}), 1750).unwrap();
        // Still aborted, so a fresh request_id for mon-9 is allowed as New
        assert_eq!(
            begin_write_intent(&db, profile, "release_monster", "mon-9", "req-retry", "hash-rel", 1800).unwrap(),
            WriteIntentDecision::New
        );

        // 9. commit_reconcile_intent_and_checkpoint atomically commits both
        assert_eq!(
            begin_write_intent(&db, profile, "run_reconcile", "run-99:2", "req-rec-2", "hash-rec-2", 1850).unwrap(),
            WriteIntentDecision::New
        );
        let cp2 = RunCheckpoint {
            profile: profile.into(),
            run_id: "run-99".into(),
            stage: 1,
            difficulty: "normal".into(),
            total_kills: 210,
            total_boss_kills: 3,
            egg_total: 1,
            box_total: 3,
            kill_gold_earned_total: 620,
            next_settle_after_ms: 30_000,
            save_generation: 4,
            updated_at_ms: 1900,
        };
        commit_reconcile_intent_and_checkpoint(&db, "req-rec-2", 200, &json!({"ok": true}), &cp2, 1900).unwrap();
        assert_eq!(load_run_checkpoint(&db, profile).unwrap(), Some(cp2));
        assert!(matches!(
            begin_write_intent(&db, profile, "run_reconcile", "run-99:2", "req-rec-2", "hash-rec-2", 1910).unwrap(),
            WriteIntentDecision::AlreadyCommitted(_)
        ));

        // 10. clear_account_block_with_audit clears in_flight intents without touching committed rows
        set_account_block(
            &db,
            &AccountBlock {
                profile: profile.into(),
                reason_code: "UNRESOLVED_WRITE_INTENT".into(),
                message: "blocked for test".into(),
                diagnostic: json!({}),
                blocked_at_ms: 1950,
            },
        )
        .unwrap();
        assert_eq!(list_in_flight_intents(&db, profile).unwrap().len(), 1); // req-retry is in_flight
        clear_account_block_with_audit(&db, profile, "operator verified server state", 2000).unwrap();
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());
        // Committed row req-1 MUST remain committed
        assert!(matches!(
            begin_write_intent(&db, profile, "start_incubation", "app-1", "req-1", "hash-a", 2050).unwrap(),
            WriteIntentDecision::AlreadyCommitted(_)
        ));

        // 11. commit_reconcile_intent_and_checkpoint MUST reject aborted intent and keep checkpoint untouched
        assert_eq!(
            begin_write_intent(&db, profile, "run_reconcile", "run-99:3", "req-rec-aborted", "hash-rec-3", 2100).unwrap(),
            WriteIntentDecision::New
        );
        abort_write_intent(&db, "req-rec-aborted", Some(400), &json!({"code": "BAD"}), 2110).unwrap();
        let cp3 = RunCheckpoint {
            profile: profile.into(),
            run_id: "run-99".into(),
            stage: 1,
            difficulty: "normal".into(),
            total_kills: 999,
            total_boss_kills: 9,
            egg_total: 9,
            box_total: 9,
            kill_gold_earned_total: 9999,
            next_settle_after_ms: 30_000,
            save_generation: 4,
            updated_at_ms: 2120,
        };
        assert!(matches!(
            commit_reconcile_intent_and_checkpoint(&db, "req-rec-aborted", 200, &json!({"ok": true}), &cp3, 2120),
            Err(LedgerError::InvalidInput(_))
        ));
        assert_eq!(load_run_checkpoint(&db, profile).unwrap().unwrap().total_kills, 210);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn clear_account_block_succeeds_on_legacy_db_without_write_intents_table() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-legacy-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("legacy-session.sqlite");
        let _ = std::fs::remove_file(&db);

        // Simulate accdb9c schema with ONLY account_blocks and operator_resolutions (no write_intents table)
        {
            let conn = SqliteConnection::open_readwrite_create(&db).unwrap();
            conn.exec_batch(
                "CREATE TABLE account_blocks (
                    profile TEXT PRIMARY KEY,
                    reason_code TEXT NOT NULL,
                    message TEXT NOT NULL,
                    diagnostic_json TEXT NOT NULL,
                    blocked_at_ms INTEGER NOT NULL
                );
                CREATE TABLE operator_resolutions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    profile TEXT NOT NULL,
                    prior_reason_code TEXT NOT NULL,
                    operator_note TEXT NOT NULL,
                    prior_diagnostic_json TEXT NOT NULL,
                    resolved_at_ms INTEGER NOT NULL
                );
                INSERT INTO account_blocks (profile, reason_code, message, diagnostic_json, blocked_at_ms)
                VALUES ('m-76561190000009999', 'SESSION_CHANGED', 'legacy block', '{}', 1000);",
            )
            .unwrap();
        }

        let res = clear_account_block_with_audit(
            &db,
            "m-76561190000009999",
            "cleared legacy block",
            2000,
        )
        .unwrap();
        assert_eq!(res.prior_reason_code, "SESSION_CHANGED");
        assert_eq!(get_account_block(&db, "m-76561190000009999").unwrap(), None);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn reprice_transitions_preserve_cancel_checkpoint_and_never_claim_twice() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-reprice-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("ledger.sqlite");
        let _ = std::fs::remove_file(&db);
        let profile = "m-76561190000009999";
        let original = MarketListingLedgerRecord {
            request_id: "export-1".into(),
            profile: profile.into(),
            asset_kind: "equipment".into(),
            instance_id: "equip-1".into(),
            export_status: "granted".into(),
            grant_id: Some("grant-1".into()),
            steam_item_id: Some("10001".into()),
            market_hash_name: Some("Solaris".into()),
            available_at_ms: None,
            steam_listing_id: Some("55500111".into()),
            currency: Some(1),
            buyer_fen: Some(113),
            seller_fen: Some(100),
            fee_fen: Some(13),
            listing_status: "verified_active".into(),
            confirmation_state: Some("approved".into()),
            verified_on_mylistings: true,
            last_error: None,
            created_at_ms: 1000,
            updated_at_ms: 1000,
        };
        upsert_market_listing(&db, &original).unwrap();
        let checkpoint = json!({"repriceRequestId": "export-1", "preCancelAssetIds": ["10002"]});
        assert_eq!(begin_market_reprice_cancel(&db, profile, "55500111", "cancel-1", "cancel-hash", &checkpoint, 1100).unwrap(), WriteIntentDecision::New);
        assert_eq!(list_in_flight_intents(&db, profile).unwrap()[0].receipt, Some(checkpoint));
        assert!(commit_market_reprice_cancel(&db, "cancel-1", "wrong-export", 1150).is_err());
        assert_eq!(list_market_listings(&db, profile).unwrap(), [original]);
        commit_market_reprice_cancel(&db, "cancel-1", "export-1", 1200).unwrap();
        let cancel = read_market_reprice_cancel_readonly(&db, profile, "55500111").unwrap().unwrap();
        let receipt = cancel.receipt.unwrap();
        assert_eq!(receipt["preCancelAssetIds"], json!(["10002"]));
        assert_eq!(receipt["removed"], true);
        let prior = list_market_listings(&db, profile).unwrap().remove(0);
        assert_eq!(prior.listing_status, "reprice_relisting");
        assert_eq!(prior.steam_listing_id.as_deref(), Some("55500111"));
        assert_eq!(prior.confirmation_state, None);

        let new = MarketListingLedgerRecord {
            steam_item_id: Some("10009".into()), buyer_fen: Some(99), seller_fen: Some(88),
            fee_fen: Some(11), updated_at_ms: 1300, ..prior.clone()
        };
        begin_market_reprice_sell(&db, &prior, &new, "sell-1", "sell-hash").unwrap();
        let dispatched = list_market_listings(&db, profile).unwrap().remove(0);
        assert_eq!(dispatched.listing_status, "sellitem_dispatched");
        assert_eq!(dispatched.steam_listing_id, None);
        assert_eq!(dispatched.steam_item_id, new.steam_item_id);
        assert!(begin_market_reprice_sell(&db, &prior, &new, "sell-2", "sell-hash").is_err());
        assert_eq!(list_in_flight_intents(&db, profile).unwrap().len(), 1);
        abort_market_reprice_sell_before_dispatch(&db, &prior, "sell-1", &json!({"gateTimeout": true}), 1400).unwrap();
        let restored = MarketListingLedgerRecord { updated_at_ms: 1400, ..prior };
        assert_eq!(list_market_listings(&db, profile).unwrap(), [restored.clone()]);
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());
        assert!(read_market_reprice_sell_readonly(&db, profile, "10009").unwrap().is_none());

        let new = MarketListingLedgerRecord { updated_at_ms: 1500, ..new };
        begin_market_reprice_sell(&db, &restored, &new, "sell-3", "sell-hash").unwrap();
        let mut block = AccountBlock {
            profile: profile.into(), reason_code: "UNRESOLVED_WRITE_INTENT".into(),
            message: "unresolved reprice sell".into(),
            diagnostic: json!({"unresolvedCount":1,"firstRequestId":"sell-3","firstOpKind":"market_reprice_sellitem"}),
            blocked_at_ms: 1550,
        };
        assert!(set_reprice_sell_account_block_if_pending(&db, &block, "sell-3").unwrap());
        assert_eq!(begin_write_intent(&db, profile, "marketplace_export", "item-2", "export-2", "export-hash", 1560).unwrap(), WriteIntentDecision::New);
        let accepted = MarketListingLedgerRecord {
            steam_listing_id: Some("55500555".into()),
            listing_status: "awaiting_confirmation".into(),
            updated_at_ms: 1600,
            ..new
        };
        let ack = json!({"listingId":"55500555", "requiresConfirmation":true});
        commit_market_reprice_sell(&db, "sell-3", &accepted, &ack, 1600).unwrap();
        assert_eq!(list_market_listings(&db, profile).unwrap(), [accepted.clone()]);
        let sale_intent = read_market_reprice_sell_readonly(&db, profile, "10009").unwrap().unwrap();
        assert_eq!(sale_intent.status, "committed");
        assert_eq!(sale_intent.receipt.unwrap()["oldListingId"], "55500111");
        assert_eq!(get_account_block(&db, profile).unwrap(), Some(block.clone()));
        abort_write_intent(&db, "export-2", Some(400), &json!({"rejected":true}), 1650).unwrap();

        let verified = MarketListingLedgerRecord {
            listing_status: "verified_active".into(),
            confirmation_state: Some("approved".into()),
            verified_on_mylistings: true,
            updated_at_ms: 1700,
            ..accepted.clone()
        };
        commit_market_reprice_sell(&db, "sell-3", &verified, &json!({"verified":true}), 1700).unwrap();
        assert!(get_account_block(&db, profile).unwrap().is_none());
        assert!(!set_reprice_sell_account_block_if_pending(&db, &block, "sell-3").unwrap());
        assert!(get_account_block(&db, profile).unwrap().is_none());
        let audit = SqliteConnection::open_readonly(&db).unwrap()
            .prepare("SELECT prior_diagnostic_json FROM operator_resolutions WHERE profile = ?1")
            .unwrap().query_one_opt(&[SqlValue::Text(profile)], |r| r.get_string(0)).unwrap().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&audit).unwrap(), block.diagnostic);
        block.diagnostic["firstRequestId"] = json!("unrelated-intent");
        set_account_block(&db, &block).unwrap();
        commit_market_reprice_sell(&db, "sell-3", &accepted, &ack, 1800).unwrap();
        assert_eq!(get_account_block(&db, profile).unwrap(), Some(block));
        assert_eq!(list_market_listings(&db, profile).unwrap(), [verified]);
        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn market_listings_upsert_and_list_preserves_fields() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-mkt-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("mkt-ledger.sqlite");
        let _ = std::fs::remove_file(&db);

        let profile = "m-76561190000009999";
        let mut rec = MarketListingLedgerRecord {
            request_id: "req-mkt-1".into(),
            profile: profile.into(),
            asset_kind: "equipment".into(),
            instance_id: "eq-100".into(),
            export_status: "registered".into(),
            grant_id: Some("grant-1".into()),
            steam_item_id: None,
            market_hash_name: None,
            available_at_ms: None,
            steam_listing_id: None,
            currency: None,
            buyer_fen: None,
            seller_fen: None,
            fee_fen: None,
            listing_status: "export_pending".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: 1000,
            updated_at_ms: 1000,
        };
        upsert_market_listing(&db, &rec).unwrap();

        // Update with Steam listing verification; grant_id should survive even if None on partial update
        rec.export_status = "granted".into();
        rec.grant_id = None;
        rec.steam_item_id = Some("9988776655".into());
        rec.market_hash_name = Some("Fire Hood".into());
        rec.steam_listing_id = Some("777000111".into());
        rec.currency = Some(1);
        rec.buyer_fen = Some(99);
        rec.seller_fen = Some(87);
        rec.fee_fen = Some(12);
        rec.listing_status = "verified_active".into();
        rec.confirmation_state = Some("approved".into());
        rec.verified_on_mylistings = true;
        rec.updated_at_ms = 2000;
        upsert_market_listing(&db, &rec).unwrap();

        let rows = list_market_listings(&db, profile).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].grant_id.as_deref(), Some("grant-1"));
        assert_eq!(rows[0].steam_item_id.as_deref(), Some("9988776655"));
        assert_eq!(rows[0].steam_listing_id.as_deref(), Some("777000111"));
        assert!(rows[0].verified_on_mylistings);
        assert_eq!(rows[0].listing_status, "verified_active");

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn market_sales_and_sync_upsert_and_listing_reconcile() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-sales-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("sales-ledger.sqlite");
        let _ = std::fs::remove_file(&db);

        let profile = "m-76561190000009998";
        let steam_id = "76561190000009998";
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-s-1".into(),
                profile: profile.into(),
                asset_kind: "bread".into(),
                instance_id: "unit-1".into(),
                export_status: "granted".into(),
                grant_id: Some("grant-1".into()),
                steam_item_id: Some("55001".into()),
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: None,
                steam_listing_id: Some("777888999".into()),
                currency: Some(23),
                buyer_fen: Some(45),
                seller_fen: Some(39),
                fee_fen: Some(6),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: 1000,
                updated_at_ms: 1000,
            },
        )
        .unwrap();

        let sale_held = MarketSaleLedgerRecord {
            trade_id: format!("{steam_id}:990001"),
            profile: profile.into(),
            steam_id: steam_id.into(),
            purchase_id: "990001".into(),
            listing_id: "777888999".into(),
            asset_id: "55001".into(),
            market_hash_name: "Experience Bread (King)".into(),
            item_name: "Experience Bread (King)".into(),
            amount: 1,
            currency: 23,
            seller_fen: 39,
            fee_fen: Some(6),
            buyer_fen: Some(45),
            sold_at_ms: 1_795_890_000_000,
            day: "2026-11-29".into(),
            state: "sold_held".into(),
            first_seen_at_ms: 1_795_890_005_000,
            checked_at_ms: 1_795_890_005_000,
        };
        assert_eq!(upsert_market_sales(&db, &[sale_held.clone()]).unwrap(), 1);

        // Second upsert transitions sold_held -> sold while preserving first_seen_at_ms
        let mut sale_released = sale_held;
        sale_released.state = "sold".into();
        sale_released.first_seen_at_ms = 1_795_899_999_000;
        sale_released.checked_at_ms = 1_795_899_999_000;
        assert_eq!(upsert_market_sales(&db, &[sale_released]).unwrap(), 1);

        let rows = list_market_sales_readonly(&db, Some(profile)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, "sold");
        assert_eq!(rows[0].first_seen_at_ms, 1_795_890_005_000);
        assert_eq!(rows[0].checked_at_ms, 1_795_899_999_000);

        // Sync metadata roundtrip
        let sync = MarketSalesSyncRecord {
            profile: profile.into(),
            steam_id: steam_id.into(),
            last_checked_at_ms: Some(1_795_899_999_000),
            covered_from_ms: Some(1_795_800_000_000),
            covered_through_ms: Some(1_795_899_999_000),
            complete: true,
            message: "已同步最近 1 笔成交".into(),
            updated_at_ms: 1_795_899_999_000,
        };
        upsert_market_sales_sync(&db, &sync).unwrap();
        assert_eq!(
            get_market_sales_sync_readonly(&db, profile).unwrap(),
            Some(sync)
        );

        // Reconcile verified_active listing -> verified_sold by steam_listing_id
        let updated = mark_market_listing_verified_sold_by_listing_id(
            &db,
            profile,
            "777888999",
            39,
            Some(6),
            Some(45),
            1_795_899_999_000,
        )
        .unwrap();
        assert_eq!(updated, 1);
        let listings = list_market_listings(&db, profile).unwrap();
        assert_eq!(listings[0].listing_status, "verified_sold");
        assert!(!listings[0].verified_on_mylistings);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn account_wallet_cache_and_reprice_meta_roundtrip() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-wallet-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("wallet-reprice-meta.sqlite");
        let _ = std::fs::remove_file(&db);
        initialize(&db).unwrap();
        let profile = "m-76561198000000041";

        let w1 = AccountWalletCacheRecord {
            profile: profile.into(),
            steam_id: "76561198000000041".into(),
            currency: 41,
            market_minimum: Some(100),
            currency_increment: Some(100),
            balance_minor: Some(300),
            delayed_balance_minor: Some(136907),
            updated_at_ms: 1_795_900_000_000,
        };
        upsert_account_wallet_cache(&db, &w1).unwrap();
        assert_eq!(
            get_account_wallet_cache_readonly(&db, profile).unwrap(),
            Some(w1.clone())
        );

        // Partial update with None balance/delayed preserves prior values via COALESCE
        let w2 = AccountWalletCacheRecord {
            profile: profile.into(),
            steam_id: "76561198000000041".into(),
            currency: 41,
            market_minimum: Some(100),
            currency_increment: None,
            balance_minor: None,
            delayed_balance_minor: None,
            updated_at_ms: 1_795_900_005_000,
        };
        upsert_account_wallet_cache(&db, &w2).unwrap();
        let got = get_account_wallet_cache_readonly(&db, profile)
            .unwrap()
            .unwrap();
        assert_eq!(got.currency, 41);
        assert_eq!(got.currency_increment, Some(100));
        assert_eq!(got.balance_minor, Some(300));
        assert_eq!(got.delayed_balance_minor, Some(136907));
        assert_eq!(got.updated_at_ms, 1_795_900_005_000);

        // Explicit Some(0) clears delayed_balance_minor once funds release
        let w3 = AccountWalletCacheRecord {
            profile: profile.into(),
            steam_id: "76561198000000041".into(),
            currency: 41,
            market_minimum: Some(100),
            currency_increment: Some(100),
            balance_minor: Some(137207),
            delayed_balance_minor: Some(0),
            updated_at_ms: 1_795_900_008_000,
        };
        upsert_account_wallet_cache(&db, &w3).unwrap();
        let got_cleared = get_account_wallet_cache_readonly(&db, profile)
            .unwrap()
            .unwrap();
        assert_eq!(got_cleared.balance_minor, Some(137207));
        assert_eq!(got_cleared.delayed_balance_minor, Some(0));

        let meta = MarketRepriceMetaRecord {
            request_id: "exp-reprice-1".into(),
            profile: profile.into(),
            reprice_count: 1,
            last_repriced_at_ms: 1_795_900_010_000,
            last_checked_at_ms: 1_795_900_010_000,
            last_reason: Some("repriced 1200 -> 900".into()),
            updated_at_ms: 1_795_900_010_000,
        };
        upsert_market_reprice_meta(&db, &meta).unwrap();
        let rows = list_market_reprice_meta_readonly(&db, Some(profile)).unwrap();
        assert_eq!(rows, vec![meta]);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn account_wallet_cache_auto_migrates_legacy_table_without_delayed_balance_column() {
        let dir = std::env::temp_dir().join(format!(
            "a3-ledger-wallet-legacy-{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("legacy-wallet-cache.sqlite");
        let _ = std::fs::remove_file(&db);
        let profile = "m-76561198000000088";

        // Create a pre-migration account_wallet_cache table lacking delayed_balance_minor
        {
            let conn = SqliteConnection::open_readwrite_create(&db).unwrap();
            conn.exec_batch(
                "CREATE TABLE account_wallet_cache (
                    profile TEXT PRIMARY KEY,
                    steam_id TEXT NOT NULL,
                    currency INTEGER NOT NULL,
                    market_minimum INTEGER,
                    currency_increment INTEGER,
                    balance_minor INTEGER,
                    updated_at_ms INTEGER NOT NULL
                );
                INSERT INTO account_wallet_cache (
                    profile, steam_id, currency, market_minimum, currency_increment, balance_minor, updated_at_ms
                ) VALUES ('m-76561198000000088', '76561198000000088', 8, 200, 100, 3098, 1795900000000);",
            )
            .unwrap();
        }

        // 1. Strictly read-only query succeeds on legacy DB before migration
        let before = get_account_wallet_cache_readonly(&db, profile)
            .unwrap()
            .unwrap();
        assert_eq!(before.currency, 8);
        assert_eq!(before.balance_minor, Some(3098));
        assert_eq!(before.delayed_balance_minor, None);

        // 2. Write path automatically runs ALTER TABLE ADD COLUMN and persists delayed_balance_minor
        let updated = AccountWalletCacheRecord {
            profile: profile.into(),
            steam_id: "76561198000000088".into(),
            currency: 8,
            market_minimum: Some(200),
            currency_increment: Some(100),
            balance_minor: Some(3098),
            delayed_balance_minor: Some(136907),
            updated_at_ms: 1_795_900_050_000,
        };
        upsert_account_wallet_cache(&db, &updated).unwrap();

        let after = get_account_wallet_cache_readonly(&db, profile)
            .unwrap()
            .unwrap();
        assert_eq!(after, updated);

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn drop_progress_watermark_skips_trailing_receipts_without_progress() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-dpwm-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("dpwm.sqlite");
        let _ = std::fs::remove_file(&db);
        let profile = "m-76561190000009009";
        initialize(&db).unwrap();
        assert_eq!(
            load_last_drop_progress_watermark(&db, profile, "run-a").unwrap(),
            None
        );

        let seed = |req: &str, subject: &str, receipt: Value, ts: i64| {
            begin_write_intent(&db, profile, "investigate_drops", subject, req, "h", ts).unwrap();
            commit_write_intent(&db, req, 200, &receipt, ts).unwrap();
        };
        seed(
            "inv-1",
            "run-a:egg:3:1:0",
            json!({"status": "completed", "progress": {"runId": "run-a", "totalKills": 45_480, "totalStageClears": 758}}),
            1_000,
        );
        // Newer server-rejected investigation carries `"progress": null`.
        seed(
            "inv-2",
            "run-a:egg:3:2:0",
            json!({"status": "rejected", "progress": null, "message": "not enough approved unidentified drops"}),
            2_000,
        );
        // Receipt of a different run must never leak into run-a.
        seed(
            "inv-3",
            "run-b:box:4:1:0",
            json!({"status": "completed", "progress": {"runId": "run-b", "totalKills": 99, "totalStageClears": 1}}),
            3_000,
        );

        assert_eq!(
            load_last_drop_progress_watermark(&db, profile, "run-a").unwrap(),
            Some((45_480, 758))
        );
        assert_eq!(
            load_last_drop_progress_watermark(&db, profile, "run-b").unwrap(),
            Some((99, 1))
        );
        assert_eq!(
            load_last_drop_progress_watermark(&db, profile, "run-c").unwrap(),
            None
        );

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn prune_committed_reconcile_intents_respects_floor_and_preserves_other_ops() {
        let dir = std::env::temp_dir().join(format!("a3-ledger-prune-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join("prune.sqlite");
        let _ = std::fs::remove_file(&db);
        let profile = "m-76561190000009010";
        initialize(&db).unwrap();

        let base_ts = 1_700_000_000_000i64;
        // Seed 120 old committed `run_reconcile` rows.
        for i in 0..120i64 {
            let rid = format!("rec-{i}");
            let ts = base_ts + i * 1_000;
            begin_write_intent(&db, profile, "run_reconcile", "run-1", &rid, "h", ts).unwrap();
            commit_write_intent(&db, &rid, 200, &json!({"ok": true}), ts).unwrap();
        }
        // Seed 1 old `in_flight` `run_reconcile` (must NEVER be pruned).
        begin_write_intent(&db, profile, "run_reconcile", "run-1", "rec-inflight", "h", base_ts).unwrap();
        // Seed 1 old committed `marketplace_export` (must NEVER be pruned).
        begin_write_intent(&db, profile, "marketplace_export", "inst-1", "exp-1", "h", base_ts).unwrap();
        commit_write_intent(&db, "exp-1", 200, &json!({"requestId": "exp-1"}), base_ts).unwrap();

        let cutoff = base_ts + 1_000_000;
        let deleted = prune_committed_reconcile_intents(&db, cutoff, 10).unwrap();
        // Even though caller passed 10, MIN_RETAINED_RECONCILE_INTENTS (100) enforces retaining 100 latest rows.
        assert_eq!(deleted, 20);

        let inflight = list_in_flight_intents(&db, profile).unwrap();
        assert_eq!(inflight.len(), 1);
        assert_eq!(inflight[0].request_id, "rec-inflight");

        let db_ro = SqliteConnection::open_readonly(&db).unwrap();
        let mut st = db_ro
            .prepare("SELECT COUNT(*) FROM write_intents WHERE op_kind = 'marketplace_export'")
            .unwrap();
        let exp_cnt: i64 = st.query_map(&[], |r| r.get_i64(0)).unwrap()[0];
        assert_eq!(exp_cnt, 1);

        let mut st2 = db_ro
            .prepare("SELECT COUNT(*) FROM write_intents WHERE op_kind = 'run_reconcile' AND status = 'committed'")
            .unwrap();
        let rec_cnt: i64 = st2.query_map(&[], |r| r.get_i64(0)).unwrap()[0];
        assert_eq!(rec_cnt, MIN_RETAINED_RECONCILE_INTENTS as i64);

        drop(st);
        drop(st2);
        drop(db_ro);
        let _ = std::fs::remove_file(&db);
    }

    fn temp_ledger_path(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("a3-ledger-{tag}-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = dir.join(format!("{tag}.sqlite"));
        let _ = std::fs::remove_file(&db);
        db
    }

    #[test]
    fn market_sell_attempt_aligns_columns_and_enforces_cas_rows_affected() {
        let db = temp_ledger_path("sell_attempt_cas");
        initialize(&db).unwrap();
        let profile = "m-76561198000000777";
        let listing_req_id = "hub:76561198000000777:5045040:90001";
        let asset_id = "90001";
        let now = 1_770_000_000_000i64;

        // Seed resumable listing row.
        let base_row = MarketListingLedgerRecord {
            request_id: listing_req_id.into(),
            profile: profile.into(),
            asset_kind: "app:5045040".into(),
            instance_id: asset_id.into(),
            export_status: "granted".into(),
            grant_id: Some("grant-77".into()),
            steam_item_id: Some(asset_id.into()),
            market_hash_name: Some("Mythic Egg".into()),
            available_at_ms: Some(now - 10_000),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(50),
            seller_fen: Some(44),
            fee_fen: Some(6),
            listing_status: "inventory_ready".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: now - 10_000,
            updated_at_ms: now - 10_000,
        };
        upsert_market_listing(&db, &base_row).unwrap();

        let mut dispatched = base_row.clone();
        dispatched.listing_status = "sellitem_dispatched".into();
        dispatched.updated_at_ms = now;
        let attempt_id = "sell_attempt:1";
        let dec = begin_market_sell_attempt(
            &db,
            &MarketSellAttemptRequest {
                profile: profile.into(),
                listing_request_id: listing_req_id.into(),
                attempt_request_id: attempt_id.into(),
                asset_id: asset_id.into(),
                payload_hash: "hash-sell-1".into(),
                listing: dispatched.clone(),
                now_ms: now,
            },
        )
        .unwrap();
        assert_eq!(dec, WriteIntentDecision::New);

        // Verify exact column alignment in write_intents (NO swapped args!).
        let inflight = list_in_flight_intents(&db, profile).unwrap();
        assert_eq!(inflight.len(), 1);
        assert_eq!(inflight[0].profile, profile);
        assert_eq!(inflight[0].op_kind, "market_sell_item");
        assert_eq!(inflight[0].subject_id, asset_id);
        assert_eq!(inflight[0].request_id, attempt_id);

        // Second attempt on same asset while in_flight returns InFlightUnknown.
        let dec2 = begin_market_sell_attempt(
            &db,
            &MarketSellAttemptRequest {
                profile: profile.into(),
                listing_request_id: listing_req_id.into(),
                attempt_request_id: "sell_attempt:2".into(),
                asset_id: asset_id.into(),
                payload_hash: "hash-sell-1".into(),
                listing: dispatched.clone(),
                now_ms: now + 10,
            },
        )
        .unwrap();
        assert!(matches!(dec2, WriteIntentDecision::InFlightUnknown(_)));

        // 0-row CAS failure on wrong attempt_request_id MUST return Err!
        let mut accepted = dispatched.clone();
        accepted.listing_status = "awaiting_confirmation".into();
        accepted.steam_listing_id = Some("777001".into());
        accepted.confirmation_state = Some("pending".into());
        accepted.updated_at_ms = now + 20;
        assert!(commit_market_sell_attempt(
            &db,
            profile,
            "non-existent-attempt",
            &accepted,
            200,
            &json!({"listingId": "777001"}),
            now + 20,
        )
        .is_err());

        // Valid commit succeeds and updates both write_intents and market_listings atomically.
        commit_market_sell_attempt(
            &db,
            profile,
            attempt_id,
            &accepted,
            200,
            &json!({"listingId": "777001"}),
            now + 20,
        )
        .unwrap();
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());

        // Re-committing or aborting an already-committed attempt MUST fail closed (0 rows matched).
        assert!(commit_market_sell_attempt(
            &db,
            profile,
            attempt_id,
            &accepted,
            200,
            &json!({"listingId": "777001"}),
            now + 30,
        )
        .is_err());
        assert!(abort_market_sell_attempt(
            &db,
            profile,
            attempt_id,
            &dispatched,
            Some(400),
            &json!({"rejected": "late"}),
            now + 30,
        )
        .is_err());

        // Verify atomic abort rolls back to inventory_ready cleanly on a fresh listing.
        let mut rejected_row = base_row.clone();
        rejected_row.request_id = "hub:76561198000000777:5045040:90002".into();
        rejected_row.instance_id = "90002".into();
        rejected_row.steam_item_id = Some("90002".into());
        upsert_market_listing(&db, &rejected_row).unwrap();
        let mut disp2 = rejected_row.clone();
        disp2.listing_status = "sellitem_dispatched".into();
        assert_eq!(
            begin_market_sell_attempt(
                &db,
                &MarketSellAttemptRequest {
                    profile: profile.into(),
                    listing_request_id: rejected_row.request_id.clone(),
                    attempt_request_id: "sell_attempt:abort-1".into(),
                    asset_id: "90002".into(),
                    payload_hash: "h2".into(),
                    listing: disp2,
                    now_ms: now + 40,
                },
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        rejected_row.listing_status = "sellitem_rejected".into();
        rejected_row.last_error = Some("Steam 400".into());
        rejected_row.updated_at_ms = now + 50;
        abort_market_sell_attempt(
            &db,
            profile,
            "sell_attempt:abort-1",
            &rejected_row,
            Some(400),
            &json!({"rejected": "Steam 400"}),
            now + 50,
        )
        .unwrap();
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn commit_market_sales_sync_atomic_updates_sales_listings_and_cursor_together() {
        let db = temp_ledger_path("sales_sync_atomic");
        initialize(&db).unwrap();
        let profile = "m-76561198000000888";
        let steam_id = "76561198000000888";
        let now = 1_770_000_100_000i64;

        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-lpv-1".into(),
                profile: profile.into(),
                asset_kind: "app:5045040".into(),
                instance_id: "55001".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("55001".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(now - 5_000),
                steam_listing_id: Some("66001".into()),
                currency: Some(23),
                buyer_fen: Some(60),
                seller_fen: Some(53),
                fee_fen: Some(7),
                listing_status: "listed_pending_verify".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 5_000,
                updated_at_ms: now - 5_000,
            },
        )
        .unwrap();

        let sale = MarketSaleLedgerRecord {
            trade_id: format!("{steam_id}:p-1"),
            profile: profile.into(),
            steam_id: steam_id.into(),
            purchase_id: "p-1".into(),
            listing_id: "66001".into(),
            asset_id: "55001".into(),
            market_hash_name: "Mythic Egg".into(),
            item_name: "Mythic Egg".into(),
            amount: 1,
            currency: 23,
            seller_fen: 53,
            fee_fen: Some(7),
            buyer_fen: Some(60),
            sold_at_ms: now - 1_000,
            day: "2026-12-08".into(),
            state: "sold".into(),
            first_seen_at_ms: now,
            checked_at_ms: now,
        };
        let sync = MarketSalesSyncRecord {
            profile: profile.into(),
            steam_id: steam_id.into(),
            last_checked_at_ms: Some(now),
            covered_from_ms: Some(now - 1_000),
            covered_through_ms: Some(now),
            complete: false,
            message: "partial".into(),
            updated_at_ms: now,
        };
        let (written, marked) = commit_market_sales_sync_atomic(&db, &[sale], &sync).unwrap();
        assert_eq!(written, 1);
        assert_eq!(marked, 1);

        let rows = list_market_listings_readonly(&db, Some(profile)).unwrap();
        assert_eq!(rows[0].listing_status, "verified_sold");
        let sync_row = get_market_sales_sync_readonly(&db, profile).unwrap().unwrap();
        assert!(!sync_row.complete);
        assert_eq!(sync_row.covered_from_ms, Some(now - 1_000));

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn market_confirm_2fa_is_one_shot_for_in_flight_and_committed_and_sales_sync_settles_it() {
        let db = temp_ledger_path("confirm_one_shot_and_sales_sync");
        initialize(&db).unwrap();
        let profile = "m-76561198000000889";
        let steam_id = "76561198000000889";
        let now = 1_770_000_200_000i64;

        let mk_listing = |req_id: &str, lid: &str, asset: &str| MarketListingLedgerRecord {
            request_id: req_id.into(),
            profile: profile.into(),
            asset_kind: "app:5045040".into(),
            instance_id: asset.into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some(asset.into()),
            market_hash_name: Some("Mythic Egg".into()),
            available_at_ms: Some(now - 5_000),
            steam_listing_id: Some(lid.into()),
            currency: Some(23),
            buyer_fen: Some(60),
            seller_fen: Some(53),
            fee_fen: Some(7),
            listing_status: "awaiting_confirmation".into(),
            confirmation_state: Some("pending".into()),
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: now - 5_000,
            updated_at_ms: now - 5_000,
        };
        let mut l1 = mk_listing("req-c1", "77001", "56001");
        let l2 = mk_listing("req-c2", "77002", "56002");
        upsert_market_listing(&db, &l1).unwrap();
        upsert_market_listing(&db, &l2).unwrap();

        // Pre-dispatch abort allows a fresh attempt on the same listing.
        assert_eq!(
            begin_market_confirmation_attempt(&db, profile, "req-c1", "77001", "att-abort", "h1", now)
                .unwrap(),
            WriteIntentDecision::New
        );
        finish_market_confirmation_attempt(
            &db,
            profile,
            "att-abort",
            &l1,
            MarketConfirmAttemptOutcome::RejectedBeforeDispatch,
            &json!({"err": "not yet visible"}),
            now + 5,
        )
        .unwrap();

        // Accepted commit makes `(profile, 77001)` one-shot: a new attempt ID MUST return AlreadyCommitted!
        assert_eq!(
            begin_market_confirmation_attempt(&db, profile, "req-c1", "77001", "att-ok", "h1", now + 10)
                .unwrap(),
            WriteIntentDecision::New
        );
        l1.confirmation_state = Some("approved".into());
        l1.updated_at_ms = now + 20;
        finish_market_confirmation_attempt(
            &db,
            profile,
            "att-ok",
            &l1,
            MarketConfirmAttemptOutcome::Accepted,
            &json!({"outcome": "accepted"}),
            now + 20,
        )
        .unwrap();
        assert!(has_attempted_or_committed_market_confirmation_readonly(&db, profile, "77001").unwrap());
        assert!(matches!(
            begin_market_confirmation_attempt(&db, profile, "req-c1", "77001", "att-dup", "h1", now + 30)
                .unwrap(),
            WriteIntentDecision::AlreadyCommitted(_)
        ));

        // Unknown leaves `market_confirm_2fa` in_flight on `77002`; sales sync proving exact `77002` sold
        // MUST mark the listing `verified_sold` AND atomically settle the in-flight confirmation intent!
        assert_eq!(
            begin_market_confirmation_attempt(&db, profile, "req-c2", "77002", "att-unk", "h2", now + 40)
                .unwrap(),
            WriteIntentDecision::New
        );
        let mut l2_unk = l2.clone();
        l2_unk.confirmation_state = Some("unknown".into());
        l2_unk.updated_at_ms = now + 50;
        finish_market_confirmation_attempt(
            &db,
            profile,
            "att-unk",
            &l2_unk,
            MarketConfirmAttemptOutcome::Unknown,
            &json!({"outcome": "unknown"}),
            now + 50,
        )
        .unwrap();
        assert!(has_in_flight_market_confirmation_readonly(&db, profile, "77002").unwrap());

        let sale2 = MarketSaleLedgerRecord {
            trade_id: format!("{steam_id}:p-2"),
            profile: profile.into(),
            steam_id: steam_id.into(),
            purchase_id: "p-2".into(),
            listing_id: "77002".into(),
            asset_id: "56002".into(),
            market_hash_name: "Mythic Egg".into(),
            item_name: "Mythic Egg".into(),
            amount: 1,
            currency: 23,
            seller_fen: 53,
            fee_fen: Some(7),
            buyer_fen: Some(60),
            sold_at_ms: now + 60,
            day: "2026-12-08".into(),
            state: "sold".into(),
            first_seen_at_ms: now + 70,
            checked_at_ms: now + 70,
        };
        let sync = MarketSalesSyncRecord {
            profile: profile.into(),
            steam_id: steam_id.into(),
            last_checked_at_ms: Some(now + 70),
            covered_from_ms: Some(now - 10_000),
            covered_through_ms: Some(now + 70),
            complete: true,
            message: "full".into(),
            updated_at_ms: now + 70,
        };
        let (written, marked) = commit_market_sales_sync_atomic(&db, &[sale2], &sync).unwrap();
        assert_eq!(written, 1);
        assert_eq!(marked, 1);
        assert!(!has_in_flight_market_confirmation_readonly(&db, profile, "77002").unwrap());
        assert!(has_attempted_or_committed_market_confirmation_readonly(&db, profile, "77002").unwrap());
        assert!(list_in_flight_intents(&db, profile).unwrap().is_empty());

        // Incidental sale MUST persist sale & update listing WITHOUT modifying `market_sales_sync`!
        let mut l3 = mk_listing("req-c3", "77003", "56003");
        l3.listing_status = "verified_active".into();
        upsert_market_listing(&db, &l3).unwrap();
        let sale3 = MarketSaleLedgerRecord {
            trade_id: format!("{steam_id}:p-3"),
            profile: profile.into(),
            steam_id: steam_id.into(),
            purchase_id: "p-3".into(),
            listing_id: "77003".into(),
            asset_id: "56003".into(),
            market_hash_name: "Mythic Egg".into(),
            item_name: "Mythic Egg".into(),
            amount: 1,
            currency: 23,
            seller_fen: 53,
            fee_fen: Some(7),
            buyer_fen: Some(60),
            sold_at_ms: now + 80,
            day: "2026-12-08".into(),
            state: "sold".into(),
            first_seen_at_ms: now + 90,
            checked_at_ms: now + 90,
        };
        let (inc_written, inc_marked) = record_incidental_market_sales(&db, &[sale3], now + 90).unwrap();
        assert_eq!(inc_written, 1);
        assert_eq!(inc_marked, 1);
        let sync_after = get_market_sales_sync_readonly(&db, profile).unwrap().unwrap();
        assert!(sync_after.complete, "incidental sale must not flip complete to false");
        assert_eq!(
            sync_after.last_checked_at_ms,
            Some(now + 70),
            "incidental sale must not advance scheduler clock"
        );

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn account_wide_unresolved_market_intent_guard_legacy_swapped_and_settlement_count() {
        let db = temp_ledger_path("acct_wide_unresolved_legacy");
        initialize(&db).unwrap();
        let profile = "m-76561198000000890";
        let now = 1_770_000_300_000i64;

        let mk_row = |req_id: &str, asset: &str, status: &str| MarketListingLedgerRecord {
            request_id: req_id.into(),
            profile: profile.into(),
            asset_kind: "app:5045040".into(),
            instance_id: asset.into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some(asset.into()),
            market_hash_name: Some("Mythic Egg".into()),
            available_at_ms: Some(now - 5_000),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(60),
            seller_fen: Some(53),
            fee_fen: Some(7),
            listing_status: status.into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: now - 5_000,
            updated_at_ms: now - 5_000,
        };

        // Resident gameplay op does NOT count as an unresolved market intent.
        assert_eq!(
            begin_write_intent(&db, profile, "push_progression", "stage-1", "gp-1", "h-gp", now).unwrap(),
            WriteIntentDecision::New
        );
        assert!(!has_unresolved_market_write_intents(&db, profile).unwrap());

        // Legacy swapped-argument `market_sell_item` row (`profile = listing_req_id`,
        // `op_kind = canonical_profile`, `subject_id = "market_sell_item"`, `request_id = asset_id`)
        // MUST be detected account-wide AND block fresh writes on DIFFERENT assets!
        let legacy_row = mk_row("req-legacy-1", "91001", "sellitem_unknown");
        upsert_market_listing(&db, &legacy_row).unwrap();
        assert_eq!(
            begin_write_intent(&db, "req-legacy-1", profile, "market_sell_item", "91001", "h-leg", now)
                .unwrap(),
            WriteIntentDecision::New
        );
        assert!(has_unresolved_market_write_intents(&db, profile).unwrap());

        let other_row = mk_row("req-other-2", "91002", "sellitem_dispatched");
        let dec_other = begin_market_sell_attempt(
            &db,
            &MarketSellAttemptRequest {
                profile: profile.into(),
                listing_request_id: other_row.request_id.clone(),
                attempt_request_id: "att-other-2".into(),
                asset_id: "91002".into(),
                payload_hash: "h-other".into(),
                listing: other_row.clone(),
                now_ms: now + 10,
            },
        )
        .unwrap();
        assert!(
            matches!(dec_other, WriteIntentDecision::InFlightUnknown(_)),
            "unresolved legacy market intent on asset A must block fresh sell on asset B"
        );

        // `settle_market_sell_recovery` MUST reject 0-settled rows (rolls back listing update!).
        let orphan_row = mk_row("req-orphan-3", "91003", "sellitem_unknown");
        upsert_market_listing(&db, &orphan_row).unwrap();
        let mut orphan_settled = orphan_row.clone();
        orphan_settled.listing_status = "verified_active".into();
        assert!(
            settle_market_sell_recovery(
                &db,
                profile,
                &orphan_settled,
                true,
                &json!({"reconciledVia": "test"}),
                now + 15,
            )
            .is_err(),
            "recovery with 0 matching intents MUST fail closed"
        );
        let orphan_after = list_market_listings_readonly(&db, Some(profile))
            .unwrap()
            .into_iter()
            .find(|r| r.request_id == "req-orphan-3")
            .unwrap();
        assert_eq!(orphan_after.listing_status, "sellitem_unknown");

        // Exact legacy swapped-arg row settles cleanly with `settled == 1`!
        let mut legacy_settled = legacy_row.clone();
        legacy_settled.listing_status = "verified_active".into();
        legacy_settled.steam_listing_id = Some("88101".into());
        legacy_settled.verified_on_mylistings = true;
        legacy_settled.updated_at_ms = now + 20;
        let settled_count = settle_market_sell_recovery(
            &db,
            profile,
            &legacy_settled,
            true,
            &json!({"reconciledVia": "mylistings_listed"}),
            now + 20,
        )
        .unwrap();
        assert_eq!(settled_count, 1);
        assert!(!has_unresolved_market_write_intents(&db, profile).unwrap());

        // Ambiguous partial legacy row (`op_kind = profile`, `subject_id = market_sell_item`,
        // matching asset `91003` with mismatched listing req_id) MUST be quarantined!
        assert_eq!(
            begin_write_intent(&db, "req-mismatch", profile, "market_sell_item", "91003", "h-amb", now + 30)
                .unwrap(),
            WriteIntentDecision::New
        );
        assert!(find_in_flight_market_sell_intent_readonly(&db, profile, "req-orphan-3", "91003").is_err());
        assert!(
            settle_market_sell_recovery(
                &db,
                profile,
                &orphan_settled,
                true,
                &json!({"reconciledVia": "mylistings_listed"}),
                now + 35,
            )
            .is_err(),
            "ambiguous legacy row must be quarantined fail-closed"
        );

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn commit_market_sell_attempt_with_sale_is_single_transaction_and_rolls_back_on_cas_failure() {
        let db = temp_ledger_path("sell_attempt_with_sale_atomic");
        initialize(&db).unwrap();
        let profile = "m-76561198000000891";
        let steam_id = "76561198000000891";
        let now = 1_770_000_400_000i64;

        let base = MarketListingLedgerRecord {
            request_id: "req-inline-1".into(),
            profile: profile.into(),
            asset_kind: "app:5045040".into(),
            instance_id: "92001".into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some("92001".into()),
            market_hash_name: Some("Mythic Egg".into()),
            available_at_ms: Some(now - 1_000),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(60),
            seller_fen: Some(53),
            fee_fen: Some(7),
            listing_status: "sellitem_dispatched".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: now - 1_000,
            updated_at_ms: now,
        };
        assert_eq!(
            begin_market_sell_attempt(
                &db,
                &MarketSellAttemptRequest {
                    profile: profile.into(),
                    listing_request_id: base.request_id.clone(),
                    attempt_request_id: "att-inline-1".into(),
                    asset_id: "92001".into(),
                    payload_hash: "h-inline-1".into(),
                    listing: base.clone(),
                    now_ms: now,
                },
            )
            .unwrap(),
            WriteIntentDecision::New
        );

        let sale = MarketSaleLedgerRecord {
            trade_id: format!("{steam_id}:p-inline-1"),
            profile: profile.into(),
            steam_id: steam_id.into(),
            purchase_id: "p-inline-1".into(),
            listing_id: "89001".into(),
            asset_id: "92001".into(),
            market_hash_name: "Mythic Egg".into(),
            item_name: "Mythic Egg".into(),
            amount: 1,
            currency: 23,
            seller_fen: 53,
            fee_fen: Some(7),
            buyer_fen: Some(60),
            sold_at_ms: now + 5,
            day: "2026-12-08".into(),
            state: "sold".into(),
            first_seen_at_ms: now + 10,
            checked_at_ms: now + 10,
        };
        let mut sold_listing = base.clone();
        sold_listing.steam_listing_id = Some("89001".into());
        sold_listing.listing_status = "verified_sold".into();
        sold_listing.confirmation_state = Some("approved".into());
        sold_listing.updated_at_ms = now + 10;

        // Wrong attempt_request_id MUST roll back BOTH market_sales AND market_listings!
        assert!(commit_market_sell_attempt_with_sale(
            &db,
            profile,
            "wrong-attempt-id",
            &sold_listing,
            Some(&sale),
            200,
            &json!({"reconciled": true}),
            now + 10,
        )
        .is_err());
        assert!(list_market_sales_readonly(&db, Some(profile)).unwrap().is_empty());
        assert_eq!(
            list_market_listings_readonly(&db, Some(profile)).unwrap()[0].listing_status,
            "sellitem_dispatched"
        );

        // Valid attempt commits sale, listing, and intent together in ONE tx!
        commit_market_sell_attempt_with_sale(
            &db,
            profile,
            "att-inline-1",
            &sold_listing,
            Some(&sale),
            200,
            &json!({"reconciled": true}),
            now + 10,
        )
        .unwrap();
        assert_eq!(list_market_sales_readonly(&db, Some(profile)).unwrap().len(), 1);
        assert_eq!(
            list_market_listings_readonly(&db, Some(profile)).unwrap()[0].listing_status,
            "verified_sold"
        );
        assert!(!has_unresolved_market_write_intents(&db, profile).unwrap());
        assert!(get_market_sales_sync_readonly(&db, profile).unwrap().is_none());

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn begin_market_confirmation_attempt_blocks_on_any_other_unresolved_market_intent_including_legacy()
    {
        let db = temp_ledger_path("confirm_tx_account_wide_guard");
        initialize(&db).unwrap();
        let profile = "m-76561198000000892";
        let now = 1_770_000_500_000i64;

        let mk_row = |req_id: &str, asset: &str, lid: Option<&str>, status: &str, conf: Option<&str>| {
            MarketListingLedgerRecord {
                request_id: req_id.into(),
                profile: profile.into(),
                asset_kind: "app:5045040".into(),
                instance_id: asset.into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some(asset.into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(now - 1_000),
                steam_listing_id: lid.map(String::from),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: status.into(),
                confirmation_state: conf.map(String::from),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 1_000,
                updated_at_ms: now,
            }
        };

        let listing_b = mk_row("req-B", "93002", Some("77002"), "awaiting_confirmation", Some("pending"));
        upsert_market_listing(&db, &listing_b).unwrap();

        // 1. Canonical in_flight `market_sell_item` on Listing A MUST block fresh 2FA on Listing B.
        let listing_a = mk_row("req-A", "93001", None, "sellitem_dispatched", None);
        assert_eq!(
            begin_market_sell_attempt(
                &db,
                &MarketSellAttemptRequest {
                    profile: profile.into(),
                    listing_request_id: "req-A".into(),
                    attempt_request_id: "att-A-1".into(),
                    asset_id: "93001".into(),
                    payload_hash: "h-a".into(),
                    listing: listing_a.clone(),
                    now_ms: now,
                },
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        assert!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-B",
                "77002",
                "conf-B-1",
                "h-cb-1",
                now + 10,
            )
            .is_err(),
            "unresolved sell on Listing A must block fresh 2FA approval on Listing B"
        );
        let b_after_block = list_market_listings_readonly(&db, Some(profile))
            .unwrap()
            .into_iter()
            .find(|r| r.request_id == "req-B")
            .unwrap();
        assert_eq!(b_after_block.confirmation_state.as_deref(), Some("pending"));

        // Commit Listing A sell, then seed a legacy swapped-arg `market_sell_item` on Listing C.
        let mut a_active = listing_a;
        a_active.listing_status = "verified_active".into();
        a_active.steam_listing_id = Some("77001".into());
        a_active.verified_on_mylistings = true;
        commit_market_sell_attempt(&db, profile, "att-A-1", &a_active, 200, &json!({}), now + 20)
            .unwrap();

        let listing_c = mk_row("req-C", "93003", Some("77003"), "verified_active", Some("approved"));
        upsert_market_listing(&db, &listing_c).unwrap();
        assert_eq!(
            begin_write_intent(&db, "req-C", profile, "market_sell_item", "93003", "h-leg-c", now + 25)
                .unwrap(),
            WriteIntentDecision::New
        );
        assert!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-B",
                "77002",
                "conf-B-2",
                "h-cb-2",
                now + 30,
            )
            .is_err(),
            "legacy swapped-arg in_flight sell on Listing C must block fresh 2FA on Listing B"
        );

        // Also verify `find_listing_ids_with_stranded_market_sell_intents_readonly` joins Listing C
        // even though Listing C is already `verified_active`.
        let all_listings = list_market_listings_readonly(&db, Some(profile)).unwrap();
        let stranded =
            find_listing_ids_with_stranded_market_sell_intents_readonly(&db, profile, &all_listings)
                .unwrap();
        assert_eq!(stranded, vec!["req-C".to_string()]);

        // Settle Listing C legacy intent, then verify Listing A in-flight 2FA blocks Listing B.
        settle_market_sell_recovery(
            &db,
            profile,
            &listing_c,
            true,
            &json!({"reconciledVia": "mylistings_listed"}),
            now + 35,
        )
        .unwrap();
        let listing_d = mk_row("req-D", "93004", Some("77004"), "awaiting_confirmation", Some("pending"));
        upsert_market_listing(&db, &listing_d).unwrap();
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-D",
                "77004",
                "conf-D-1",
                "h-cd-1",
                now + 40,
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        assert!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-B",
                "77002",
                "conf-B-3",
                "h-cb-3",
                now + 45,
            )
            .is_err(),
            "in_flight confirmation on Listing D must block fresh 2FA on Listing B"
        );
        // Re-attempting Listing D's OWN confirmation returns InFlightUnknown (read-only), not Err.
        assert!(matches!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-D",
                "77004",
                "conf-D-2",
                "h-cd-2",
                now + 46,
            )
            .unwrap(),
            WriteIntentDecision::InFlightUnknown(_)
        ));

        // Once Listing D's confirmation settles, Listing B succeeds cleanly!
        let mut d_done = listing_d;
        d_done.listing_status = "verified_active".into();
        d_done.confirmation_state = Some("approved".into());
        d_done.verified_on_mylistings = true;
        settle_market_confirmation_readback(
            &db,
            profile,
            &d_done,
            "77004",
            true,
            &json!({"reconciledVia": "mylistings_listed"}),
            now + 50,
        )
        .unwrap();
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                "req-B",
                "77002",
                "conf-B-4",
                "h-cb-4",
                now + 55,
            )
            .unwrap(),
            WriteIntentDecision::New
        );

        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn requeue_stale_market_confirmation_enforces_cooldown_cap_and_account_isolation() {
        let db = temp_ledger_path("requeue_stale_2fa_confirm");
        initialize(&db).unwrap();
        let profile = "m-76561198000000893";
        let now = 1_770_000_000_000i64;
        let cooldown = 120_000i64;

        let mut row = MarketListingLedgerRecord {
            request_id: "hub:76561198000000893:5367810:99001".into(),
            profile: profile.into(),
            asset_kind: "app:5367810".into(),
            instance_id: "99001".into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some("99001".into()),
            market_hash_name: Some("Sturdy Gem Chest".into()),
            available_at_ms: Some(now - 1_000),
            steam_listing_id: Some("7779867383379830753".into()),
            currency: Some(23),
            buyer_fen: Some(30),
            seller_fen: Some(16),
            fee_fen: Some(14),
            listing_status: "awaiting_confirmation".into(),
            confirmation_state: Some("pending".into()),
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: now - 1_000,
            updated_at_ms: now,
        };
        upsert_market_listing(&db, &row).unwrap();

        // Attempt 1 -> Unknown (remains in_flight).
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                "reprice_confirm_attempt:1",
                "h1",
                now,
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        row.confirmation_state = Some("unknown".into());
        row.updated_at_ms = now + 500;
        finish_market_confirmation_attempt(
            &db,
            profile,
            "reprice_confirm_attempt:1",
            &row,
            MarketConfirmAttemptOutcome::Unknown,
            &json!({"outcome": "unknown"}),
            now + 500,
        )
        .unwrap();

        // Before 120s cooldown -> must NOT requeue (preserves immediate read-only verification).
        assert!(
            !requeue_stale_market_confirmation_for_retry(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                cooldown,
                3,
                now + 60_000,
            )
            .unwrap()
        );

        // After 120s cooldown -> requeues cleanly (Attempt 2 allowed).
        assert!(
            requeue_stale_market_confirmation_for_retry(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                cooldown,
                3,
                now + 121_000,
            )
            .unwrap()
        );
        assert!(!has_attempted_or_committed_market_confirmation_readonly(
            &db,
            profile,
            "7779867383379830753",
        )
        .unwrap());
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                "confirm_attempt:2",
                "h2",
                now + 121_100,
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        row.confirmation_state = Some("unknown".into());
        row.updated_at_ms = now + 121_500;
        finish_market_confirmation_attempt(
            &db,
            profile,
            "confirm_attempt:2",
            &row,
            MarketConfirmAttemptOutcome::Unknown,
            &json!({"outcome": "unknown"}),
            now + 121_500,
        )
        .unwrap();

        // Another unrelated in_flight market_sell_item must block requeue (fail-closed).
        begin_write_intent(
            &db,
            profile,
            "market_sell_item",
            "99999",
            "sell_attempt:other",
            "h-other",
            now + 200_000,
        )
        .unwrap();
        assert!(
            !requeue_stale_market_confirmation_for_retry(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                cooldown,
                3,
                now + 300_000,
            )
            .unwrap()
        );
        abort_write_intent(
            &db,
            "sell_attempt:other",
            None,
            &json!({"reason": "cleared"}),
            now + 300_100,
        )
        .unwrap();

        // Attempt 3 allowed after cooldown; then once Attempt 3 is Unknown, cap=3 blocks Attempt 4.
        assert!(
            requeue_stale_market_confirmation_for_retry(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                cooldown,
                3,
                now + 300_200,
            )
            .unwrap()
        );
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                "confirm_attempt:3",
                "h3",
                now + 300_300,
            )
            .unwrap(),
            WriteIntentDecision::New
        );
        row.confirmation_state = Some("unknown".into());
        row.updated_at_ms = now + 300_400;
        finish_market_confirmation_attempt(
            &db,
            profile,
            "confirm_attempt:3",
            &row,
            MarketConfirmAttemptOutcome::Unknown,
            &json!({"outcome": "unknown"}),
            now + 300_400,
        )
        .unwrap();
        assert!(
            !requeue_stale_market_confirmation_for_retry(
                &db,
                profile,
                &row.request_id,
                "7779867383379830753",
                cooldown,
                3,
                now + 900_000,
            )
            .unwrap()
        );

        let _ = std::fs::remove_file(&db);
    }
}
