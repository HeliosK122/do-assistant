//! Global `(steam_id, exit_ip)` anti-429 rate-limit gate, multi-AppId 2FA coalescing sweeper,
//! dynamic market AppId subscription registry, and SQLite WAL write-ahead idempotent market queue.
//!
//! Safety invariants:
//! - Opening a persistent SQLite WAL database acquires an exclusive OS-level `AccountLeaseGuard`
//!   lock (`hub-core.lock`) FIRST so no two `steam-core` processes can ever concurrently touch or
//!   recover the same database.
//! - Every state transition uses SQLite-authoritative CAS (`INSERT OR IGNORE`, conditional
//!   `UPDATE ... WHERE item_key = ? AND state = ?`) checking `changes == 1` BEFORE updating
//!   in-memory state or authorizing downstream actions.
//! - On startup, any lingering `in_flight` row is deterministically promoted to `blocked_unknown`
//!   and NEVER auto-retried.
//! - `resolve_blocked_unknown` NEVER directly re-opens the same intent key to `queued`; it writes
//!   an immutable `hub_market_audit_log` row inside a `BEGIN IMMEDIATE` transaction and closes the
//!   original intent into a terminal state (`listed` or `cancelled_unlisted`).
//! - Synthetic drain / synthetic 2FA sweep are strictly disabled when persistent SQLite or live
//!   session mode is active (`allow_synthetic_progression == false`).

use a3_win::lease::AccountLeaseGuard;
use a3_win::sqlite::{SqlValue, SqliteConnection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Mutex;
use thiserror::Error;

const MAX_TARGET_PRICE_MINOR: u64 = 1_000_000_000;

#[derive(Debug, Error)]
pub enum GateError {
    #[error("rate limited by global gate: retry after {retry_after_ms}ms ({scope})")]
    RateLimited { scope: String, retry_after_ms: i64 },
    #[error("readonly probe worker '{0}' is forbidden from mutating market queue")]
    ReadonlyPluginForbidden(String),
    #[error("synthetic market progression is disabled in persistent/live mode")]
    SyntheticDisabledInLiveMode,
    #[error("invalid target price minor: {0}")]
    InvalidPrice(u64),
    #[error("market item not found: {0}")]
    ItemNotFound(String),
    #[error("invalid state transition for {key}: {from} -> {to}")]
    InvalidTransition {
        key: String,
        from: String,
        to: String,
    },
    #[error("resolution evidence note must be at least 8 non-whitespace chars")]
    MissingEvidence,
    #[error("sqlite ledger error: {0}")]
    Storage(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BackoffEntryView {
    pub key: String,
    pub remaining_ms: i64,
    pub last_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GateMetricsSnapshot {
    pub total_requests_allowed: u64,
    pub total_429_reports: u64,
    pub blocked_by_shared_backoff: u64,
    pub confirmation_fetches_executed: u64,
    pub confirmations_approved_total: u64,
    pub coalesced_confirmations_saved: u64,
    pub recovered_in_flight_blocked: u64,
    pub active_market_app_ids: Vec<u32>,
    pub active_account_backoffs: Vec<BackoffEntryView>,
    pub active_exit_backoffs: Vec<BackoffEntryView>,
}

#[derive(Debug, Clone)]
struct BackoffState {
    until_ms: i64,
    reason: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MarketItemState {
    Queued,
    InFlight,
    Awaiting2fa,
    Listed,
    BlockedUnknown,
    CancelledUnlisted,
}

impl MarketItemState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::InFlight => "in_flight",
            Self::Awaiting2fa => "awaiting_2fa",
            Self::Listed => "listed",
            Self::BlockedUnknown => "blocked_unknown",
            Self::CancelledUnlisted => "cancelled_unlisted",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "queued" => Self::Queued,
            "in_flight" => Self::InFlight,
            "awaiting_2fa" => Self::Awaiting2fa,
            "listed" => Self::Listed,
            "cancelled_unlisted" => Self::CancelledUnlisted,
            _ => Self::BlockedUnknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedMarketItem {
    pub key: String,
    pub steam_id: String,
    pub exit_ip: String,
    pub app_id: u32,
    pub asset_id: String,
    pub market_hash_name: String,
    pub target_price_minor: u64,
    pub currency: u32,
    pub source_worker: String,
    pub state: MarketItemState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub last_note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CoalescedSweepReport {
    pub steam_id: String,
    pub approved_keys: Vec<String>,
    pub app_ids_covered: Vec<u32>,
    pub community_calls_made: u64,
    pub calls_saved: u64,
}

struct GateInner {
    _owner_lock: Option<AccountLeaseGuard>,
    db: Option<SqliteConnection>,
    allow_synthetic_progression: bool,
    min_account_gap_ms: i64,
    min_exit_gap_ms: i64,
    active_market_apps: BTreeMap<u32, BTreeSet<String>>,
    account_next_allowed_ms: BTreeMap<String, i64>,
    exit_next_allowed_ms: BTreeMap<String, i64>,
    account_backoffs: BTreeMap<String, BackoffState>,
    exit_backoffs: BTreeMap<String, BackoffState>,
    total_requests_allowed: u64,
    total_429_reports: u64,
    blocked_by_shared_backoff: u64,
    confirmation_fetches_executed: u64,
    confirmations_approved_total: u64,
    coalesced_confirmations_saved: u64,
    recovered_in_flight_blocked: u64,
    items: BTreeMap<String, UnifiedMarketItem>,
}

impl GateInner {
    fn try_acquire_slot_locked(
        &mut self,
        steam_id: &str,
        exit_ip: &str,
        now_ms: i64,
    ) -> Result<(), GateError> {
        if let Some(until_ms) = self.account_backoffs.get(steam_id).map(|b| b.until_ms) {
            if until_ms > now_ms {
                self.blocked_by_shared_backoff += 1;
                return Err(GateError::RateLimited {
                    scope: format!("account:{steam_id}"),
                    retry_after_ms: until_ms - now_ms,
                });
            }
        }
        if let Some(until_ms) = self.exit_backoffs.get(exit_ip).map(|b| b.until_ms) {
            if until_ms > now_ms {
                self.blocked_by_shared_backoff += 1;
                return Err(GateError::RateLimited {
                    scope: format!("exit:{exit_ip}"),
                    retry_after_ms: until_ms - now_ms,
                });
            }
        }
        if let Some(&next_ms) = self.account_next_allowed_ms.get(steam_id) {
            if next_ms > now_ms {
                return Err(GateError::RateLimited {
                    scope: format!("account-pace:{steam_id}"),
                    retry_after_ms: next_ms - now_ms,
                });
            }
        }
        if let Some(&next_ms) = self.exit_next_allowed_ms.get(exit_ip) {
            if next_ms > now_ms {
                return Err(GateError::RateLimited {
                    scope: format!("exit-pace:{exit_ip}"),
                    retry_after_ms: next_ms - now_ms,
                });
            }
        }
        let acc_gap = self.min_account_gap_ms;
        let exit_gap = self.min_exit_gap_ms;
        self.account_next_allowed_ms
            .insert(steam_id.to_string(), now_ms + acc_gap);
        self.exit_next_allowed_ms
            .insert(exit_ip.to_string(), now_ms + exit_gap);
        self.total_requests_allowed += 1;
        Ok(())
    }

    fn db_insert_if_absent(&self, item: &UnifiedMarketItem) -> Result<bool, GateError> {
        let Some(ref db) = self.db else {
            return Ok(true);
        };
        let note_val = match item.last_note.as_deref() {
            Some(s) => SqlValue::Text(s),
            None => SqlValue::Null,
        };
        let changes = db
            .execute(
                "INSERT OR IGNORE INTO hub_market_queue (
                    item_key, steam_id, exit_ip, app_id, asset_id, market_hash_name,
                    target_price_minor, currency, source_worker, state,
                    created_at_ms, updated_at_ms, last_note
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                &[
                    SqlValue::Text(&item.key),
                    SqlValue::Text(&item.steam_id),
                    SqlValue::Text(&item.exit_ip),
                    SqlValue::Int(item.app_id as i64),
                    SqlValue::Text(&item.asset_id),
                    SqlValue::Text(&item.market_hash_name),
                    SqlValue::Int(item.target_price_minor as i64),
                    SqlValue::Int(item.currency as i64),
                    SqlValue::Text(&item.source_worker),
                    SqlValue::Text(item.state.as_str()),
                    SqlValue::Int(item.created_at_ms),
                    SqlValue::Int(item.updated_at_ms),
                    note_val,
                ],
            )
            .map_err(|e| GateError::Storage(e.to_string()))?;
        Ok(changes == 1)
    }

    fn db_fetch_item(&self, key: &str) -> Result<Option<UnifiedMarketItem>, GateError> {
        let Some(ref db) = self.db else {
            return Ok(self.items.get(key).cloned());
        };
        let mut stmt = db
            .prepare(
                "SELECT item_key, steam_id, exit_ip, app_id, asset_id, market_hash_name,
                        target_price_minor, currency, source_worker, state,
                        created_at_ms, updated_at_ms, last_note
                 FROM hub_market_queue
                 WHERE item_key = ?1",
            )
            .map_err(|e| GateError::Storage(e.to_string()))?;
        stmt.query_one_opt(&[SqlValue::Text(key)], |row| {
            Ok(UnifiedMarketItem {
                key: row.get_string(0)?,
                steam_id: row.get_string(1)?,
                exit_ip: row.get_string(2)?,
                app_id: row.get_i64(3)? as u32,
                asset_id: row.get_string(4)?,
                market_hash_name: row.get_string(5)?,
                target_price_minor: row.get_i64(6)? as u64,
                currency: row.get_i64(7)? as u32,
                source_worker: row.get_string(8)?,
                state: MarketItemState::parse(&row.get_string(9)?),
                created_at_ms: row.get_i64(10)?,
                updated_at_ms: row.get_i64(11)?,
                last_note: row.get_opt_string(12)?,
            })
        })
        .map_err(|e| GateError::Storage(e.to_string()))
    }

    fn db_cas_transition(
        &self,
        key: &str,
        expected_from: MarketItemState,
        new_state: MarketItemState,
        note: Option<&str>,
        now_ms: i64,
    ) -> Result<(), GateError> {
        let Some(ref db) = self.db else {
            return Ok(());
        };
        let note_val = match note {
            Some(s) => SqlValue::Text(s),
            None => SqlValue::Null,
        };
        let changes = db
            .execute(
                "UPDATE hub_market_queue
                 SET state = ?1, updated_at_ms = ?2, last_note = ?3
                 WHERE item_key = ?4 AND state = ?5",
                &[
                    SqlValue::Text(new_state.as_str()),
                    SqlValue::Int(now_ms),
                    note_val,
                    SqlValue::Text(key),
                    SqlValue::Text(expected_from.as_str()),
                ],
            )
            .map_err(|e| GateError::Storage(e.to_string()))?;
        if changes != 1 {
            return Err(GateError::InvalidTransition {
                key: key.to_string(),
                from: format!("sqlite_cas_expected:{}", expected_from.as_str()),
                to: new_state.as_str().to_string(),
            });
        }
        Ok(())
    }

    fn try_repair_queued_synthetic_hash(
        &mut self,
        item: &mut UnifiedMarketItem,
        incoming_hash: &str,
        now_ms: i64,
    ) -> Result<(), GateError> {
        let incoming_trimmed = incoming_hash.trim();
        if item.state != MarketItemState::Queued
            || !is_synthetic_market_hash_name(&item.market_hash_name)
            || is_synthetic_market_hash_name(incoming_trimmed)
        {
            return Ok(());
        }
        if let Some(ref db) = self.db {
            let changes = db
                .execute(
                    "UPDATE hub_market_queue
                     SET market_hash_name = ?1, updated_at_ms = ?2
                     WHERE item_key = ?3
                       AND state = 'queued'
                       AND (trim(market_hash_name) = '' OR instr(market_hash_name, ':') > 0)",
                    &[
                        SqlValue::Text(incoming_trimmed),
                        SqlValue::Int(now_ms),
                        SqlValue::Text(&item.key),
                    ],
                )
                .map_err(|e| GateError::Storage(e.to_string()))?;
            if changes == 1 {
                item.market_hash_name = incoming_trimmed.to_string();
                item.updated_at_ms = now_ms;
            } else if let Some(fresh) = self.db_fetch_item(&item.key)? {
                *item = fresh;
            }
        } else {
            item.market_hash_name = incoming_trimmed.to_string();
            item.updated_at_ms = now_ms;
        }
        Ok(())
    }
}

fn is_synthetic_market_hash_name(hash: &str) -> bool {
    let trimmed = hash.trim();
    trimmed.is_empty() || trimmed.contains(':')
}

pub struct SteamCommunityGate {
    inner: Mutex<GateInner>,
}

impl SteamCommunityGate {
    /// Pure in-memory synthetic gate (used only in offline demo/unit tests without `data_dir`).
    pub fn new(min_account_gap_ms: i64, min_exit_gap_ms: i64) -> Self {
        Self {
            inner: Mutex::new(GateInner {
                _owner_lock: None,
                db: None,
                allow_synthetic_progression: true,
                min_account_gap_ms: min_account_gap_ms.max(0),
                min_exit_gap_ms: min_exit_gap_ms.max(0),
                active_market_apps: BTreeMap::new(),
                account_next_allowed_ms: BTreeMap::new(),
                exit_next_allowed_ms: BTreeMap::new(),
                account_backoffs: BTreeMap::new(),
                exit_backoffs: BTreeMap::new(),
                total_requests_allowed: 0,
                total_429_reports: 0,
                blocked_by_shared_backoff: 0,
                confirmation_fetches_executed: 0,
                confirmations_approved_total: 0,
                coalesced_confirmations_saved: 0,
                recovered_in_flight_blocked: 0,
                items: BTreeMap::new(),
            }),
        }
    }

    /// Opens SQLite WAL write-ahead persistence for cross-worker market queue.
    /// Acquires an exclusive OS lockfile (`hub-core.lock`) beside `db_path` FIRST so two
    /// instances can never overlap or corrupt startup recovery.
    /// Any lingering `in_flight` rows from a prior crash are immediately promoted
    /// to `blocked_unknown` on startup and NEVER auto-retried.
    /// Synthetic progression is strictly DISABLED on persistent SQLite databases.
    pub fn open_with_sqlite(
        db_path: &Path,
        min_account_gap_ms: i64,
        min_exit_gap_ms: i64,
        now_ms: i64,
    ) -> Result<Self, GateError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| GateError::Storage(e.to_string()))?;
        }
        let lock_path = db_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("hub-core.lock");
        let owner_lock = AccountLeaseGuard::acquire_native(&lock_path)
            .map_err(|e| GateError::Storage(format!("exclusive db owner lock failed: {e}")))?;

        let db = SqliteConnection::open_readwrite_create(db_path)
            .map_err(|e| GateError::Storage(e.to_string()))?;
        db.exec_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS hub_market_queue (
                 item_key TEXT PRIMARY KEY,
                 steam_id TEXT NOT NULL,
                 exit_ip TEXT NOT NULL,
                 app_id INTEGER NOT NULL,
                 asset_id TEXT NOT NULL,
                 market_hash_name TEXT NOT NULL,
                 target_price_minor INTEGER NOT NULL,
                 currency INTEGER NOT NULL,
                 source_worker TEXT NOT NULL,
                 state TEXT NOT NULL,
                 created_at_ms INTEGER NOT NULL,
                 updated_at_ms INTEGER NOT NULL,
                 last_note TEXT
             );
             CREATE TABLE IF NOT EXISTS hub_market_audit_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 item_key TEXT NOT NULL,
                 from_state TEXT NOT NULL,
                 to_state TEXT NOT NULL,
                 evidence_note TEXT NOT NULL,
                 resolved_at_ms INTEGER NOT NULL
             );
             CREATE TRIGGER IF NOT EXISTS trg_hub_market_audit_no_update
                 BEFORE UPDATE ON hub_market_audit_log
                 BEGIN
                     SELECT RAISE(ABORT, 'hub_market_audit_log is append-only');
                 END;
             CREATE TRIGGER IF NOT EXISTS trg_hub_market_audit_no_delete
                 BEFORE DELETE ON hub_market_audit_log
                 BEGIN
                     SELECT RAISE(ABORT, 'hub_market_audit_log is append-only');
                 END;
             CREATE INDEX IF NOT EXISTS idx_hub_market_state ON hub_market_queue(state);
             CREATE INDEX IF NOT EXISTS idx_hub_market_steam_app ON hub_market_queue(steam_id, app_id);",
        )
        .map_err(|e| GateError::Storage(e.to_string()))?;

        // Startup crash-recovery invariant inside BEGIN IMMEDIATE tx:
        // append per-item audit rows FIRST, then promote lingering `in_flight` -> `blocked_unknown`.
        let tx = db
            .begin_immediate()
            .map_err(|e| GateError::Storage(e.to_string()))?;
        tx.execute(
            "INSERT INTO hub_market_audit_log (item_key, from_state, to_state, evidence_note, resolved_at_ms)
             SELECT item_key, 'in_flight', 'blocked_unknown', 'recovered_in_flight_on_startup_blocked_unknown', ?1
             FROM hub_market_queue
             WHERE state = 'in_flight'",
            &[SqlValue::Int(now_ms)],
        )
        .map_err(|e| GateError::Storage(e.to_string()))?;
        let recovered = tx
            .execute(
                "UPDATE hub_market_queue
                 SET state = 'blocked_unknown',
                     updated_at_ms = ?1,
                     last_note = 'recovered_in_flight_on_startup_blocked_unknown'
                 WHERE state = 'in_flight'",
                &[SqlValue::Int(now_ms)],
            )
            .map_err(|e| GateError::Storage(e.to_string()))? as u64;
        tx.commit().map_err(|e| GateError::Storage(e.to_string()))?;

        let mut stmt = db
            .prepare(
                "SELECT item_key, steam_id, exit_ip, app_id, asset_id, market_hash_name,
                        target_price_minor, currency, source_worker, state,
                        created_at_ms, updated_at_ms, last_note
                 FROM hub_market_queue
                 ORDER BY created_at_ms ASC, item_key ASC",
            )
            .map_err(|e| GateError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map(&[], |row| {
                Ok(UnifiedMarketItem {
                    key: row.get_string(0)?,
                    steam_id: row.get_string(1)?,
                    exit_ip: row.get_string(2)?,
                    app_id: row.get_i64(3)? as u32,
                    asset_id: row.get_string(4)?,
                    market_hash_name: row.get_string(5)?,
                    target_price_minor: row.get_i64(6)? as u64,
                    currency: row.get_i64(7)? as u32,
                    source_worker: row.get_string(8)?,
                    state: MarketItemState::parse(&row.get_string(9)?),
                    created_at_ms: row.get_i64(10)?,
                    updated_at_ms: row.get_i64(11)?,
                    last_note: row.get_opt_string(12)?,
                })
            })
            .map_err(|e| GateError::Storage(e.to_string()))?;
        drop(stmt);

        let mut items = BTreeMap::new();
        for it in rows {
            items.insert(it.key.clone(), it);
        }

        Ok(Self {
            inner: Mutex::new(GateInner {
                _owner_lock: Some(owner_lock),
                db: Some(db),
                allow_synthetic_progression: false,
                min_account_gap_ms: min_account_gap_ms.max(0),
                min_exit_gap_ms: min_exit_gap_ms.max(0),
                active_market_apps: BTreeMap::new(),
                account_next_allowed_ms: BTreeMap::new(),
                exit_next_allowed_ms: BTreeMap::new(),
                account_backoffs: BTreeMap::new(),
                exit_backoffs: BTreeMap::new(),
                total_requests_allowed: 0,
                total_429_reports: 0,
                blocked_by_shared_backoff: 0,
                confirmation_fetches_executed: 0,
                confirmations_approved_total: 0,
                coalesced_confirmations_saved: 0,
                recovered_in_flight_blocked: recovered,
                items,
            }),
        })
    }

    pub fn make_key(steam_id: &str, app_id: u32, asset_id: &str) -> String {
        format!("{steam_id}:{app_id}:{asset_id}")
    }

    pub fn register_market_app(&self, owner_id: &str, app_id: u32) {
        if app_id > 0 && !owner_id.is_empty() {
            self.inner
                .lock()
                .unwrap()
                .active_market_apps
                .entry(app_id)
                .or_default()
                .insert(owner_id.to_string());
        }
    }

    pub fn unregister_market_app(&self, owner_id: &str, app_id: u32) {
        let mut st = self.inner.lock().unwrap();
        let mut empty = false;
        if let Some(owners) = st.active_market_apps.get_mut(&app_id) {
            owners.remove(owner_id);
            empty = owners.is_empty();
        }
        if empty {
            st.active_market_apps.remove(&app_id);
        }
    }

    pub fn try_acquire_slot(
        &self,
        steam_id: &str,
        exit_ip: &str,
        now_ms: i64,
    ) -> Result<(), GateError> {
        self.inner
            .lock()
            .unwrap()
            .try_acquire_slot_locked(steam_id, exit_ip, now_ms)
    }

    pub fn record_429(
        &self,
        steam_id: &str,
        exit_ip: &str,
        retry_after_secs: u64,
        reason: &str,
        now_ms: i64,
    ) {
        let mut st = self.inner.lock().unwrap();
        let clamped_secs = retry_after_secs.clamp(5, 3600) as i64;
        let until_ms = now_ms + clamped_secs * 1_000;
        st.total_429_reports += 1;
        let acc = st
            .account_backoffs
            .entry(steam_id.to_string())
            .or_insert(BackoffState {
                until_ms,
                reason: reason.to_string(),
            });
        if until_ms > acc.until_ms {
            acc.until_ms = until_ms;
            acc.reason = reason.to_string();
        }
        let ex = st
            .exit_backoffs
            .entry(exit_ip.to_string())
            .or_insert(BackoffState {
                until_ms,
                reason: reason.to_string(),
            });
        if until_ms > ex.until_ms {
            ex.until_ms = until_ms;
            ex.reason = reason.to_string();
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_asset(
        &self,
        worker_id: &str,
        readonly_probe: bool,
        steam_id: &str,
        exit_ip: &str,
        app_id: u32,
        asset_id: &str,
        market_hash_name: &str,
        target_price_minor: u64,
        currency: u32,
        now_ms: i64,
    ) -> Result<(UnifiedMarketItem, bool, usize), GateError> {
        if readonly_probe {
            return Err(GateError::ReadonlyPluginForbidden(worker_id.to_string()));
        }
        let key = Self::make_key(steam_id, app_id, asset_id);
        let mut st = self.inner.lock().unwrap();
        if let Some(mut existing) = st.items.get(&key).cloned() {
            st.try_repair_queued_synthetic_hash(&mut existing, market_hash_name, now_ms)?;
            st.items.insert(key, existing.clone());
            let depth = st.items.len();
            return Ok((existing, true, depth));
        }
        // Check durable on-disk store BEFORE price validation so retrying an existing item
        // always returns the authoritative persisted record even if the retry passed 0.
        if let Some(mut auth_item) = st.db_fetch_item(&key)? {
            st.try_repair_queued_synthetic_hash(&mut auth_item, market_hash_name, now_ms)?;
            st.items.insert(key, auth_item.clone());
            let depth = st.items.len();
            return Ok((auth_item, true, depth));
        }
        // `target_price_minor == 0` is explicitly allowed for new unquoted assets (defers to
        // host-side live valuation at sell time).
        if target_price_minor > MAX_TARGET_PRICE_MINOR {
            return Err(GateError::InvalidPrice(target_price_minor));
        }
        let item = UnifiedMarketItem {
            key: key.clone(),
            steam_id: steam_id.to_string(),
            exit_ip: exit_ip.to_string(),
            app_id,
            asset_id: asset_id.to_string(),
            market_hash_name: market_hash_name.to_string(),
            target_price_minor,
            currency,
            source_worker: worker_id.to_string(),
            state: MarketItemState::Queued,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            last_note: None,
        };
        // INSERT OR IGNORE ensures an existing on-disk row (e.g. `blocked_unknown`) can NEVER
        // be overwritten back to `queued`.
        let inserted = st.db_insert_if_absent(&item)?;
        if !inserted {
            let mut auth_item = st
                .db_fetch_item(&key)?
                .ok_or_else(|| GateError::ItemNotFound(key.clone()))?;
            st.try_repair_queued_synthetic_hash(&mut auth_item, market_hash_name, now_ms)?;
            st.items.insert(key, auth_item.clone());
            let depth = st.items.len();
            return Ok((auth_item, true, depth));
        }
        st.items.insert(key, item.clone());
        let depth = st.items.len();
        Ok((item, false, depth))
    }

    pub fn begin_listing_intent(&self, key: &str, now_ms: i64) -> Result<(), GateError> {
        let mut st = self.inner.lock().unwrap();
        let existing = st
            .items
            .get(key)
            .cloned()
            .ok_or_else(|| GateError::ItemNotFound(key.to_string()))?;
        if existing.state != MarketItemState::Queued {
            return Err(GateError::InvalidTransition {
                key: key.to_string(),
                from: existing.state.as_str().to_string(),
                to: MarketItemState::InFlight.as_str().to_string(),
            });
        }
        st.try_acquire_slot_locked(&existing.steam_id, &existing.exit_ip, now_ms)?;
        let note = "write_intent_in_flight";
        // SQLite-authoritative CAS (`WHERE item_key = ? AND state = 'queued'`) BEFORE returning Ok
        st.db_cas_transition(
            key,
            MarketItemState::Queued,
            MarketItemState::InFlight,
            Some(note),
            now_ms,
        )?;
        let mut updated = existing;
        updated.state = MarketItemState::InFlight;
        updated.updated_at_ms = now_ms;
        updated.last_note = Some(note.into());
        st.items.insert(key.to_string(), updated);
        Ok(())
    }

    pub fn finish_listing_submit(
        &self,
        key: &str,
        awaiting_2fa: bool,
        unknown_outcome: bool,
        note: Option<String>,
        now_ms: i64,
    ) -> Result<UnifiedMarketItem, GateError> {
        let mut st = self.inner.lock().unwrap();
        let mut updated = st
            .items
            .get(key)
            .cloned()
            .ok_or_else(|| GateError::ItemNotFound(key.to_string()))?;
        if updated.state != MarketItemState::InFlight {
            return Err(GateError::InvalidTransition {
                key: key.to_string(),
                from: updated.state.as_str().to_string(),
                to: "finish_listing_submit".into(),
            });
        }
        let target = if unknown_outcome {
            MarketItemState::BlockedUnknown
        } else if awaiting_2fa {
            MarketItemState::Awaiting2fa
        } else {
            MarketItemState::Listed
        };
        st.db_cas_transition(
            key,
            MarketItemState::InFlight,
            target,
            note.as_deref(),
            now_ms,
        )?;
        updated.state = target;
        updated.updated_at_ms = now_ms;
        updated.last_note = note;
        st.items.insert(key.to_string(), updated.clone());
        Ok(updated)
    }

    /// Audited CAS resolution exit for `blocked_unknown` items after authoritative readback.
    /// Preserves the original intent record and appends an immutable `hub_market_audit_log` row;
    /// NEVER transitions `blocked_unknown` back to `queued` on the same intent key.
    pub fn resolve_blocked_unknown(
        &self,
        key: &str,
        target_state: MarketItemState,
        evidence_note: &str,
        now_ms: i64,
    ) -> Result<UnifiedMarketItem, GateError> {
        let trimmed = evidence_note.trim();
        if trimmed.len() < 8 {
            return Err(GateError::MissingEvidence);
        }
        if !matches!(
            target_state,
            MarketItemState::Listed | MarketItemState::CancelledUnlisted
        ) {
            return Err(GateError::InvalidTransition {
                key: key.to_string(),
                from: MarketItemState::BlockedUnknown.as_str().to_string(),
                to: target_state.as_str().to_string(),
            });
        }
        let mut st = self.inner.lock().unwrap();
        let mut updated = st
            .items
            .get(key)
            .cloned()
            .ok_or_else(|| GateError::ItemNotFound(key.to_string()))?;
        if updated.state != MarketItemState::BlockedUnknown {
            return Err(GateError::InvalidTransition {
                key: key.to_string(),
                from: updated.state.as_str().to_string(),
                to: target_state.as_str().to_string(),
            });
        }
        let formatted_note = format!("resolved_cas: {trimmed}");
        if let Some(ref db) = st.db {
            let tx = db
                .begin_immediate()
                .map_err(|e| GateError::Storage(e.to_string()))?;
            let changes = tx
                .execute(
                    "UPDATE hub_market_queue
                     SET state = ?1, updated_at_ms = ?2, last_note = ?3
                     WHERE item_key = ?4 AND state = 'blocked_unknown'",
                    &[
                        SqlValue::Text(target_state.as_str()),
                        SqlValue::Int(now_ms),
                        SqlValue::Text(&formatted_note),
                        SqlValue::Text(key),
                    ],
                )
                .map_err(|e| GateError::Storage(e.to_string()))?;
            if changes != 1 {
                return Err(GateError::InvalidTransition {
                    key: key.to_string(),
                    from: "sqlite_cas_expected:blocked_unknown".into(),
                    to: target_state.as_str().to_string(),
                });
            }
            tx.execute(
                "INSERT INTO hub_market_audit_log (
                    item_key, from_state, to_state, evidence_note, resolved_at_ms
                ) VALUES (?1, 'blocked_unknown', ?2, ?3, ?4)",
                &[
                    SqlValue::Text(key),
                    SqlValue::Text(target_state.as_str()),
                    SqlValue::Text(trimmed),
                    SqlValue::Int(now_ms),
                ],
            )
            .map_err(|e| GateError::Storage(e.to_string()))?;
            tx.commit().map_err(|e| GateError::Storage(e.to_string()))?;
        }
        updated.state = target_state;
        updated.updated_at_ms = now_ms;
        updated.last_note = Some(formatted_note);
        st.items.insert(key.to_string(), updated.clone());
        Ok(updated)
    }

    pub fn drain_queued_paced(&self, now_ms: i64) -> Result<usize, GateError> {
        let queued_keys: Vec<String> = {
            let st = self.inner.lock().unwrap();
            if !st.allow_synthetic_progression {
                return Err(GateError::SyntheticDisabledInLiveMode);
            }
            st.items
                .values()
                .filter(|it| it.state == MarketItemState::Queued)
                .map(|it| it.key.clone())
                .collect()
        };
        let mut advanced = 0usize;
        for key in queued_keys {
            if self.begin_listing_intent(&key, now_ms).is_ok()
                && self
                    .finish_listing_submit(
                        &key,
                        true,
                        false,
                        Some("paced_submit_awaiting_2fa".into()),
                        now_ms,
                    )
                    .is_ok()
            {
                advanced += 1;
            }
        }
        Ok(advanced)
    }

    /// Coalesced 2FA sweep: strictly fail-closed when persistent/live ledger is active (until
    /// real Steam Mobile Confirmation readback is wired), holds lock across pending-check and
    /// rate-limit slot acquisition (zero TOCTOU), and commits all SQLite updates atomically.
    pub fn run_coalesced_2fa_sweep(
        &self,
        steam_id: &str,
        exit_ip: &str,
        now_ms: i64,
    ) -> Result<Option<CoalescedSweepReport>, GateError> {
        let mut st = self.inner.lock().unwrap();
        if !st.allow_synthetic_progression {
            return Err(GateError::SyntheticDisabledInLiveMode);
        }
        let pending_keys: Vec<(String, u32)> = st
            .items
            .values()
            .filter(|it| it.steam_id == steam_id && it.state == MarketItemState::Awaiting2fa)
            .map(|it| (it.key.clone(), it.app_id))
            .collect();
        if pending_keys.is_empty() {
            return Ok(None);
        }
        st.try_acquire_slot_locked(steam_id, exit_ip, now_ms)?;

        let mut approved = Vec::with_capacity(pending_keys.len());
        let mut app_set = BTreeSet::new();
        if let Some(ref db) = st.db {
            let tx = db
                .begin_immediate()
                .map_err(|e| GateError::Storage(e.to_string()))?;
            for (k, app_id) in &pending_keys {
                let changes = tx
                    .execute(
                        "UPDATE hub_market_queue
                         SET state = 'listed', updated_at_ms = ?1, last_note = 'approved_via_coalesced_2fa'
                         WHERE item_key = ?2 AND state = 'awaiting_2fa'",
                        &[SqlValue::Int(now_ms), SqlValue::Text(k)],
                    )
                    .map_err(|e| GateError::Storage(e.to_string()))?;
                if changes == 1 {
                    approved.push(k.clone());
                    app_set.insert(*app_id);
                }
            }
            tx.commit().map_err(|e| GateError::Storage(e.to_string()))?;
        } else {
            for (k, app_id) in &pending_keys {
                approved.push(k.clone());
                app_set.insert(*app_id);
            }
        }
        for k in &approved {
            if let Some(it) = st.items.get_mut(k) {
                it.state = MarketItemState::Listed;
                it.updated_at_ms = now_ms;
                it.last_note = Some("approved_via_coalesced_2fa".into());
            }
        }
        let count = approved.len() as u64;
        let saved = count.saturating_sub(1);
        st.confirmation_fetches_executed += 1;
        st.confirmations_approved_total += count;
        st.coalesced_confirmations_saved += saved;
        Ok(Some(CoalescedSweepReport {
            steam_id: steam_id.to_string(),
            approved_keys: approved,
            app_ids_covered: app_set.into_iter().collect(),
            community_calls_made: 1,
            calls_saved: saved,
        }))
    }

    pub fn list_items(&self, app_id_filter: Option<u32>) -> Vec<UnifiedMarketItem> {
        let st = self.inner.lock().unwrap();
        st.items
            .values()
            .filter(|it| app_id_filter.is_none_or(|f| it.app_id == f))
            .cloned()
            .collect()
    }

    pub fn list_queued_items(&self) -> Vec<UnifiedMarketItem> {
        let st = self.inner.lock().unwrap();
        st.items
            .values()
            .filter(|it| it.state == MarketItemState::Queued)
            .cloned()
            .collect()
    }

    /// Reconciles `queued` items in `hub_market_queue` to terminal `listed` or
    /// `cancelled_unlisted` states based on authoritative per-account ledger readback.
    /// Strictly CAS-scoped to `state = 'queued'` so `in_flight` and `blocked_unknown` rows
    /// are never mutated.
    pub fn sync_queued_items_from_ledger(
        &self,
        updates: &[(String, MarketItemState, Option<String>, String)],
        now_ms: i64,
    ) -> Result<usize, GateError> {
        if updates.is_empty() {
            return Ok(0);
        }
        let mut st = self.inner.lock().unwrap();
        let mut valid: Vec<(&str, MarketItemState, Option<&str>, &str)> = Vec::new();
        for (key, target_state, hash_opt, note) in updates {
            if !matches!(
                target_state,
                MarketItemState::Listed | MarketItemState::CancelledUnlisted
            ) {
                continue;
            }
            if st
                .items
                .get(key)
                .is_some_and(|it| it.state == MarketItemState::Queued)
            {
                let clean_hash = hash_opt
                    .as_deref()
                    .map(str::trim)
                    .filter(|h| !h.is_empty() && !h.contains(':'));
                valid.push((key.as_str(), *target_state, clean_hash, note.as_str()));
            }
        }
        if valid.is_empty() {
            return Ok(0);
        }
        let mut applied_indices = Vec::with_capacity(valid.len());
        if let Some(ref db) = st.db {
            let tx = db
                .begin_immediate()
                .map_err(|e| GateError::Storage(e.to_string()))?;
            for (idx, (key, target_state, clean_hash, note)) in valid.iter().enumerate() {
                let changes = if let Some(hash) = clean_hash {
                    tx.execute(
                        "UPDATE hub_market_queue
                         SET state = ?1,
                             updated_at_ms = ?2,
                             last_note = ?3,
                             market_hash_name = CASE
                                 WHEN trim(market_hash_name) = '' OR instr(market_hash_name, ':') > 0
                                 THEN ?4
                                 ELSE market_hash_name
                             END
                         WHERE item_key = ?5 AND state = 'queued'",
                        &[
                            SqlValue::Text(target_state.as_str()),
                            SqlValue::Int(now_ms),
                            SqlValue::Text(note),
                            SqlValue::Text(hash),
                            SqlValue::Text(key),
                        ],
                    )
                    .map_err(|e| GateError::Storage(e.to_string()))?
                } else {
                    tx.execute(
                        "UPDATE hub_market_queue
                         SET state = ?1, updated_at_ms = ?2, last_note = ?3
                         WHERE item_key = ?4 AND state = 'queued'",
                        &[
                            SqlValue::Text(target_state.as_str()),
                            SqlValue::Int(now_ms),
                            SqlValue::Text(note),
                            SqlValue::Text(key),
                        ],
                    )
                    .map_err(|e| GateError::Storage(e.to_string()))?
                };
                if changes == 1 {
                    applied_indices.push(idx);
                }
            }
            tx.commit().map_err(|e| GateError::Storage(e.to_string()))?;
        } else {
            applied_indices.extend(0..valid.len());
        }
        let applied_count = applied_indices.len();
        for idx in applied_indices {
            let (key, target_state, clean_hash, note) = valid[idx];
            if let Some(it) = st.items.get_mut(key) {
                it.state = target_state;
                it.updated_at_ms = now_ms;
                it.last_note = Some(note.to_string());
                if let Some(hash) = clean_hash {
                    if it.market_hash_name.trim().is_empty() || it.market_hash_name.contains(':') {
                        it.market_hash_name = hash.to_string();
                    }
                }
            }
        }
        Ok(applied_count)
    }

    pub fn metrics_snapshot(&self, now_ms: i64) -> GateMetricsSnapshot {
        let st = self.inner.lock().unwrap();
        let active_account_backoffs = st
            .account_backoffs
            .iter()
            .filter(|(_, b)| b.until_ms > now_ms)
            .map(|(k, b)| BackoffEntryView {
                key: k.clone(),
                remaining_ms: b.until_ms - now_ms,
                last_reason: b.reason.clone(),
            })
            .collect();
        let active_exit_backoffs = st
            .exit_backoffs
            .iter()
            .filter(|(_, b)| b.until_ms > now_ms)
            .map(|(k, b)| BackoffEntryView {
                key: k.clone(),
                remaining_ms: b.until_ms - now_ms,
                last_reason: b.reason.clone(),
            })
            .collect();
        GateMetricsSnapshot {
            total_requests_allowed: st.total_requests_allowed,
            total_429_reports: st.total_429_reports,
            blocked_by_shared_backoff: st.blocked_by_shared_backoff,
            confirmation_fetches_executed: st.confirmation_fetches_executed,
            confirmations_approved_total: st.confirmations_approved_total,
            coalesced_confirmations_saved: st.coalesced_confirmations_saved,
            recovered_in_flight_blocked: st.recovered_in_flight_blocked,
            active_market_app_ids: st.active_market_apps.keys().copied().collect(),
            active_account_backoffs,
            active_exit_backoffs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_ipc::{APP_ID_A3, APP_ID_TBH};
    use std::path::PathBuf;

    #[test]
    fn readonly_probe_plugin_is_strictly_blocked_from_market_writes() {
        let gate = SteamCommunityGate::new(0, 0);
        let err = gate
            .enqueue_asset(
                "worker-tbh-probe",
                true,
                "76561198000000001",
                "10.0.0.1",
                APP_ID_TBH,
                "asset-1",
                "Box",
                10,
                1,
                1000,
            )
            .unwrap_err();
        assert!(matches!(err, GateError::ReadonlyPluginForbidden(_)));
    }

    #[test]
    fn sqlite_wal_exclusive_lock_crash_recovery_and_immutable_cas_audit() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(".private/tmp/gate_wal_sec_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("hub-market-queue.sqlite");

        let key = {
            let gate = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1000).unwrap();

            // Second concurrent open on same data_dir MUST fail immediately (exclusive owner lock)
            assert!(
                SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1000).is_err(),
                "second concurrent open on same SQLite dir must fail"
            );

            // Synthetic drain & synthetic sweep MUST fail-closed on persistent SQLite DB
            assert!(matches!(
                gate.drain_queued_paced(1001),
                Err(GateError::SyntheticDisabledInLiveMode)
            ));
            assert!(matches!(
                gate.run_coalesced_2fa_sweep("76561198000000001", "10.0.0.1", 1001),
                Err(GateError::SyntheticDisabledInLiveMode)
            ));

            let (item, dup, _) = gate
                .enqueue_asset(
                    "worker-a3",
                    false,
                    "76561198000000001",
                    "10.0.0.1",
                    APP_ID_A3,
                    "asset-crash-1",
                    "Abyss Pet",
                    25,
                    1,
                    1001,
                )
                .unwrap();
            assert!(!dup);
            gate.begin_listing_intent(&item.key, 1002).unwrap();
            item.key
        };

        // Reopen on restart -> lingering `in_flight` MUST become `blocked_unknown`, NEVER auto-retried!
        let gate2 = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 2000).unwrap();
        let m = gate2.metrics_snapshot(2000);
        assert_eq!(m.recovered_in_flight_blocked, 1);
        let items = gate2.list_items(Some(APP_ID_A3));
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].state, MarketItemState::BlockedUnknown);

        // Re-enqueue of same key must NEVER overwrite blocked_unknown back to queued
        let (re_item, dup2, _) = gate2
            .enqueue_asset(
                "worker-a3",
                false,
                "76561198000000001",
                "10.0.0.1",
                APP_ID_A3,
                "asset-crash-1",
                "Abyss Pet",
                25,
                1,
                2005,
            )
            .unwrap();
        assert!(dup2);
        assert_eq!(re_item.state, MarketItemState::BlockedUnknown);

        // Blind retry & direct blocked_unknown -> Queued MUST be rejected
        assert!(gate2.begin_listing_intent(&key, 2006).is_err());
        assert!(matches!(
            gate2.resolve_blocked_unknown(
                &key,
                MarketItemState::Queued,
                "attempt_requeue_must_fail",
                2007
            ),
            Err(GateError::InvalidTransition { .. })
        ));

        // Short/empty evidence note rejected
        assert!(matches!(
            gate2.resolve_blocked_unknown(&key, MarketItemState::Listed, "short", 2010),
            Err(GateError::MissingEvidence)
        ));

        // Terminal CAS resolution with authoritative evidence succeeds and records audit row
        let resolved = gate2
            .resolve_blocked_unknown(
                &key,
                MarketItemState::Listed,
                "confirmed_in_steam_activelistings_id=999",
                2011,
            )
            .unwrap();
        assert_eq!(resolved.state, MarketItemState::Listed);

        drop(gate2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shared_429_and_coalesced_2fa_invariants() {
        let gate = SteamCommunityGate::new(0, 0);
        let sid = "76561198000000001";
        let exit = "198.51.100.10";
        let (a3_item, _, _) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "a1", "Pet A3", 11, 1, 1000)
            .unwrap();
        let (other_item, _, _) = gate
            .enqueue_asset("worker-a4", false, sid, exit, 999999, "a2", "Gem A4", 15, 1, 1001)
            .unwrap();
        gate.begin_listing_intent(&a3_item.key, 1002).unwrap();
        gate.finish_listing_submit(&a3_item.key, true, false, None, 1003)
            .unwrap();
        gate.begin_listing_intent(&other_item.key, 1004).unwrap();
        gate.finish_listing_submit(&other_item.key, true, false, None, 1005)
            .unwrap();

        gate.record_429(sid, exit, 60, "test_429", 1010);
        assert!(matches!(
            gate.run_coalesced_2fa_sweep(sid, exit, 1020),
            Err(GateError::RateLimited { .. })
        ));

        let rep = gate
            .run_coalesced_2fa_sweep(sid, exit, 1010 + 61_000)
            .unwrap()
            .expect("sweep report");
        assert_eq!(rep.approved_keys.len(), 2);
        assert_eq!(rep.community_calls_made, 1);
        assert_eq!(rep.calls_saved, 1);
    }

    #[test]
    fn enqueue_asset_allows_zero_price_and_dedups_existing_before_price_check() {
        let dir = std::env::temp_dir().join(format!(
            "platform_gate_zero_price_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("gate.sqlite");

        let gate = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1000).unwrap();
        let sid = "76561198000000042";
        let exit = "198.51.100.42";

        // (a) New unquoted asset with target_price_minor == 0 succeeds (defers to host valuation)
        let (unquoted, dedup0, depth0) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "asset-unquoted", "Bread 0", 0, 1, 1000)
            .unwrap();
        assert!(!dedup0);
        assert_eq!(depth0, 1);
        assert_eq!(unquoted.target_price_minor, 0);

        // (b) Existing priced asset (85) retried with 0 returns authoritative 85 deduplicated
        let (priced, dedup1, _) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "asset-priced", "Bread 85", 85, 1, 1001)
            .unwrap();
        assert!(!dedup1);
        assert_eq!(priced.target_price_minor, 85);

        let (retry_mem, dedup_mem, _) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "asset-priced", "Bread 85", 0, 1, 1002)
            .unwrap();
        assert!(dedup_mem);
        assert_eq!(retry_mem.key, priced.key);
        assert_eq!(retry_mem.target_price_minor, 85);

        // Also verify durable SQLite lookup path after restart (even with out-of-range price on retry)
        drop(gate);
        let gate2 = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1003).unwrap();
        let (retry_disk, dedup_disk, _) = gate2
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "asset-priced", "Bread 85", 0, 1, 1003)
            .unwrap();
        assert!(dedup_disk);
        assert_eq!(retry_disk.key, priced.key);
        assert_eq!(retry_disk.target_price_minor, 85);

        // Still rejects absurdly large prices for brand-new items
        assert!(matches!(
            gate2.enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "asset-huge",
                "Bread Huge",
                MAX_TARGET_PRICE_MINOR + 1,
                1,
                1004,
            ),
            Err(GateError::InvalidPrice(_))
        ));

        drop(gate2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn enqueue_asset_repairs_synthetic_hash_only_while_queued() {
        let dir = std::env::temp_dir().join(format!(
            "platform_gate_repair_hash_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("gate.sqlite");

        let gate = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1000).unwrap();
        let sid = "76561198000000099";
        let exit = "198.51.100.99";

        // 1. Seed a legacy synthetic `:` hash row in `queued` state.
        let (seed, dedup0, depth0) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100001",
                "monster:inst-1",
                0,
                1,
                1000,
            )
            .unwrap();
        assert!(!dedup0);
        assert_eq!(depth0, 1);
        assert_eq!(seed.market_hash_name, "monster:inst-1");
        assert_eq!(seed.state, MarketItemState::Queued);

        // 2. Redelivering another synthetic hash does NOT overwrite it.
        let (still_syn, dedup_syn, depth_syn) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100001",
                "monster:inst-2",
                0,
                1,
                1001,
            )
            .unwrap();
        assert!(dedup_syn);
        assert_eq!(depth_syn, 1);
        assert_eq!(still_syn.market_hash_name, "monster:inst-1");

        // 3. Redelivering a valid non-synthetic hash atomically repairs the queued row (still dedup=true, depth=1).
        let (repaired, dedup_rep, depth_rep) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100001",
                "Superior Noxrea",
                0,
                1,
                1002,
            )
            .unwrap();
        assert!(dedup_rep);
        assert_eq!(depth_rep, 1);
        assert_eq!(repaired.state, MarketItemState::Queued);
        assert_eq!(repaired.market_hash_name, "Superior Noxrea");

        // 4. An already-real hash is NEVER overwritten by another real hash.
        let (kept_real, dedup_real, depth_real) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100001",
                "Different Monster",
                0,
                1,
                1003,
            )
            .unwrap();
        assert!(dedup_real);
        assert_eq!(depth_real, 1);
        assert_eq!(kept_real.market_hash_name, "Superior Noxrea");

        // 5. A non-queued (`in_flight`) synthetic row is NEVER overwritten!
        let (dispatched, _, _) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100002",
                "monster:inst-dispatched",
                50,
                1,
                1004,
            )
            .unwrap();
        gate.begin_listing_intent(&dispatched.key, 1005).unwrap();
        let (unchanged_inflight, dedup_if, _) = gate
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100002",
                "Superior Noxrea",
                50,
                1,
                1006,
            )
            .unwrap();
        assert!(dedup_if);
        assert_eq!(unchanged_inflight.state, MarketItemState::InFlight);
        assert_eq!(
            unchanged_inflight.market_hash_name,
            "monster:inst-dispatched"
        );

        // 6. Reopen SQLite to confirm persistence of the repaired hash AND non-queued preservation.
        drop(gate);
        let gate2 = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1010).unwrap();
        let (persisted_repaired, dedup_p1, _) = gate2
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100001",
                "Ignored Name",
                0,
                1,
                1011,
            )
            .unwrap();
        assert!(dedup_p1);
        assert_eq!(persisted_repaired.market_hash_name, "Superior Noxrea");

        // `100002` was recovered from `in_flight` -> `blocked_unknown` on reopen; must NOT be overwritten.
        let (persisted_blocked, dedup_p2, _) = gate2
            .enqueue_asset(
                "worker-a3",
                false,
                sid,
                exit,
                APP_ID_A3,
                "100002",
                "Superior Noxrea",
                50,
                1,
                1012,
            )
            .unwrap();
        assert!(dedup_p2);
        assert_eq!(persisted_blocked.state, MarketItemState::BlockedUnknown);
        assert_eq!(
            persisted_blocked.market_hash_name,
            "monster:inst-dispatched"
        );

        drop(gate2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_queued_items_from_ledger_transitions_only_queued_and_persists() {
        let dir = std::env::temp_dir().join(format!(
            "pg_sync_listed_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("hub-market-queue.sqlite");
        let gate = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1000).unwrap();
        let sid = "76561198000000099";
        let exit = "198.51.100.9";

        let (q1, _, _) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "900001", "", 0, 1, 1001)
            .unwrap();
        let (q2, _, _) = gate
            .enqueue_asset("worker-a3", false, sid, exit, APP_ID_A3, "900002", "", 0, 1, 1002)
            .unwrap();
        gate.begin_listing_intent(&q2.key, 1003).unwrap();

        assert_eq!(gate.list_queued_items().len(), 1);
        let applied = gate
            .sync_queued_items_from_ledger(
                &[
                    (
                        q1.key.clone(),
                        MarketItemState::Listed,
                        Some("Mythic Egg".to_string()),
                        "reconciled_from_account_ledger:verified_active".to_string(),
                    ),
                    (
                        q2.key.clone(),
                        MarketItemState::Listed,
                        Some("Should Not Touch".to_string()),
                        "ignored_in_flight".to_string(),
                    ),
                ],
                1005,
            )
            .unwrap();
        assert_eq!(applied, 1);
        assert!(gate.list_queued_items().is_empty());

        drop(gate);
        let gate2 = SteamCommunityGate::open_with_sqlite(&db_path, 0, 0, 1010).unwrap();
        let items = gate2.list_items(Some(APP_ID_A3));
        let r1 = items.iter().find(|i| i.key == q1.key).unwrap();
        assert_eq!(r1.state, MarketItemState::Listed);
        assert_eq!(r1.market_hash_name, "Mythic Egg");
        let r2 = items.iter().find(|i| i.key == q2.key).unwrap();
        assert_eq!(r2.state, MarketItemState::BlockedUnknown);

        drop(gate2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
