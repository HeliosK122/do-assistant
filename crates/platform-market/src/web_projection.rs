//! Non-blocking 4-second TTL disk cache & live-pool-to-TBH-API projection layer.
//!
//! Architecture & invariants:
//! - ALL disk/DPAPI/SQLite reads (`accounts.dpapi.json`, `account-network.dpapi.json`,
//!   per-account `ledger.sqlite`, legacy `session-ledger.sqlite`, `market-prices.sqlite`)
//!   run strictly inside `tokio::task::spawn_blocking` and are cached for 4 seconds.
//! - Every write/refresh route immediately invalidates the cache via `invalidate()`.
//! - Live in-memory `PoolRunSnapshot` and `DaemonSnapshot` are overlaid on every request
//!   without touching disk, keeping polling latency < 10 ms even at 100+ accounts.
//! - Strict allowlisted DTOs: never exposes credentials (`username`, `password`,
//!   `refresh_token`, `identity_secret`, cookies, JWTs) or raw filesystem paths.

use crate::daemon::{sanitize_pool_run_snapshot, sanitize_public_error, DaemonSnapshot};
use platform_pool::pool_types::session_ledger_path;
use platform_pool::market_history::aggregate_sales_summary;
use platform_pool::pool_import::{
    account_ledger_path_for_mode, guard_data_dir, is_valid_steam_id64, list_pool_accounts_readonly,
    PoolStatusReport,
};
use platform_pool::pool_types::{
    check_regular_db_file, count_local_market_baselines_for_app, market_prices_db_path_for_app,
    AccountRuntimeStatus, PoolRunSnapshot,
};
use platform_pool::statistics::{
    compute_wallet_min_export_usd_cents, convert_minor_between_currencies, load_cached_fx_snapshot,
    FxRateSnapshot,
};
use crate::web_panel::{
    block_view, build_proxy_view, checkpoint_view, is_failed_market_status, is_hold_status,
    is_ready_to_list_status, merge_checkpoint, summarize_market_records, PoolAccountBlockView,
    PoolAccountOverview, PoolAccountRuntimeView, PoolAccountsResponse, PoolMarketLedgerItem,
    PriceBaselinePublicView, DEFAULT_ANCHOR_KEY,
};
use a3_ledger::{
    get_account_wallet_cache_readonly, get_market_sales_sync_readonly, list_account_blocks,
    list_market_listings_readonly, list_market_sales_readonly,
    read_account_ledger_summary_readonly, AccountWalletCacheRecord, MarketListingLedgerRecord,
    MarketSaleLedgerRecord, MarketSalesSyncRecord, RunCheckpoint,
};
use a3_market::{load_fresh_baselines, DEFAULT_BASELINE_MAX_AGE_MS};
use a3_proxy::network_store::{AccountNetworkData, AccountNetworkStore, ManagedProxyProtocol};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const DISK_CACHE_TTL: Duration = Duration::from_secs(4);
pub const STREAM_MAX_ROWS: usize = 512;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Consolidated read-only snapshot of live pool disk state (DPAPI + SQLite).
#[derive(Debug)]
pub struct LivePoolDiskSnapshot {
    pub fetched_at: Instant,
    pub fetched_at_ms: i64,
    pub anchor_currency: i64,
    pub price_app_id: u32,
    pub live_pool_populated: bool,
    pub pool_summary: Option<PoolStatusReport>,
    pub pool_status_error: Option<String>,
    pub net_data: AccountNetworkData,
    pub net_error: Option<String>,
    pub accounts: PoolAccountsResponse,
    pub market_listings: Vec<PoolMarketLedgerItem>,
    pub market_sales: Vec<MarketSaleLedgerRecord>,
    pub sales_sync_by_profile: BTreeMap<String, MarketSalesSyncRecord>,
    pub wallet_cache_by_profile: BTreeMap<String, AccountWalletCacheRecord>,
    pub fx_snapshot: Option<FxRateSnapshot>,
    pub baselines: Vec<PriceBaselinePublicView>,
    pub baseline_count: usize,
    pub anchor_baseline: Option<PriceBaselinePublicView>,
    pub market_price_error: Option<String>,
}

impl LivePoolDiskSnapshot {
    fn empty_with_error(anchor_currency: i64, err: String) -> Self {
        Self {
            fetched_at: Instant::now(),
            fetched_at_ms: now_ms(),
            anchor_currency,
            price_app_id: a3_market::A3_STEAM_APP_ID,
            live_pool_populated: false,
            pool_summary: None,
            pool_status_error: Some(sanitize_public_error(&err)),
            net_data: AccountNetworkData::default(),
            net_error: None,
            accounts: PoolAccountsResponse {
                accounts: Vec::new(),
                total: 0,
                bound_count: 0,
                ready_proxy_bound_count: 0,
                blocked_count: 0,
                in_flight_count: 0,
                ledger_errors: Vec::new(),
            },
            market_listings: Vec::new(),
            market_sales: Vec::new(),
            sales_sync_by_profile: BTreeMap::new(),
            wallet_cache_by_profile: BTreeMap::new(),
            fx_snapshot: None,
            baselines: Vec::new(),
            baseline_count: 0,
            anchor_baseline: None,
            market_price_error: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn empty_for_test() -> Self {
        let mut s = Self::empty_with_error(1, String::new());
        s.pool_status_error = None;
        s
    }
}

/// 4-second TTL cache for `LivePoolDiskSnapshot`, backed by `spawn_blocking` and
/// single-flight refresh locking with generation stamping to prevent stale overwrites.
pub struct LivePoolDiskCache {
    generation: std::sync::atomic::AtomicU64,
    inner: Mutex<Option<(u64, Arc<LivePoolDiskSnapshot>)>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl Default for LivePoolDiskCache {
    fn default() -> Self {
        Self {
            generation: std::sync::atomic::AtomicU64::new(0),
            inner: Mutex::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }
}

impl LivePoolDiskCache {
    pub fn invalidate(&self) {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }

    pub async fn get_or_load(
        &self,
        root: PathBuf,
        anchor_currency: i64,
        only_steam_ids: Option<Arc<BTreeSet<String>>>,
    ) -> Arc<LivePoolDiskSnapshot> {
        self.get_or_load_with_workers(root, anchor_currency, only_steam_ids, Vec::new())
            .await
    }

    pub async fn get_or_load_with_workers(
        &self,
        root: PathBuf,
        anchor_currency: i64,
        only_steam_ids: Option<Arc<BTreeSet<String>>>,
        worker_runtime_dirs: Vec<PathBuf>,
    ) -> Arc<LivePoolDiskSnapshot> {
        self.get_or_load_with_workers_for_app(
            root,
            anchor_currency,
            a3_market::A3_STEAM_APP_ID,
            only_steam_ids,
            worker_runtime_dirs,
        )
        .await
    }

    pub async fn get_or_load_with_workers_for_app(
        &self,
        root: PathBuf,
        anchor_currency: i64,
        price_app_id: u32,
        only_steam_ids: Option<Arc<BTreeSet<String>>>,
        worker_runtime_dirs: Vec<PathBuf>,
    ) -> Arc<LivePoolDiskSnapshot> {
        let cur_gen = self.generation.load(std::sync::atomic::Ordering::SeqCst);
        {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((snap_gen, snap)) = guard.as_ref() {
                if *snap_gen == cur_gen
                    && snap.fetched_at.elapsed() < DISK_CACHE_TTL
                    && snap.anchor_currency == anchor_currency
                    && snap.price_app_id == price_app_id
                {
                    return snap.clone();
                }
            }
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        for attempt in 0..2 {
            let load_gen = self.generation.load(std::sync::atomic::Ordering::SeqCst);
            {
                let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((snap_gen, snap)) = guard.as_ref() {
                    if *snap_gen == load_gen
                        && snap.fetched_at.elapsed() < DISK_CACHE_TTL
                        && snap.anchor_currency == anchor_currency
                        && snap.price_app_id == price_app_id
                    {
                        return snap.clone();
                    }
                }
            }

            let root_clone = root.clone();
            let scope_clone = only_steam_ids.clone();
            let worker_dirs_clone = worker_runtime_dirs.clone();
            let loaded = tokio::task::spawn_blocking(move || {
                load_live_pool_disk_snapshot_scoped_with_workers_for_app(
                    &root_clone,
                    anchor_currency,
                    price_app_id,
                    scope_clone.as_deref(),
                    &worker_dirs_clone,
                )
            })
            .await
            .unwrap_or_else(|e| {
                LivePoolDiskSnapshot::empty_with_error(
                    anchor_currency,
                    format!("blocking disk snapshot task panicked: {e}"),
                )
            });

            let arc = Arc::new(loaded);
            let after_gen = self.generation.load(std::sync::atomic::Ordering::SeqCst);
            if after_gen == load_gen {
                let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some((load_gen, arc.clone()));
                return arc;
            }
            if attempt == 1 {
                // Invalidated again mid-load: return without caching stale snapshot.
                return arc;
            }
        }
        unreachable!("loop returns on attempt 0 or 1")
    }
}

fn profile_in_steam_scope(profile_or_sid: &str, scope: &BTreeSet<String>) -> bool {
    let trimmed = profile_or_sid.trim();
    if scope.contains(trimmed) {
        return true;
    }
    if let Some(sid) = trimmed.strip_prefix("m-") {
        return scope.contains(sid);
    }
    if let Some(sid) = trimmed.strip_prefix("lite:") {
        return scope.contains(sid);
    }
    false
}

/// Runs inside `tokio::task::spawn_blocking`. Reads DPAPI stores & SQLite ledgers in a single pass.
pub fn load_live_pool_disk_snapshot(
    data_dir: &Path,
    anchor_currency: i64,
) -> LivePoolDiskSnapshot {
    load_live_pool_disk_snapshot_scoped(data_dir, anchor_currency, None)
}

/// Scoped variant of `load_live_pool_disk_snapshot` that confines all account, binding, ledger,
/// and market rows strictly to `only_steam_ids` when `Some(...)`.
pub fn load_live_pool_disk_snapshot_scoped(
    data_dir: &Path,
    anchor_currency: i64,
    only_steam_ids: Option<&BTreeSet<String>>,
) -> LivePoolDiskSnapshot {
    load_live_pool_disk_snapshot_scoped_with_workers(data_dir, anchor_currency, only_steam_ids, &[])
}

/// Scoped snapshot loader that also overlays read-only sandbox worker `gameplay.sqlite`
/// checkpoints and in-hold/pending exports (strictly read-only for UI projection; never used for
/// market write execution).
pub fn load_live_pool_disk_snapshot_scoped_with_workers(
    data_dir: &Path,
    anchor_currency: i64,
    only_steam_ids: Option<&BTreeSet<String>>,
    worker_runtime_dirs: &[PathBuf],
) -> LivePoolDiskSnapshot {
    load_live_pool_disk_snapshot_scoped_with_workers_for_app(
        data_dir,
        anchor_currency,
        a3_market::A3_STEAM_APP_ID,
        only_steam_ids,
        worker_runtime_dirs,
    )
}

pub fn load_live_pool_disk_snapshot_scoped_with_workers_for_app(
    data_dir: &Path,
    anchor_currency: i64,
    price_app_id: u32,
    only_steam_ids: Option<&BTreeSet<String>>,
    worker_runtime_dirs: &[PathBuf],
) -> LivePoolDiskSnapshot {
    let ts_ms = now_ms();
    let data_dir = match guard_data_dir(data_dir) {
        Ok(dir) => dir,
        Err(err) => return LivePoolDiskSnapshot::empty_with_error(anchor_currency, err),
    };

    let stored_accounts = match list_pool_accounts_readonly(&data_dir) {
        Ok(accts) => match only_steam_ids {
            Some(scope) => accts
                .into_iter()
                .filter(|a| scope.contains(&a.steam_id))
                .collect(),
            None => accts,
        },
        Err(err) => return LivePoolDiskSnapshot::empty_with_error(anchor_currency, err),
    };

    let net_store = AccountNetworkStore::new(&data_dir);
    let (mut net_data, net_error) = match check_regular_db_file(net_store.path()) {
        Ok(true) => match net_store.load() {
            Ok(data) => (data, None),
            Err(e) => (
                AccountNetworkData::default(),
                Some(sanitize_public_error(&format!(
                    "failed to read account-network store: {e}"
                ))),
            ),
        },
        Ok(false) => (AccountNetworkData::default(), None),
        Err(e) => (AccountNetworkData::default(), Some(sanitize_public_error(&e))),
    };
    if let Some(scope) = only_steam_ids {
        net_data.bindings.retain(|sid, _| scope.contains(sid));
    }

    let mut ledger_errors = Vec::new();
    let mut blocked_set = BTreeSet::new();
    let legacy_db = session_ledger_path(&data_dir);
    let has_legacy_db = match check_regular_db_file(&legacy_db) {
        Ok(exists) => exists,
        Err(e) => {
            ledger_errors.push(sanitize_public_error(&format!("legacy ledger: {e}")));
            false
        }
    };

    let mut market_dedup: BTreeMap<String, PoolMarketLedgerItem> = BTreeMap::new();
    let mut insert_market_item = |source: &str, rec: MarketListingLedgerRecord| {
        let item = PoolMarketLedgerItem::from_record(source, rec);
        match market_dedup.get(&item.request_id) {
            Some(existing) if existing.source == "primary" && item.source != "primary" => {}
            Some(existing)
                if existing.source == item.source
                    && existing.updated_at_ms >= item.updated_at_ms => {}
            _ => {
                market_dedup.insert(item.request_id.clone(), item);
            }
        }
    };

    let mut accounts = Vec::with_capacity(stored_accounts.len());
    let mut market_sales: Vec<MarketSaleLedgerRecord> = Vec::new();
    let mut sales_sync_by_profile: BTreeMap<String, MarketSalesSyncRecord> = BTreeMap::new();
    let mut wallet_cache_by_profile: BTreeMap<String, AccountWalletCacheRecord> = BTreeMap::new();
    let mut disabled_accounts = Vec::new();
    let mut bound_count = 0usize;
    let mut ready_proxy_bound_count = 0usize;
    let mut blocked_count = 0usize;
    let mut in_flight_count = 0usize;
    let mut scanned_profiles = BTreeSet::new();

    for entry in &stored_accounts {
        let profile = entry.profile.clone();
        let steam_id = entry.steam_id.clone();
        scanned_profiles.insert(profile.clone());
        if entry.disabled {
            disabled_accounts.push(profile.clone());
        }

        let proxy = build_proxy_view(&net_data, &steam_id);
        if proxy.mode != "unbound" {
            bound_count += 1;
        }
        if proxy.ready {
            ready_proxy_bound_count += 1;
        }

        let mut blocks: Vec<PoolAccountBlockView> = Vec::new();
        let mut checkpoint_opt: Option<RunCheckpoint> = None;
        let mut in_flight_ids: Vec<String> = Vec::new();
        let mut market_map: BTreeMap<String, MarketListingLedgerRecord> = BTreeMap::new();

        match account_ledger_path_for_mode(&data_dir, &profile, false) {
            Ok(db_path) => match check_regular_db_file(&db_path) {
                Ok(true) => match read_account_ledger_summary_readonly(&db_path, &profile, None) {
                    Ok(summary) => {
                        if let Some(b) = summary.block {
                            blocked_set.insert(b.profile.clone());
                            blocks.push(block_view("primary", b));
                        }
                        checkpoint_opt = merge_checkpoint(checkpoint_opt, summary.checkpoint);
                        in_flight_ids.extend(summary.in_flight_request_ids);
                        for item in summary.market_listings {
                            insert_market_item("primary", item.clone());
                            market_map.insert(item.request_id.clone(), item);
                        }
                        if let Ok(sales) = list_market_sales_readonly(&db_path, Some(&profile)) {
                            market_sales.extend(sales);
                        }
                        if let Ok(Some(sync)) = get_market_sales_sync_readonly(&db_path, &profile) {
                            sales_sync_by_profile.insert(profile.clone(), sync);
                        }
                        if let Ok(Some(wallet)) =
                            get_account_wallet_cache_readonly(&db_path, &profile)
                        {
                            wallet_cache_by_profile.insert(profile.clone(), wallet);
                        }
                    }
                    Err(e) => {
                        ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}")))
                    }
                },
                Ok(false) => {}
                Err(e) => ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}"))),
            },
            Err(e) => ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}"))),
        }

        if has_legacy_db {
            match read_account_ledger_summary_readonly(&legacy_db, &profile, Some(&steam_id)) {
                Ok(summary) => {
                    if let Some(b) = summary.block {
                        blocked_set.insert(b.profile.clone());
                        blocks.push(block_view("legacy", b));
                    }
                    checkpoint_opt = merge_checkpoint(checkpoint_opt, summary.checkpoint);
                    for req_id in summary.in_flight_request_ids {
                        if !in_flight_ids.contains(&req_id) {
                            in_flight_ids.push(req_id);
                        }
                    }
                    for item in summary.market_listings {
                        insert_market_item("legacy", item.clone());
                        market_map.entry(item.request_id.clone()).or_insert(item);
                    }
                }
                Err(e) => {
                    ledger_errors.push(sanitize_public_error(&format!("legacy {profile}: {e}")))
                }
            }
        }

        if !worker_runtime_dirs.is_empty() {
            let primary_asset_ids: BTreeSet<String> = market_map
                .values()
                .filter_map(|r| r.steam_item_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            for wdir in worker_runtime_dirs {
                let acct_dir = wdir.join(&steam_id);
                if a3_win::layout::reject_redirected_path(&acct_dir).is_err() {
                    ledger_errors.push(format!("{profile}: worker ledger dir rejected"));
                    continue;
                }
                let worker_db = acct_dir.join("gameplay.sqlite");
                match check_regular_db_file(&worker_db) {
                    Ok(true) => {
                        match read_account_ledger_summary_readonly(&worker_db, &profile, None) {
                            Ok(summary) => {
                                checkpoint_opt =
                                    merge_checkpoint(checkpoint_opt, summary.checkpoint);
                                for item in summary.market_listings {
                                    if item.listing_status == "handed_off_to_core" {
                                        continue;
                                    }
                                    if market_map.contains_key(&item.request_id) {
                                        continue;
                                    }
                                    if item
                                        .steam_item_id
                                        .as_deref()
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .is_some_and(|aid| primary_asset_ids.contains(aid))
                                    {
                                        continue;
                                    }
                                    insert_market_item("worker", item.clone());
                                    market_map.insert(item.request_id.clone(), item);
                                }
                            }
                            Err(_) => {
                                ledger_errors
                                    .push(format!("{profile}: worker ledger read failed"));
                            }
                        }
                    }
                    Ok(false) => {}
                    Err(_) => {
                        ledger_errors.push(format!("{profile}: worker ledger file rejected"));
                    }
                }
            }
        }

        if !blocks.is_empty() {
            blocked_count += 1;
        }
        in_flight_count += in_flight_ids.len();
        let market_vec: Vec<_> = market_map.into_values().collect();
        let market = summarize_market_records(&market_vec);

        let primary_block = blocks.first().cloned();
        accounts.push(PoolAccountOverview {
            profile,
            steam_id,
            account: entry.account.clone(),
            source: entry.source.clone(),
            imported_at_ms: entry.imported_at_ms,
            has_refresh_token: entry.refresh_token.as_deref().is_some_and(|s| !s.is_empty()),
            has_identity_secret: entry
                .identity_secret
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            disabled: entry.disabled,
            disabled_reason: entry
                .disabled_reason
                .as_deref()
                .map(sanitize_public_error),
            proxy,
            block: primary_block,
            blocks,
            in_flight_intents: in_flight_ids.len(),
            in_flight_request_ids: in_flight_ids,
            checkpoint: checkpoint_opt.map(checkpoint_view),
            market,
            runtime: None,
        });
    }

    // Also include any blocks from legacy DB or extra account directories not in stored_accounts
    // so `pool_summary.blocked_accounts` stays 100% consistent with `pool_import::pool_status`.
    if has_legacy_db {
        match list_account_blocks(&legacy_db) {
            Ok(blocks) => {
                for b in blocks {
                    if only_steam_ids.is_none_or(|scope| profile_in_steam_scope(&b.profile, scope))
                    {
                        blocked_set.insert(b.profile);
                    }
                }
            }
            Err(e) => ledger_errors.push(sanitize_public_error(&format!("legacy blocks: {e}"))),
        }
        if stored_accounts.is_empty() && only_steam_ids.is_none() {
            if let Ok(items) = list_market_listings_readonly(&legacy_db, None) {
                for r in items {
                    insert_market_item("legacy", r);
                }
            }
        }
    }
    let accounts_dir = data_dir.join("accounts");
    if accounts_dir.is_dir() {
        if let Ok(rd) = std::fs::read_dir(&accounts_dir) {
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if scanned_profiles.contains(&name) {
                    continue;
                }
                if only_steam_ids.is_some_and(|scope| !profile_in_steam_scope(&name, scope)) {
                    continue;
                }
                let db = entry.path().join("ledger.sqlite");
                match check_regular_db_file(&db) {
                    Ok(true) => match list_account_blocks(&db) {
                        Ok(blocks) => {
                            for b in blocks {
                                blocked_set.insert(b.profile);
                            }
                        }
                        Err(e) => ledger_errors.push(sanitize_public_error(&format!("{name}: {e}"))),
                    },
                    Ok(false) => {}
                    Err(e) => ledger_errors.push(sanitize_public_error(&e)),
                }
            }
        }
    }

    let mut loopback_blocked_set = BTreeSet::new();
    let loopback_dir = data_dir.join("loopback-accounts");
    if loopback_dir.is_dir() {
        if let Ok(rd) = std::fs::read_dir(&loopback_dir) {
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if only_steam_ids.is_some_and(|scope| !profile_in_steam_scope(&name, scope)) {
                    continue;
                }
                let db = entry.path().join("ledger.sqlite");
                match check_regular_db_file(&db) {
                    Ok(true) => match list_account_blocks(&db) {
                        Ok(blocks) => {
                            for b in blocks {
                                loopback_blocked_set.insert(b.profile);
                            }
                        }
                        Err(e) => ledger_errors.push(sanitize_public_error(&format!(
                            "loopback {}: {e}",
                            name
                        ))),
                    },
                    Ok(false) => {}
                    Err(e) => ledger_errors.push(sanitize_public_error(&e)),
                }
            }
        }
    }

    let bound_account_count = stored_accounts
        .iter()
        .filter(|a| {
            net_data
                .bindings
                .get(&a.steam_id)
                .is_some_and(|b| b.enabled)
        })
        .count();

    let pool_summary = PoolStatusReport {
        account_count: stored_accounts.len(),
        disabled_account_count: disabled_accounts.len(),
        disabled_accounts,
        proxy_count: net_data.proxies.len(),
        ready_proxy_count: net_data.proxies.iter().filter(|p| p.is_ready()).count(),
        bound_account_count,
        blocked_accounts: blocked_set.into_iter().collect(),
        loopback_blocked_accounts: loopback_blocked_set.into_iter().collect(),
        ledger_errors: ledger_errors.clone(),
    };

    let mut market_listings: Vec<_> = market_dedup.into_values().collect();
    market_listings.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));

    // Read fresh baselines from the active app's market-prices database once.
    let baseline_max_age_ms = if price_app_id == a3_market::A3_STEAM_APP_ID {
        DEFAULT_BASELINE_MAX_AGE_MS
    } else {
        crate::daemon::NON_A3_EXPORT_BASELINE_MAX_AGE_MS
    };
    let mut market_price_error = None;
    let baseline_count = match count_local_market_baselines_for_app(
        &data_dir,
        price_app_id,
        ts_ms,
        baseline_max_age_ms,
    ) {
        Ok(c) => c,
        Err(e) => {
            market_price_error = Some(sanitize_public_error(&e));
            0
        }
    };
    let mut baselines = Vec::new();
    let mut anchor_baseline = None;
    let prices_db = market_prices_db_path_for_app(&data_dir, price_app_id, false);
    match check_regular_db_file(&prices_db) {
        Ok(true) => match load_fresh_baselines(
            &prices_db,
            anchor_currency,
            ts_ms,
            baseline_max_age_ms,
        ) {
            Ok(mut rows) => {
                rows.sort_by(|a, b| {
                    b.rolling_median_minor
                        .cmp(&a.rolling_median_minor)
                        .then_with(|| a.canonical_key.cmp(&b.canonical_key))
                });
                anchor_baseline = rows
                    .iter()
                    .find(|b| b.canonical_key.eq_ignore_ascii_case(DEFAULT_ANCHOR_KEY))
                    .cloned()
                    .map(PriceBaselinePublicView::from);
                baselines = rows
                    .into_iter()
                    .take(500)
                    .map(PriceBaselinePublicView::from)
                    .collect();
            }
            Err(e) => {
                if market_price_error.is_none() {
                    market_price_error = Some(sanitize_public_error(&e.to_string()));
                }
            }
        },
        Ok(false) => {}
        Err(e) => {
            if market_price_error.is_none() {
                market_price_error = Some(sanitize_public_error(&e));
            }
        }
    }

    let fx_snapshot = load_cached_fx_snapshot(&data_dir);
    let total = accounts.len();
    let live_pool_populated = total > 0;

    // Ask Windows NT Heap to coalesce/decommit empty sub-segments at most once per 60s.
    {
        use std::sync::atomic::{AtomicI64, Ordering};
        static LAST_HEAP_COMPACT_MS: AtomicI64 = AtomicI64::new(0);
        let prev = LAST_HEAP_COMPACT_MS.load(Ordering::Relaxed);
        if ts_ms.saturating_sub(prev) >= 60_000
            && LAST_HEAP_COMPACT_MS
                .compare_exchange(prev, ts_ms, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            let _ = a3_win::memory::compact_process_heap();
        }
    }

    LivePoolDiskSnapshot {
        fetched_at: Instant::now(),
        fetched_at_ms: ts_ms,
        anchor_currency,
        price_app_id,
        live_pool_populated,
        pool_summary: Some(pool_summary),
        pool_status_error: net_error.clone(),
        net_data,
        net_error,
        accounts: PoolAccountsResponse {
            accounts,
            total,
            bound_count,
            ready_proxy_bound_count,
            blocked_count,
            in_flight_count,
            ledger_errors,
        },
        market_listings,
        market_sales,
        sales_sync_by_profile,
        wallet_cache_by_profile,
        fx_snapshot,
        baselines,
        baseline_count,
        anchor_baseline,
        market_price_error,
    }
}

/// Sanitizes and trims per-account `engine.actions` / `engine.strategy_actions`
/// so high-frequency `/api/pool/state` and `/api/daemon/state` responses stay compact.
pub fn trim_pool_run_snapshot(mut snap: PoolRunSnapshot) -> PoolRunSnapshot {
    sanitize_pool_run_snapshot(&mut snap);
    for acct in snap.accounts.values_mut() {
        if let Some(ref mut eng) = acct.engine {
            eng.actions.clear();
            eng.strategy_actions.clear();
        }
    }
    snap
}

/// Trims embedded `pool_runtime` inside `DaemonSnapshot`.
pub fn trim_daemon_snapshot(mut snap: DaemonSnapshot) -> DaemonSnapshot {
    snap.pool_runtime = trim_pool_run_snapshot(snap.pool_runtime);
    snap
}

/// Overlays live in-memory `PoolRunSnapshot` onto cached `PoolAccountsResponse` without disk I/O.
pub fn overlay_pool_accounts_runtime(
    disk: &LivePoolDiskSnapshot,
    runtime_snap: &PoolRunSnapshot,
) -> PoolAccountsResponse {
    let mut out = disk.accounts.clone();
    if runtime_snap.mode.contains("loopback") {
        return out;
    }
    for acct in &mut out.accounts {
        acct.runtime = runtime_snap.accounts.get(&acct.profile).map(|rt| {
            PoolAccountRuntimeView {
                state: rt.state.clone(),
                clash_node_label: rt.clash_node_label.as_deref().map(sanitize_public_error),
                logout_status: rt.logout_status,
                blocked_reason: rt.blocked_reason.as_deref().map(sanitize_public_error),
                disconnect_reason: rt.disconnect_reason.as_deref().map(sanitize_public_error),
                error: rt.error.as_deref().map(sanitize_public_error),
                updated_at_ms: rt.updated_at_ms,
                engine_ok: rt.engine.as_ref().map(|e| e.ok),
                cycles_completed: rt.engine.as_ref().map(|e| e.cycles_completed),
                exported_count: rt.engine.as_ref().map(|e| e.exports_submitted),
            }
        });
    }
    out
}

/// Finds a live pool account by `m-<steamid>`, `lite:<steamid>`, or `<steamid>`.
pub fn find_live_account<'a>(
    disk: &'a LivePoolDiskSnapshot,
    selector: &str,
) -> Option<&'a PoolAccountOverview> {
    let trimmed = selector.trim();
    let stripped = trimmed
        .strip_prefix("lite:")
        .or_else(|| trimmed.strip_prefix("m-"))
        .unwrap_or(trimmed);
    disk.accounts
        .accounts
        .iter()
        .find(|a| a.profile == trimmed || a.steam_id == stripped)
}

fn is_valid_tbh_stream_profile(acct: &PoolAccountOverview) -> bool {
    acct.profile
        .strip_prefix("m-")
        .is_some_and(|sid| sid == acct.steam_id && is_valid_steam_id64(sid))
}

fn is_rt_active(state: &str) -> bool {
    matches!(
        state,
        "running" | "starting" | "authenticating" | "connected" | "queued"
    )
}

fn is_account_queued(state: &str) -> bool {
    matches!(state, "queued" | "starting" | "authenticating")
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ResolvedAccountWalletInfo {
    pub currency: Option<i64>,
    pub balance_minor: Option<i64>,
    pub delayed_balance_minor: Option<i64>,
    pub checked_at: Option<i64>,
}

fn resolve_account_wallet_info(
    disk: &LivePoolDiskSnapshot,
    profile: &str,
) -> ResolvedAccountWalletInfo {
    if let Some(w) = disk.wallet_cache_by_profile.get(profile) {
        return ResolvedAccountWalletInfo {
            currency: Some(w.currency),
            balance_minor: w.balance_minor,
            delayed_balance_minor: w.delayed_balance_minor,
            checked_at: Some(w.updated_at_ms),
        };
    }
    // Fallback 1: most recent market listing row with known currency (market_listings is sorted desc by updated_at_ms).
    if let Some(cur) = disk
        .market_listings
        .iter()
        .find(|item| item.profile == profile && item.currency.is_some_and(|c| c > 0))
        .and_then(|item| item.currency)
    {
        return ResolvedAccountWalletInfo {
            currency: Some(cur),
            ..ResolvedAccountWalletInfo::default()
        };
    }
    // Fallback 2: most recent sold trade in market_sales for this profile/steam_id.
    let steam_id = profile.strip_prefix("m-").unwrap_or(profile);
    if let Some(cur) = disk
        .market_sales
        .iter()
        .filter(|s| (s.profile == profile || s.steam_id == steam_id) && s.currency > 0)
        .max_by_key(|s| s.sold_at_ms)
        .map(|s| s.currency)
    {
        return ResolvedAccountWalletInfo {
            currency: Some(cur),
            ..ResolvedAccountWalletInfo::default()
        };
    }
    ResolvedAccountWalletInfo::default()
}

/// Projects one live pool account into exact TBH `accounts.js` `accountSession` DTO.
pub fn project_live_account_session(
    acct: &PoolAccountOverview,
    rt: Option<&AccountRuntimeStatus>,
    any_running: bool,
    wallet_info: ResolvedAccountWalletInfo,
) -> Value {
    let base_box = if acct.disabled {
        match acct.disabled_reason.as_deref() {
            Some(reason) if !reason.is_empty() => format!("已禁用 · {reason}"),
            _ => "已禁用".to_string(),
        }
    } else if acct.proxy.mode == "proxy" {
        let label = acct.proxy.proxy_label.as_deref().unwrap_or("代理节点");
        match acct.proxy.exit_ip.as_deref() {
            Some(ip) if !ip.is_empty() => format!("{label} ({ip})"),
            _ => label.to_string(),
        }
    } else if acct.proxy.mode == "direct" {
        "直连 (Direct)".to_string()
    } else if acct.proxy.mode == "unbound" {
        "未绑定代理".to_string()
    } else {
        acct.proxy
            .proxy_label
            .clone()
            .unwrap_or_else(|| acct.proxy.mode.clone())
    };
    let box_label = if !acct.disabled && acct.has_identity_secret {
        format!("{base_box} · 2FA")
    } else {
        base_box
    };

    let rt_failed = rt.is_some_and(|r| {
        r.state == "failed" || r.error.is_some() || r.disconnect_reason.is_some()
    });
    let rt_active = rt.is_some_and(|r| is_rt_active(&r.state));
    let rt_completed = rt.is_some_and(|r| r.state == "completed");
    let proxy_issue =
        acct.proxy.issue.is_some() || acct.proxy.quarantined || acct.proxy.exit_changed;

    // `accounts.js` flags `attention(r)` when status is in `['需要处理','连接异常','等待验证']`.
    let (status, connected) = if acct.block.is_some() || acct.disabled || !acct.has_refresh_token {
        ("需要处理", false)
    } else if proxy_issue || rt_failed {
        ("连接异常", false)
    } else if rt_active {
        ("协议运行中", true)
    } else if rt_completed || acct.proxy.ready {
        ("已连接", true)
    } else {
        ("未连接", false)
    };

    let queued = rt.is_some_and(|r| is_account_queued(&r.state));
    let last_connected = rt
        .map(|r| r.updated_at_ms)
        .or_else(|| acct.checkpoint.as_ref().map(|c| c.updated_at_ms));

    // Only populate `message` when there is an actual warning/error, because
    // `accounts.js` renders `row.message` with `<small class="error">` in red.
    let message: Option<String> = if let Some(b) = acct.block.as_ref() {
        Some(format!("阻断({})：{}", b.reason_code, b.message))
    } else if acct.disabled {
        Some(
            acct.disabled_reason
                .clone()
                .unwrap_or_else(|| "账号已停用隔离".to_string()),
        )
    } else if !acct.has_refresh_token {
        Some("缺少 Steam 刷新凭据".to_string())
    } else if let Some(issue) = acct.proxy.issue.as_ref() {
        Some(format!("代理异常：{issue}"))
    } else if acct.proxy.quarantined {
        Some("绑定代理节点已隔离".to_string())
    } else if acct.proxy.exit_changed {
        Some("绑定代理出口 IP 已变化".to_string())
    } else if let Some(err) = rt.and_then(|r| r.error.as_deref().or(r.disconnect_reason.as_deref())) {
        Some(sanitize_public_error(err))
    } else {
        None
    };

    json!({
        "id": acct.steam_id,
        "profile": acct.profile,
        "steamid": acct.steam_id,
        "account": acct.account,
        "box": box_label,
        "managed": true,
        "connected": connected,
        "marketReady": connected && acct.has_identity_secret,
        "autoConnect": !acct.disabled && acct.block.is_none() && any_running,
        "queued": queued,
        "status": status,
        "message": message,
        "lastConnected": last_connected,
        "walletCurrency": wallet_info.currency,
        "balanceMinor": wallet_info.balance_minor,
        "delayedBalanceMinor": wallet_info.delayed_balance_minor,
        "delayedBalanceFen": wallet_info.delayed_balance_minor,
        "walletCheckedAt": wallet_info.checked_at,
        "inventory": Value::Null,
        "marketable": Value::Null,
    })
}

fn build_live_row_logs(
    acct: &PoolAccountOverview,
    rt: Option<&AccountRuntimeStatus>,
    max_logs: usize,
) -> Vec<Value> {
    let mut entries: Vec<Value> = Vec::new();
    let base_at = rt
        .map(|r| r.updated_at_ms)
        .or_else(|| acct.checkpoint.as_ref().map(|c| c.updated_at_ms))
        .unwrap_or(acct.imported_at_ms);

    if let Some(cp) = acct.checkpoint.as_ref() {
        entries.push(json!({
            "at": cp.updated_at_ms,
            "kind": "info",
            "message": format!(
                "进度：{} 第 {} 关 · 击杀 {} · Boss {} · 开箱 {} · 蛋 {} · 累计金币 {}",
                cp.difficulty,
                cp.stage,
                cp.total_kills,
                cp.total_boss_kills,
                cp.box_total,
                cp.egg_total,
                cp.kill_gold_earned_total
            ),
        }));
    }

    if let Some(label) = rt
        .and_then(|r| r.clash_node_label.as_deref())
        .or(acct.proxy.proxy_label.as_deref())
    {
        let exit_part = acct
            .proxy
            .exit_ip
            .as_deref()
            .map(|ip| format!(" ({ip})"))
            .unwrap_or_default();
        entries.push(json!({
            "at": base_at,
            "kind": if acct.proxy.issue.is_some() || acct.proxy.quarantined { "warn" } else { "info" },
            "message": format!("出口节点：{label}{exit_part}"),
        }));
    }

    if let Some(issue) = acct.proxy.issue.as_ref() {
        entries.push(json!({
            "at": base_at,
            "kind": "error",
            "message": format!("代理异常：{issue}"),
        }));
    }

    if acct.disabled {
        entries.push(json!({
            "at": base_at,
            "kind": "warn",
            "message": format!(
                "账号已禁用隔离：{}",
                acct.disabled_reason.as_deref().unwrap_or("disabled")
            ),
        }));
    }

    if let Some(rt) = rt {
        if let Some(eng) = rt.engine.as_ref() {
            for (idx, act) in eng.actions.iter().enumerate() {
                entries.push(json!({
                    "at": rt.updated_at_ms.saturating_sub((eng.actions.len().saturating_sub(idx)) as i64),
                    "kind": "info",
                    "message": sanitize_public_error(act),
                }));
            }
            for (idx, sact) in eng.strategy_actions.iter().enumerate() {
                entries.push(json!({
                    "at": rt.updated_at_ms.saturating_sub((eng.strategy_actions.len().saturating_sub(idx)) as i64),
                    "kind": "info",
                    "message": format!("策略：{}", sanitize_public_error(sact)),
                }));
            }
        }
        if let Some(reason) = rt.disconnect_reason.as_deref() {
            entries.push(json!({
                "at": rt.updated_at_ms,
                "kind": "warn",
                "message": format!("断连：{}", sanitize_public_error(reason)),
            }));
        }
        if let Some(err) = rt.error.as_deref() {
            entries.push(json!({
                "at": rt.updated_at_ms,
                "kind": "error",
                "message": sanitize_public_error(err),
            }));
        }
    }

    for b in &acct.blocks {
        entries.push(json!({
            "at": b.blocked_at_ms,
            "kind": "error",
            "message": format!("账本阻断 [{} / {}]：{}", b.source, b.reason_code, b.message),
        }));
    }

    if entries.len() > max_logs {
        entries.drain(0..(entries.len() - max_logs));
    }
    entries
}

/// Projects one live pool account into exact TBH `GET /api/state` / `/api/state-stream` / `/api/state-detail` row DTO.
pub fn project_live_state_row(
    disk: &LivePoolDiskSnapshot,
    acct: &PoolAccountOverview,
    runtime_snap: &PoolRunSnapshot,
    daemon_snap: &DaemonSnapshot,
    detail: bool,
) -> Value {
    let rt = (!runtime_snap.mode.contains("loopback"))
        .then(|| runtime_snap.accounts.get(&acct.profile))
        .flatten();
    let any_running = daemon_snap.running || runtime_snap.running;
    let rt_state = rt.map(|r| r.state.as_str());
    let rt_active = rt_state.is_some_and(is_rt_active);
    let rt_failed = matches!(rt_state, Some("failed" | "disconnected"))
        || rt.is_some_and(|r| r.error.is_some());

    let enabled = any_running && !acct.disabled && acct.block.is_none();

    let state = if acct.block.is_some() {
        "已阻断"
    } else if acct.disabled {
        "已禁用"
    } else if rt_active {
        "协议运行中"
    } else if rt_failed {
        "运行异常"
    } else if matches!(rt_state, Some("completed")) {
        "本轮完成"
    } else if matches!(rt_state, Some("stopped" | "cancelled")) {
        "已停止"
    } else {
        "待命"
    };

    let error: Option<String> = if let Some(b) = acct.block.as_ref() {
        Some(format!("{}：{}", b.reason_code, b.message))
    } else if let Some(err) = rt.and_then(|r| r.error.as_deref()) {
        Some(sanitize_public_error(err))
    } else if matches!(rt_state, Some("disconnected")) {
        Some(
            rt.and_then(|r| r.disconnect_reason.as_deref())
                .map(sanitize_public_error)
                .unwrap_or_else(|| "连接异常断开".to_string()),
        )
    } else if let Some(reason) = rt.and_then(|r| r.blocked_reason.as_deref()) {
        Some(sanitize_public_error(reason))
    } else if let Some(issue) = acct.proxy.issue.as_ref() {
        Some(format!("代理异常：{issue}"))
    } else {
        None
    };

    let updated_at = rt
        .map(|r| r.updated_at_ms)
        .or_else(|| acct.checkpoint.as_ref().map(|c| c.updated_at_ms))
        .unwrap_or(acct.imported_at_ms);

    let last_result = if let Some(b) = acct.block.as_ref() {
        format!("已阻断 [{}] {}", b.reason_code, b.message)
    } else if acct.disabled {
        format!(
            "已禁用：{}",
            acct.disabled_reason.as_deref().unwrap_or("已隔离")
        )
    } else if let Some(err) = rt.and_then(|r| r.error.as_deref()) {
        sanitize_public_error(err)
    } else if matches!(rt_state, Some("disconnected")) {
        rt.and_then(|r| r.disconnect_reason.as_deref())
            .map(sanitize_public_error)
            .unwrap_or_else(|| "连接异常断开".to_string())
    } else {
        let mut parts: Vec<String> = Vec::new();
        if let Some(eng) = rt.and_then(|r| r.engine.as_ref()) {
            parts.push(format!("{} 轮", eng.cycles_completed));
            if eng.exports_submitted > 0 {
                parts.push(format!("导出 {}", eng.exports_submitted));
            }
        }
        if let Some(cp) = acct.checkpoint.as_ref() {
            parts.push(format!("击杀 {}", cp.total_kills));
            parts.push(format!("箱 {}", cp.box_total));
            parts.push(format!("蛋 {}", cp.egg_total));
        }
        if acct.market.total > 0 {
            parts.push(format!("市场 {} 件", acct.market.total));
        }
        if let Some(node) = rt
            .and_then(|r| r.clash_node_label.as_deref())
            .or(acct.proxy.proxy_label.as_deref())
        {
            parts.push(sanitize_public_error(node));
        }
        if parts.is_empty() {
            "待命".to_string()
        } else {
            parts.join(" · ")
        }
    };

    let stage_val = acct
        .checkpoint
        .as_ref()
        .map(|cp| json!({ "name": format!("{} 第 {} 关", cp.difficulty, cp.stage) }));

    let job_state = if rt_active {
        "running"
    } else if acct.block.is_some() {
        "blocked"
    } else if acct.disabled {
        "disabled"
    } else if rt_failed {
        "failed"
    } else if matches!(rt_state, Some("completed")) {
        "completed"
    } else if matches!(rt_state, Some("stopped" | "cancelled")) {
        "stopped"
    } else {
        "idle"
    };
    let phase = if acct.block.is_some() {
        "review"
    } else if rt_active {
        "farm"
    } else {
        "waiting"
    };
    let completed_cycles = rt
        .map(|r| r.engine.as_ref().map_or(r.session_cycles_completed, |e| e.cycles_completed))
        .unwrap_or(0);

    let stage_name = acct
        .checkpoint
        .as_ref()
        .map(|cp| format!("{} 第 {} 关", cp.difficulty, cp.stage));
    let reviews: Vec<Value> = acct
        .blocks
        .iter()
        .map(|b| {
            json!({
                "id": format!("pool-block:{}:{}:{}", b.source, b.reason_code, b.blocked_at_ms),
                "identity": acct.steam_id,
                "operation": "reconciliation",
                "blocking": true,
                "at": b.blocked_at_ms,
                "resolved": false,
                "message": b.message,
                "context": {
                    "stage": stage_name,
                },
                "poolBlock": {
                    "source": b.source,
                    "reasonCode": b.reason_code,
                    "blockedAtMs": b.blocked_at_ms,
                    "inFlightRequestIds": acct.in_flight_request_ids,
                },
            })
        })
        .collect();

    let logs = build_live_row_logs(acct, rt, if detail { 64 } else { 3 });
    let wallet = resolve_account_wallet_info(disk, &acct.profile);
    let account_session = project_live_account_session(acct, rt, any_running, wallet);

    json!({
        "profile": acct.profile,
        "clientId": format!("lite:{}", acct.steam_id),
        "steamid": acct.steam_id,
        "name": acct.account,
        "monitorHidden": false,
        "enabled": enabled,
        "state": state,
        "error": error,
        "stale": false,
        "updatedAt": updated_at,
        "lastResult": last_result,
        "snapshot": {
            "loggedIn": rt_active || matches!(rt_state, Some("completed")),
            "level": Value::Null,
            "stage": stage_val,
        },
        "tbh": {
            "job": {
                "profile": acct.profile,
                "state": job_state,
                "progress": {
                    "completedCycles": completed_cycles,
                },
                "automation": {
                    "phase": phase,
                },
            },
        },
        "reviews": reviews,
        "logs": logs,
        "accountSession": account_session,
    })
}

/// Projects all valid live pool accounts into TBH monitor rows.
pub fn project_live_state_rows(
    disk: &LivePoolDiskSnapshot,
    runtime_snap: &PoolRunSnapshot,
    daemon_snap: &DaemonSnapshot,
    detail: bool,
) -> Vec<Value> {
    disk.accounts
        .accounts
        .iter()
        .filter(|acct| is_valid_tbh_stream_profile(acct))
        .take(STREAM_MAX_ROWS)
        .map(|acct| project_live_state_row(disk, acct, runtime_snap, daemon_snap, detail))
        .collect()
}

/// Computes `(busy, queued)` account status metadata for `/api/accounts` & `/api/state-stream`.
pub fn live_account_status_meta(
    disk: &LivePoolDiskSnapshot,
    runtime_snap: &PoolRunSnapshot,
    daemon_snap: &DaemonSnapshot,
) -> (bool, usize) {
    let busy = daemon_snap.running || runtime_snap.running;
    let queued = if runtime_snap.mode.contains("loopback") {
        0
    } else {
        disk.accounts.accounts.iter()
            .filter_map(|acct| runtime_snap.accounts.get(&acct.profile))
            .filter(|r| is_account_queued(&r.state))
            .count()
    };
    (busy, queued)
}

/// Projects `GET /api/accounts` in live pool mode.
pub fn project_live_accounts_response(
    disk: &LivePoolDiskSnapshot,
    runtime_snap: &PoolRunSnapshot,
    daemon_snap: &DaemonSnapshot,
) -> Value {
    let (busy, queued) = live_account_status_meta(disk, runtime_snap, daemon_snap);
    let accounts: Vec<Value> = disk
        .accounts
        .accounts
        .iter()
        .map(|acct| {
            let rt = (!runtime_snap.mode.contains("loopback"))
                .then(|| runtime_snap.accounts.get(&acct.profile))
                .flatten();
            let wallet_info = resolve_account_wallet_info(disk, &acct.profile);
            project_live_account_session(acct, rt, busy, wallet_info)
        })
        .collect();
    json!({
        "accounts": accounts,
        "busy": busy,
        "queued": queued,
        "networkEnabled": true,
    })
}

/// Projects `GET /api/account-network` matching `account-network.js` (`exact: true`) fields.
/// Strictly omits `username` and `password` from all proxy objects.
pub fn project_live_account_network(disk: &LivePoolDiskSnapshot) -> Value {
    let net = &disk.net_data;
    let proxies: Vec<Value> = net
        .proxies
        .iter()
        .map(|p| {
            let mut bindings = 0usize;
            let mut enabled_bindings = 0usize;
            let mut independent_bindings = 0usize;
            for b in net.bindings.values() {
                if b.mode == "proxy" && b.proxy_id.as_deref() == Some(p.id.as_str()) {
                    bindings += 1;
                    if b.enabled {
                        enabled_bindings += 1;
                        if b.allocation == "independent" {
                            independent_bindings += 1;
                        }
                    }
                }
            }
            let protocol = match p.protocol {
                ManagedProxyProtocol::HttpConnect => "http-connect",
                ManagedProxyProtocol::Socks5 => "socks5",
            };
            let display_label = p
                .clash_node_name
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&p.label);
            json!({
                "id": p.id,
                "label": sanitize_public_error(display_label),
                "host": p.host,
                "port": p.port,
                "protocol": protocol,
                "fixedExit": p.fixed_exit,
                "ready": p.is_ready(),
                "bindings": bindings,
                "enabledBindings": enabled_bindings,
                "independentBindings": independent_bindings,
                "check": p.check.as_ref().map(|c| json!({
                    "at": c.at,
                    "exit": c.exit,
                    "steamOk": c.steam_ok,
                    "backendOk": c.backend_ok,
                    "latencyMs": c.latency_ms,
                })),
                "lastVerification": p.last_verification.as_ref().map(|v| json!({
                    "at": v.at,
                    "status": v.status,
                    "observedExit": v.observed_exit,
                    "message": v.message.as_deref().map(sanitize_public_error),
                })),
                "quarantine": p.quarantine.as_ref().map(|q| json!({
                    "at": q.at,
                    "reason": sanitize_public_error(&q.reason),
                    "episodes": q.episodes,
                })),
            })
        })
        .collect();

    let mut seen_steam = BTreeSet::new();
    let mut accounts: Vec<Value> = Vec::with_capacity(disk.accounts.accounts.len());
    let build_acct_net = |steam_id: &str, profile_id: &str| -> Value {
        let binding = net.bindings.get(steam_id);
        let proxy = binding
            .and_then(|b| b.proxy_id.as_deref())
            .and_then(|pid| net.find_proxy(pid));
        let (enabled, mode, proxy_id, exit, checked_at, status) = match binding {
            None => (false, "unbound", None, None, None, "未绑定"),
            Some(b) if !b.enabled => (
                false,
                b.mode.as_str(),
                b.proxy_id.clone(),
                None,
                None,
                "已停用",
            ),
            Some(b) if b.mode == "direct" => (true, "direct", None, None, None, "普通连接"),
            Some(b) => {
                let exit = proxy.and_then(|p| {
                    p.last_verification
                        .as_ref()
                        .and_then(|v| v.observed_exit.clone())
                        .or_else(|| p.check.as_ref().map(|c| c.exit.clone()))
                });
                let checked_at = proxy.and_then(|p| {
                    p.last_verification
                        .as_ref()
                        .map(|v| v.at)
                        .or_else(|| p.check.as_ref().map(|c| c.at))
                });
                let st = match proxy {
                    None => "代理节点缺失",
                    Some(p) if p.quarantine.is_some() => "节点已隔离",
                    Some(p) if p.is_exit_changed() => "出口已变化",
                    Some(p) if p.is_ready() => "已绑定 · 就绪",
                    Some(_) => "待验证",
                };
                (true, "proxy", b.proxy_id.clone(), exit, checked_at, st)
            }
        };
        json!({
            "steamId": steam_id,
            "profileId": profile_id,
            "enabled": enabled,
            "mode": mode,
            "proxyId": proxy_id,
            "exit": exit,
            "checkedAt": checked_at,
            "status": status,
        })
    };

    for acct in &disk.accounts.accounts {
        seen_steam.insert(acct.steam_id.clone());
        accounts.push(build_acct_net(&acct.steam_id, &acct.profile));
    }
    for steam_id in net.bindings.keys() {
        if seen_steam.insert(steam_id.clone()) {
            let profile_id = format!("m-{steam_id}");
            accounts.push(build_acct_net(steam_id, &profile_id));
        }
    }

    let failover_history: Vec<Value> = net
        .failover
        .history
        .iter()
        .map(|h| {
            json!({
                "at": h.at,
                "from": h.from,
                "to": h.to,
                "assignments": h.assignments,
                "status": h.status,
                "resumed": h.resumed,
                "reason": sanitize_public_error(&h.reason),
            })
        })
        .collect();

    json!({
        "proxies": proxies,
        "accounts": accounts,
        "public": {
            "mode": net.public.mode,
            "proxyId": net.public.proxy_id,
        },
        "verification": {
            "enabled": net.verification.enabled,
            "intervalMinutes": net.verification.interval_minutes,
            "running": false,
            "phase": Value::Null,
        },
        "failover": {
            "enabled": net.failover.enabled,
            "interrupted": net.failover.interrupted,
            "switching": false,
            "routes": [],
            "history": failover_history,
        },
        "configError": disk.net_error,
    })
}

fn map_market_task_status(item: &PoolMarketLedgerItem) -> &'static str {
    if item.listing_status == "verified_sold" {
        "sold"
    } else if item.verified_on_mylistings || item.listing_status == "verified_active" {
        "listed"
    } else if item.listing_status == "awaiting_confirmation" {
        "confirmation"
    } else if item.listing_status == "sellitem_unknown" || item.listing_status == "sellitem_dispatched" {
        "unknown"
    } else if is_failed_market_status(
        &item.export_status,
        &item.listing_status,
        item.last_error.is_some(),
    ) {
        "sale_rejected"
    } else if is_hold_status(&item.export_status, &item.listing_status) {
        "waiting_marketable"
    } else if is_ready_to_list_status(&item.export_status, &item.listing_status) {
        "registered"
    } else {
        "unknown"
    }
}

/// Projects `GET /api/market/status` in live pool mode matching `market-adapter.js` DTO.
pub fn project_live_market_status(
    disk: &LivePoolDiskSnapshot,
    runtime_snap: &PoolRunSnapshot,
    daemon_snap: &DaemonSnapshot,
    enable_live_market: bool,
) -> Value {
    let dyn_active = daemon_snap.running
        && daemon_snap.dynamic_threshold.enabled
        && daemon_snap.dynamic_threshold.current_effective_minor >= 1;
    let min_floor_minor = if dyn_active {
        daemon_snap.dynamic_threshold.current_effective_minor
    } else {
        daemon_snap
            .config
            .pointer("/pool/strategy/minMarketPriceMinor")
            .or_else(|| daemon_snap.config.pointer("/pool/minMarketPriceMinor"))
            .and_then(Value::as_i64)
            .filter(|&v| v >= 1)
            .unwrap_or(5)
    };
    let configured_anchor_key: Option<String> = if daemon_snap.running {
        match daemon_snap
            .config
            .pointer("/pool/strategy/marketPriceAnchorKey")
            .or_else(|| daemon_snap.config.pointer("/pool/marketPriceAnchorKey"))
        {
            Some(Value::Null) => None,
            Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
            Some(Value::String(_)) => None,
            _ => Some(DEFAULT_ANCHOR_KEY.to_string()),
        }
    } else {
        Some(DEFAULT_ANCHOR_KEY.to_string())
    };
    let selected_anchor_baseline = configured_anchor_key.as_deref().and_then(|key| {
        if key == DEFAULT_ANCHOR_KEY {
            disk.anchor_baseline.as_ref()
        } else {
            disk.baselines.iter().find(|b| b.canonical_key == key)
        }
    });
    let anchor_currency = selected_anchor_baseline
        .map(|b| b.currency_id)
        .unwrap_or(disk.anchor_currency);
    let anchor_price_minor = selected_anchor_baseline.and_then(|b| {
        if b.latest_lowest_minor > 0 {
            Some(b.latest_lowest_minor)
        } else if b.rolling_median_minor > 0 {
            Some(b.rolling_median_minor)
        } else {
            None
        }
    });
    let anchor_configured = configured_anchor_key.is_some();
    let anchor_price_missing = anchor_configured && anchor_price_minor.is_none();
    let effective_threshold_fen = if anchor_configured {
        anchor_price_minor
            .map(|p| p.max(min_floor_minor))
            .unwrap_or(min_floor_minor)
    } else {
        min_floor_minor
    };

    let daemon_live_gameplay =
        daemon_snap.running && daemon_snap.mode == "live-daemon-gameplay";
    let daemon_auto_export_enabled = daemon_live_gameplay
        && daemon_snap
            .config
            .pointer("/pool/strategy/autoExportMarket")
            .or_else(|| daemon_snap.config.pointer("/pool/autoExportMarket"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    let daemon_batch_live_selling = daemon_snap.running
        && !daemon_snap.mode.contains("loopback")
        && daemon_snap.market_batch.enabled
        && !daemon_snap.market_batch.dry_run;
    let daemon_scoped = daemon_snap.running
        && (daemon_snap
            .config
            .pointer("/pool/all")
            .and_then(Value::as_bool)
            == Some(false)
            || daemon_snap
                .config
                .pointer("/pool/limit")
                .is_some_and(|v| !v.is_null()));
    let explicit_profiles: BTreeSet<String> = daemon_snap
        .config
        .pointer("/pool/profiles")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    let has_limit = daemon_snap
        .config
        .pointer("/pool/limit")
        .is_some_and(|v| !v.is_null());

    let market_batch_cfg = daemon_snap
        .running
        .then(|| daemon_snap.config.get("marketBatch"))
        .flatten();
    let undercut_minor = market_batch_cfg
        .and_then(|mb| mb.get("undercutMinor"))
        .and_then(Value::as_i64)
        .filter(|&v| (0..=1_000).contains(&v))
        .unwrap_or(0);
    let buy_mode_enabled = market_batch_cfg
        .and_then(|mb| mb.get("buyModeEnabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let buy_mode_threshold_percent = market_batch_cfg
        .and_then(|mb| mb.get("buyModeThresholdPercent"))
        .and_then(Value::as_i64)
        .filter(|&v| (0..=99).contains(&v))
        .unwrap_or(20);
    let buy_mode_min_buy_count = market_batch_cfg
        .and_then(|mb| mb.get("buyModeMinBuyCount"))
        .and_then(Value::as_i64)
        .filter(|&v| (1..=1_000).contains(&v))
        .unwrap_or(1);
    let underprice_price = format!("{:.2}", undercut_minor as f64 / 100.0);

    let anchor_json = match (configured_anchor_key.as_deref(), selected_anchor_baseline) {
        (Some(_), Some(ab)) => json!({
            "configured": true,
            "key": ab.canonical_key,
            "hashName": ab.hash_name,
            "currency": ab.currency_id,
            "lowestFen": ab.latest_lowest_minor,
            "medianFen": ab.rolling_median_minor,
            "minFloorFen": min_floor_minor,
            "effectiveThresholdFen": effective_threshold_fen,
            "missing": anchor_price_missing,
            "sellListings": ab.sell_listings,
            "updatedAtMs": ab.updated_at_ms,
        }),
        (Some(key), None) => json!({
            "configured": true,
            "key": key,
            "hashName": if key == DEFAULT_ANCHOR_KEY { "EXP Bread King" } else { key },
            "currency": anchor_currency,
            "lowestFen": Value::Null,
            "medianFen": Value::Null,
            "minFloorFen": min_floor_minor,
            "effectiveThresholdFen": effective_threshold_fen,
            "missing": true,
            "sellListings": 0,
            "updatedAtMs": Value::Null,
        }),
        (None, _) => json!({
            "configured": false,
            "key": Value::Null,
            "hashName": if dyn_active {
                format!(
                    "动态门槛 ({:.2}–{:.2})",
                    daemon_snap.dynamic_threshold.min_floor_minor as f64 / 100.0,
                    daemon_snap.dynamic_threshold.max_ceiling_minor as f64 / 100.0,
                )
            } else {
                "固定底价门槛".to_string()
            },
            "currency": anchor_currency,
            "lowestFen": Value::Null,
            "medianFen": Value::Null,
            "minFloorFen": min_floor_minor,
            "effectiveThresholdFen": effective_threshold_fen,
            "missing": false,
            "sellListings": 0,
            "updatedAtMs": Value::Null,
        }),
    };

    let profiles: Vec<Value> = disk
        .accounts
        .accounts
        .iter()
        .map(|acct| {
            let rt = (!runtime_snap.mode.contains("loopback"))
                .then(|| runtime_snap.accounts.get(&acct.profile))
                .flatten();
            let in_daemon_scope = if !daemon_scoped {
                true
            } else if !runtime_snap.accounts.is_empty() {
                runtime_snap.accounts.contains_key(&acct.profile)
            } else if !has_limit && !explicit_profiles.is_empty() {
                explicit_profiles.contains(&acct.profile)
            } else {
                false
            };
            let owner_running = rt.is_some_and(|r| is_rt_active(&r.state));
            let ready = !acct.disabled && acct.block.is_none() && (acct.proxy.ready || owner_running);
            let policy_enabled =
                !acct.disabled && acct.block.is_none() && daemon_auto_export_enabled && in_daemon_scope;
            let auto_sell_enabled =
                enable_live_market && ready && daemon_batch_live_selling && in_daemon_scope;
            let auto_status = if acct.disabled {
                "disabled"
            } else if acct.block.is_some() {
                "blocked"
            } else if owner_running {
                "running"
            } else if ready {
                "ready"
            } else {
                "closed"
            };
            let wallet_info = resolve_account_wallet_info(disk, &acct.profile);
            let wallet_cache_rec = disk.wallet_cache_by_profile.get(&acct.profile);
            let profile_wallet_currency = wallet_info.currency.unwrap_or(anchor_currency);
            let profile_effective_threshold_fen = if anchor_currency == 1 {
                compute_wallet_min_export_usd_cents(
                    profile_wallet_currency,
                    wallet_cache_rec.and_then(|w| w.market_minimum),
                    wallet_cache_rec.and_then(|w| w.currency_increment),
                    disk.fx_snapshot.as_ref(),
                )
                .map(|min_usd| effective_threshold_fen.max(min_usd))
                .unwrap_or(effective_threshold_fen)
            } else {
                effective_threshold_fen
            };
            let profile_threshold_formatted =
                format!("{:.2}", profile_effective_threshold_fen as f64 / 100.0);
            json!({
                "profile": acct.profile,
                "steamid": acct.steam_id,
                "ownerRunning": owner_running,
                "connected": ready,
                "sessionState": if ready { "ready" } else { "closed" },
                "marketReadAvailable": ready,
                "effectiveThresholdFen": profile_effective_threshold_fen,
                "wallet": {
                    "currency": profile_wallet_currency,
                    "balanceMinor": wallet_info.balance_minor,
                    "delayedBalanceMinor": wallet_info.delayed_balance_minor,
                    "delayedBalanceFen": wallet_info.delayed_balance_minor,
                },
                "policy": {
                    "enabled": policy_enabled,
                    "threshold": profile_threshold_formatted,
                    "pricing": {
                        "underpricePrice": underprice_price,
                        "buyModeEnabled": buy_mode_enabled,
                        "buyModeThresholdPercent": buy_mode_threshold_percent,
                        "buyModeMinBuyCount": buy_mode_min_buy_count,
                    },
                },
                "autoSell": {
                    "enabled": auto_sell_enabled,
                    "status": auto_status,
                },
                "capabilities": {
                    "listing": enable_live_market,
                    "confirmation": enable_live_market && acct.has_identity_secret,
                },
            })
        })
        .collect();

    let quotes: Vec<Value> = disk
        .baselines
        .iter()
        .map(|b| {
            json!({
                "hash": b.hash_name,
                "canonicalKey": b.canonical_key,
                "currency": b.currency_id,
                "fen": b.latest_lowest_minor,
                "medianFen": b.rolling_median_minor,
                "sellListings": b.sell_listings,
                "quotedAt": b.updated_at_ms,
            })
        })
        .collect();

    let tasks: Vec<Value> = disk
        .market_listings
        .iter()
        .map(|item| {
            let tbh_status = map_market_task_status(item);
            let steamid = item
                .profile
                .strip_prefix("m-")
                .unwrap_or(&item.profile);
            let name = item
                .market_hash_name
                .as_deref()
                .unwrap_or(&item.asset_kind);
            let kind = if item.steam_listing_id.is_some() {
                "steam-market-listing"
            } else {
                "game-upload"
            };
            let msg = item
                .last_error
                .clone()
                .unwrap_or_else(|| format!("{} / {}", item.export_status, item.listing_status));
            json!({
                "id": item.request_id,
                "opId": item.request_id,
                "profile": item.profile,
                "steamid": steamid,
                "hash": item.market_hash_name,
                "name": name,
                "itemUid": item.instance_id,
                "steamItemId": item.steam_item_id,
                "assetid": item.steam_item_id,
                "listingId": item.steam_listing_id,
                "kind": kind,
                "status": tbh_status,
                "buyerFen": item.buyer_fen,
                "sellerFen": item.seller_fen,
                "feeFen": item.fee_fen,
                "currency": item.currency.unwrap_or(anchor_currency),
                "at": item.updated_at_ms,
                "createdAt": item.created_at_ms,
                "updatedAt": item.updated_at_ms,
                "message": msg,
            })
        })
        .collect();

    let uploads = tasks.clone();
    let sales_records: Vec<platform_pool::market_history::MarketSaleTradeRecord> = disk
        .market_sales
        .iter()
        .map(|s| platform_pool::market_history::MarketSaleTradeRecord {
            trade_id: s.trade_id.clone(),
            steam_id: s.steam_id.clone(),
            purchase_id: s.purchase_id.clone(),
            listing_id: s.listing_id.clone(),
            asset_id: s.asset_id.clone(),
            hash: s.market_hash_name.clone(),
            name: s.item_name.clone(),
            amount: s.amount,
            currency: s.currency,
            seller_fen: s.seller_fen,
            fee_fen: s.fee_fen,
            buyer_fen: s.buyer_fen,
            sold_at_ms: s.sold_at_ms,
            day: s.day.clone(),
            state: s.state.clone(),
            first_seen_at_ms: s.first_seen_at_ms,
            checked_at_ms: s.checked_at_ms,
        })
        .collect();

    json!({
        "livePool": true,
        "anchor": anchor_json,
        "profiles": profiles,
        "quotes": quotes,
        "tasks": tasks,
        "uploads": uploads,
        "listings": [],
        "salesSummary": aggregate_sales_summary(&sales_records, disk.fetched_at_ms),
        "reprice": daemon_snap.market_reprice,
        "repriceConfig": daemon_snap
            .config
            .get("marketReprice")
            .cloned()
            .unwrap_or(Value::Null),
        "dynamicThreshold": daemon_snap.dynamic_threshold,
        "livePricingEditable": daemon_batch_live_selling,
        "capabilities": {
            "actions": [],
            "uploadEnabled": enable_live_market,
            "listingEnabled": enable_live_market,
            "localDrafts": false,
            "livePool": true,
        },
    })
}

/// Projects `GET /api/market/listings?profile=...` in live pool mode matching `steam-reprice.js`.
pub fn project_live_market_listings(
    disk: &LivePoolDiskSnapshot,
    acct: &PoolAccountOverview,
) -> Value {
    let baseline_by_hash: BTreeMap<&str, &PriceBaselinePublicView> = disk
        .baselines
        .iter()
        .map(|b| (b.hash_name.as_str(), b))
        .collect();

    let listings: Vec<Value> = disk
        .market_listings
        .iter()
        .filter(|item| item.profile == acct.profile && item.listing_status != "verified_sold")
        .filter_map(|item| {
            let listing_id = item.steam_listing_id.as_deref()?.trim();
            if listing_id.is_empty() {
                return None;
            }
            let state = if item.verified_on_mylistings || item.listing_status == "verified_active" {
                "listed"
            } else if item.listing_status == "awaiting_confirmation" {
                "confirmation"
            } else if item.in_hold {
                "held"
            } else if is_failed_market_status(
                &item.export_status,
                &item.listing_status,
                item.last_error.is_some(),
            ) {
                "failed"
            } else {
                "pending"
            };
            let row_currency = item.currency.unwrap_or(disk.anchor_currency);
            // Attach a reference market lowest price (`fen`) in the listing's own currency:
            // use direct baseline when currency matches, or FX-convert from USD baseline using
            // the cached daily FX snapshot so `steam-reprice.js` shows real spreads for JPY/CNY/UYU.
            let quote = if item.buyer_fen.is_some() {
                item.market_hash_name
                    .as_deref()
                    .and_then(|h| baseline_by_hash.get(h))
                    .copied()
            } else {
                None
            };
            let ref_fen = quote.and_then(|q| {
                if q.currency_id == row_currency {
                    Some(q.latest_lowest_minor)
                } else {
                    convert_minor_between_currencies(
                        q.latest_lowest_minor,
                        q.currency_id,
                        row_currency,
                        disk.fx_snapshot.as_ref(),
                    )
                }
            });
            let display = item
                .market_hash_name
                .as_deref()
                .unwrap_or(&item.asset_kind);
            Some(json!({
                "listingId": listing_id,
                "hash": display,
                "name": display,
                "buyerFen": item.buyer_fen,
                "sellerFen": item.seller_fen,
                "feeFen": item.fee_fen,
                "currency": row_currency,
                "status": state,
                "state": state,
                "fen": ref_fen,
                "quotedAt": ref_fen.and(quote.map(|q| q.updated_at_ms)),
                "firstListedAt": item.created_at_ms,
            }))
        })
        .collect();

    json!({
        "profile": acct.profile,
        "complete": true,
        "listings": listings,
    })
}

/// Projects `GET /api/market/inventory?profile=...` in live pool mode.
pub fn project_live_market_inventory(
    disk: &LivePoolDiskSnapshot,
    acct: &PoolAccountOverview,
) -> Value {
    json!({
        "profile": acct.profile,
        "currency": disk.wallet_cache_by_profile.get(&acct.profile).map(|wallet| wallet.currency),
        "readState": "not_read",
        "readAt": null,
        "complete": false,
        "assets": [],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::web_panel::{
        PoolAccountCheckpointView, PoolAccountMarketSummary, PoolAccountProxyView,
    };
    use platform_pool::pool_types::HeadlessRunSummary;
    use a3_proxy::network_store::{
        AccountNetworkBinding, ManagedProxy, ProxyCheckRecord, ProxyVerificationRecord,
    };

    fn sample_disk_snapshot() -> LivePoolDiskSnapshot {
        let steam_ok = "76561198000000001";
        let steam_blk = "76561198000000002";
        let steam_dis = "76561198000000003";

        let mut net_data = AccountNetworkData::default();
        net_data.proxies.push(ManagedProxy {
            id: "clash-abc123456789".into(),
            label: "JP-Tokyo-01".into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 49001,
            username: Some("secret-user".into()),
            password: Some("secret-pass".into()),
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some("abc123456789".into()),
            clash_group_id: Some("grp".into()),
            clash_node_name: Some("JP-Tokyo-01".into()),
            check: Some(ProxyCheckRecord {
                at: 1_700_000_000_000,
                exit: "203.0.113.10".into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 88,
            }),
            last_verification: Some(ProxyVerificationRecord {
                at: 1_700_000_005_000,
                status: "ok".into(),
                observed_exit: Some("203.0.113.10".into()),
                message: None,
            }),
            quarantine: None,
            created_at: 1_700_000_000_000,
        });
        net_data.bindings.insert(
            steam_ok.into(),
            AccountNetworkBinding {
                steam_id: steam_ok.into(),
                mode: "proxy".into(),
                proxy_id: Some("clash-abc123456789".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );

        let acct_ok = PoolAccountOverview {
            profile: format!("m-{steam_ok}"),
            steam_id: steam_ok.into(),
            account: "alpha_user".into(),
            source: "tbh-import".into(),
            imported_at_ms: 1_700_000_000_000,
            has_refresh_token: true,
            has_identity_secret: true,
            disabled: false,
            disabled_reason: None,
            proxy: PoolAccountProxyView {
                mode: "proxy".into(),
                proxy_id: Some("clash-abc123456789".into()),
                proxy_label: Some("JP-Tokyo-01".into()),
                exit_ip: Some("203.0.113.10".into()),
                ready: true,
                exit_changed: false,
                quarantined: false,
                issue: None,
            },
            block: None,
            blocks: Vec::new(),
            in_flight_intents: 0,
            in_flight_request_ids: Vec::new(),
            checkpoint: Some(PoolAccountCheckpointView {
                stage: 22,
                difficulty: "normal".into(),
                total_kills: 500,
                total_boss_kills: 15,
                egg_total: 8,
                box_total: 12,
                kill_gold_earned_total: 45_000,
                save_generation: 3,
                updated_at_ms: 1_700_000_100_000,
            }),
            market: PoolAccountMarketSummary {
                total: 1,
                pending_hold: 0,
                ready_to_list: 0,
                verified_active: 1,
                failed: 0,
            },
            runtime: None,
        };

        let blk = PoolAccountBlockView {
            source: "primary".into(),
            reason_code: "UNKNOWN_WRITE_RESULT".into(),
            message: "reconcile timeout".into(),
            blocked_at_ms: 1_700_000_200_000,
        };
        let acct_blk = PoolAccountOverview {
            profile: format!("m-{steam_blk}"),
            steam_id: steam_blk.into(),
            account: "beta_blocked".into(),
            source: "tbh-import".into(),
            imported_at_ms: 1_700_000_000_000,
            has_refresh_token: true,
            has_identity_secret: false,
            disabled: false,
            disabled_reason: None,
            proxy: PoolAccountProxyView {
                mode: "unbound".into(),
                proxy_id: None,
                proxy_label: None,
                exit_ip: None,
                ready: false,
                exit_changed: false,
                quarantined: false,
                issue: None,
            },
            block: Some(blk.clone()),
            blocks: vec![blk],
            in_flight_intents: 1,
            in_flight_request_ids: vec!["req-in-flight-1".into()],
            checkpoint: None,
            market: PoolAccountMarketSummary::default(),
            runtime: None,
        };

        let acct_dis = PoolAccountOverview {
            profile: format!("m-{steam_dis}"),
            steam_id: steam_dis.into(),
            account: "gamma_disabled".into(),
            source: "tbh-import".into(),
            imported_at_ms: 1_700_000_000_000,
            has_refresh_token: true,
            has_identity_secret: true,
            disabled: true,
            disabled_reason: Some("steam-banned".into()),
            proxy: PoolAccountProxyView {
                mode: "unbound".into(),
                proxy_id: None,
                proxy_label: None,
                exit_ip: None,
                ready: false,
                exit_changed: false,
                quarantined: false,
                issue: None,
            },
            block: None,
            blocks: Vec::new(),
            in_flight_intents: 0,
            in_flight_request_ids: Vec::new(),
            checkpoint: None,
            market: PoolAccountMarketSummary::default(),
            runtime: None,
        };

        let listing = PoolMarketLedgerItem {
            source: "primary".into(),
            request_id: "exp-001".into(),
            profile: format!("m-{steam_ok}"),
            asset_kind: "bread".into(),
            instance_id: "inst-1".into(),
            export_status: "succeeded".into(),
            grant_id: Some("grant-1".into()),
            steam_item_id: Some("999001".into()),
            market_hash_name: Some("EXP Bread King".into()),
            available_at_ms: None,
            steam_listing_id: Some("L-888".into()),
            currency: Some(1),
            buyer_fen: Some(15),
            seller_fen: Some(13),
            fee_fen: Some(2),
            listing_status: "verified_active".into(),
            confirmation_state: Some("approved".into()),
            verified_on_mylistings: true,
            last_error: None,
            created_at_ms: 1_700_000_050_000,
            updated_at_ms: 1_700_000_090_000,
            in_hold: false,
            can_resume: false,
            can_list_steam_asset: false,
        };

        let anchor = PriceBaselinePublicView {
            canonical_key: DEFAULT_ANCHOR_KEY.into(),
            hash_name: "EXP Bread King".into(),
            currency_id: 1,
            rolling_median_minor: 14,
            latest_lowest_minor: 13,
            sell_listings: 42,
            sample_count: 10,
            updated_at_ms: 1_700_000_080_000,
            collided: false,
        };

        LivePoolDiskSnapshot {
            fetched_at: Instant::now(),
            fetched_at_ms: 1_700_000_300_000,
            anchor_currency: 1,
            price_app_id: a3_market::A3_STEAM_APP_ID,
            live_pool_populated: true,
            pool_summary: None,
            pool_status_error: None,
            net_data,
            net_error: None,
            accounts: PoolAccountsResponse {
                accounts: vec![acct_ok, acct_blk, acct_dis],
                total: 3,
                bound_count: 1,
                ready_proxy_bound_count: 1,
                blocked_count: 1,
                in_flight_count: 1,
                ledger_errors: Vec::new(),
            },
            market_listings: vec![listing],
            market_sales: Vec::new(),
            sales_sync_by_profile: BTreeMap::new(),
            wallet_cache_by_profile: BTreeMap::new(),
            fx_snapshot: None,
            baselines: vec![anchor.clone()],
            baseline_count: 1,
            anchor_baseline: Some(anchor),
            market_price_error: None,
        }
    }

    mod market_read_regressions {
        use super::*;

        #[test]
        fn seller_list_keeps_real_listing_ids_and_retains_exports_in_task_history() {
            let mut disk = sample_disk_snapshot();
            let original = disk.market_listings[0].clone();
            for (request_id, listing_status, listing_id) in [
                ("failed-export", "failed", None),
                ("pending-export", "pending", None),
                ("empty-id", "pending", Some("  ")),
                ("sold", "verified_sold", Some("old-sale")),
            ] {
                disk.market_listings.push(PoolMarketLedgerItem {
                    request_id: request_id.into(),
                    listing_status: listing_status.into(),
                    steam_listing_id: listing_id.map(str::to_owned),
                    verified_on_mylistings: false,
                    ..original.clone()
                });
            }
            let result = project_live_market_listings(&disk, &disk.accounts.accounts[0]);
            let listings = result["listings"].as_array().unwrap();
            assert_eq!(listings.len(), 1);
            assert_eq!(listings[0]["listingId"], "L-888");
            let status = project_live_market_status(
                &disk, &PoolRunSnapshot::default(), &DaemonSnapshot::default(), false,
            );
            assert_eq!(status["tasks"].as_array().unwrap().len(), 5);
        }

        #[test]
        fn missing_inventory_never_claims_a_read_or_guesses_the_wallet_currency() {
            let mut disk = sample_disk_snapshot();
            let account = &disk.accounts.accounts[0];
            let unknown = project_live_market_inventory(&disk, account);
            assert!(unknown["currency"].is_null());
            disk.wallet_cache_by_profile.insert(account.profile.clone(), AccountWalletCacheRecord {
                profile: account.profile.clone(),
                steam_id: account.steam_id.clone(),
                currency: 8,
                market_minimum: None,
                currency_increment: None,
                balance_minor: Some(0),
                delayed_balance_minor: None,
                updated_at_ms: disk.fetched_at_ms,
            });
            let jpy = project_live_market_inventory(&disk, account);
            assert_eq!(jpy["currency"], 8);
            for inventory in [unknown, jpy] {
                assert_eq!(inventory["readState"], "not_read");
                assert_eq!(inventory["complete"], false);
                assert!(inventory["readAt"].is_null());
                assert!(inventory["assets"].as_array().unwrap().is_empty());
            }
        }
    }

    #[test]
    fn projects_live_state_rows_and_invariants() {
        let mut disk = sample_disk_snapshot();
        let mut rt = PoolRunSnapshot::default();
        rt.running = true;
        rt.mode = "live-gameplay".into();
        rt.accounts.insert(
            "m-76561198000000001".into(),
            AccountRuntimeStatus {
                profile: "m-76561198000000001".into(),
                steam_id: Some("76561198000000001".into()),
                state: "running".into(),
                proxy_route: None,
                clash_node_label: Some("JP-Tokyo-01".into()),
                logout_status: None,
                blocked_reason: None,
                disconnect_reason: None,
                engine: Some(HeadlessRunSummary {
                    ok: true,
                    profile: "m-76561198000000001".into(),
                    dry_run: false,
                    cycles_completed: 5,
                    run_id: Some("run-1".into()),
                    starters_selected: true,
                    reconciles_committed: 5,
                    incubations_started: 1,
                    hatches_claimed: 1,
                    monsters_released: 0,
                    recovered_intents: 0,
                    mastery_purchased: 2,
                    boxes_opened: 3,
                    equipment_disassembled: 1,
                    exports_submitted: 1,
                    planned_stage: Some("normal-22".into()),
                    strategy_actions: vec!["opened 3 boxes".into()],
                    blocked_reason: None,
                    actions: vec!["cycle 1".into(), "cycle 2".into(), "cycle 3".into(), "cycle 4".into()],
                    error: None,
                }),
                session_cycles_completed: 5,
                error: None,
                updated_at_ms: 1_700_000_250_000,
            },
        );
        let daemon = DaemonSnapshot {
            running: true,
            ..DaemonSnapshot::default()
        };

        let rows = project_live_state_rows(&disk, &rt, &daemon, false);
        assert_eq!(rows.len(), 3);

        // Verify tbh-state-stream.js checkRow invariants on all rows.
        for row in &rows {
            let prof = row["profile"].as_str().unwrap();
            let sid = row["steamid"].as_str().unwrap();
            let cid = row["clientId"].as_str().unwrap();
            assert_eq!(prof, format!("m-{sid}"));
            assert_eq!(cid, format!("lite:{sid}"));
        }

        // Row 0: active running account
        assert_eq!(rows[0]["state"], "协议运行中");
        assert_eq!(rows[0]["enabled"], true);
        assert_eq!(rows[0]["snapshot"]["loggedIn"], true);
        assert_eq!(rows[0]["snapshot"]["stage"]["name"], "normal 第 22 关");
        assert_eq!(rows[0]["tbh"]["job"]["state"], "running");
        assert_eq!(rows[0]["tbh"]["job"]["progress"]["completedCycles"], 5);
        assert!(rows[0]["logs"].as_array().unwrap().len() <= 3);

        // Row 1: blocked account with poolBlock metadata
        assert_eq!(rows[1]["state"], "已阻断");
        assert_eq!(rows[1]["enabled"], false);
        let rev = &rows[1]["reviews"][0];
        assert_eq!(rev["operation"], "reconciliation");
        assert_eq!(rev["blocking"], true);
        assert_eq!(rev["poolBlock"]["source"], "primary");
        assert_eq!(rev["poolBlock"]["reasonCode"], "UNKNOWN_WRITE_RESULT");
        assert_eq!(rev["poolBlock"]["inFlightRequestIds"][0], "req-in-flight-1");

        // Row 2: disabled account
        assert_eq!(rows[2]["state"], "已禁用");
        assert_eq!(rows[2]["enabled"], false);

        // Detail mode returns full logs (> 3)
        let detail_row = project_live_state_row(&disk, &disk.accounts.accounts[0], &rt, &daemon, true);
        assert!(detail_row["logs"].as_array().unwrap().len() > 3);

        // Trimming strips actions/strategy_actions but keeps summary counters
        let trimmed = trim_pool_run_snapshot(rt);
        let eng = trimmed.accounts["m-76561198000000001"]
            .engine
            .as_ref()
            .unwrap();
        assert!(eng.actions.is_empty());
        assert!(eng.strategy_actions.is_empty());
        assert_eq!(eng.cycles_completed, 5);
        let mut rt = trimmed;
        let profile = disk.accounts.accounts[0].profile.clone();
        disk.wallet_cache_by_profile.insert(profile.clone(), AccountWalletCacheRecord {
            profile: profile.clone(), steam_id: disk.accounts.accounts[0].steam_id.clone(),
            currency: 8, balance_minor: Some(0), delayed_balance_minor: Some(136907), updated_at_ms: 123,
            market_minimum: None, currency_increment: None,
        });
        for (state, queued) in [("starting", 1), ("authenticating", 1), ("running", 0), ("blocked", 0)] {
            let account = rt.accounts.get_mut(&profile).unwrap();
            account.state = state.into();
            account.engine = None;
            account.session_cycles_completed = 7;
            let rows = project_live_state_rows(&disk, &rt, &daemon, false);
            let accounts = project_live_accounts_response(&disk, &rt, &daemon);
            assert_eq!(accounts["queued"], queued);
            assert_eq!(rows[0]["accountSession"], accounts["accounts"][0]);
            assert_eq!(rows[0]["accountSession"]["queued"], queued > 0);
            assert_eq!(rows[0]["accountSession"]["balanceMinor"], 0);
            assert_eq!(rows[0]["accountSession"]["delayedBalanceMinor"], 136907);
            assert_eq!(rows[0]["accountSession"]["delayedBalanceFen"], 136907);
            assert_eq!(rows[0]["accountSession"]["walletCurrency"], 8);
            assert_eq!(rows[0]["accountSession"]["walletCheckedAt"], 123);
            assert_eq!(rows[0]["tbh"]["job"]["progress"]["completedCycles"], 7);
        }
    }

    #[test]
    fn projects_accounts_network_and_market_dtos_without_credential_leak() {
        let disk = sample_disk_snapshot();
        let rt = PoolRunSnapshot::default();
        let daemon = DaemonSnapshot::default();

        // /api/accounts
        let accts = project_live_accounts_response(&disk, &rt, &daemon);
        assert_eq!(accts["networkEnabled"], true);
        let list = accts["accounts"].as_array().unwrap();
        assert_eq!(list.len(), 3);
        assert_eq!(list[0]["connected"], true);
        assert_eq!(list[0]["box"], "JP-Tokyo-01 (203.0.113.10) · 2FA");
        assert!(list[0]["message"].is_null());
        assert_eq!(list[1]["status"], "需要处理");
        assert_eq!(list[1]["connected"], false);
        assert_eq!(list[2]["status"], "需要处理");

        // /api/account-network must NEVER leak username/password
        let net_json = project_live_account_network(&disk);
        let serialized = net_json.to_string();
        assert!(!serialized.contains("secret-user"));
        assert!(!serialized.contains("secret-pass"));
        assert_eq!(net_json["proxies"][0]["ready"], true);
        assert_eq!(net_json["proxies"][0]["enabledBindings"], 1);
        assert_eq!(net_json["accounts"][0]["exit"], "203.0.113.10");

        // /api/market/status & /api/market/listings (default idle daemon, live market disabled)
        let mstatus = project_live_market_status(&disk, &rt, &daemon, false);
        assert_eq!(mstatus["livePool"], true);
        assert_eq!(mstatus["anchor"]["key"], DEFAULT_ANCHOR_KEY);
        assert_eq!(mstatus["anchor"]["hashName"], "EXP Bread King");
        assert_eq!(mstatus["anchor"]["currency"], 1);
        assert_eq!(mstatus["anchor"]["lowestFen"], 13);
        assert_eq!(mstatus["anchor"]["medianFen"], 14);
        assert_eq!(mstatus["anchor"]["effectiveThresholdFen"], 13);
        assert_eq!(mstatus["anchor"]["sellListings"], 42);
        assert_eq!(mstatus["anchor"]["updatedAtMs"], 1_700_000_080_000i64);
        assert_eq!(mstatus["profiles"].as_array().unwrap().len(), 3);
        assert_eq!(mstatus["profiles"][0]["effectiveThresholdFen"], 13);
        assert_eq!(mstatus["profiles"][0]["policy"]["enabled"], false);
        assert_eq!(mstatus["profiles"][0]["policy"]["threshold"], "0.13");
        assert_eq!(mstatus["profiles"][0]["policy"]["pricing"]["underpricePrice"], "0.00");
        assert_eq!(mstatus["profiles"][0]["policy"]["pricing"]["buyModeEnabled"], true);
        assert_eq!(mstatus["profiles"][0]["policy"]["pricing"]["buyModeThresholdPercent"], 20);
        assert_eq!(mstatus["profiles"][0]["policy"]["pricing"]["buyModeMinBuyCount"], 1);
        assert_eq!(mstatus["profiles"][0]["autoSell"]["enabled"], false);
        assert_eq!(mstatus["quotes"][0]["hash"], "EXP Bread King");
        assert_eq!(mstatus["tasks"][0]["status"], "listed");

        // /api/market/status with running daemon built from REAL DaemonConfig::public_view()
        let daemon_cfg = crate::daemon::DaemonConfig {
            pool_args: platform_pool::pool_types::PoolRunArgs {
                data_dir: std::path::PathBuf::from("."),
                profiles: vec![],
                all: true,
                limit: None,
                enable_live_session: true,
                enable_live_gameplay: true,
                dry_run: false,
                loopback_api_base: None,
                proxy: None,
                clash_node: None,
                clash_config: None,
                allow_insecure_tls: false,
                fixture_ticket_hex: None,
                steamkit_exe: None,
                cm_endpoint: None,
                device_id_prefix: None,
                auth_concurrency: 10,
                stagger_ms: 200,
                stage: 1,
                difficulty: "normal".to_string(),
                max_cycles: 60,
                reconcile_interval_secs: 30,
                fast_sleep_for_test: false,
                auto_select_starters: false,
                auto_incubate: false,
                auto_claim_ready: false,
                auto_release_below_grade: None,
                strategy: platform_pool::pool_types::AutomationStrategyConfig {
                    auto_export_market: true,
                    min_market_price_minor: 5,
                    market_price_anchor_key: Some(DEFAULT_ANCHOR_KEY.to_string()),
                    ..platform_pool::pool_types::AutomationStrategyConfig::default()
                },
                market_currency: 1,
                market_price_lookup: std::collections::BTreeMap::new(),
                thin_market_keys: std::collections::BTreeSet::new(),
            },
            price_refresh: crate::daemon::PriceRefreshConfig::default(),
            proxy_heal: platform_pool::proxy_heal::ProxyHealConfig::default(),
            market_batch: crate::market_batch::MarketBatchConfig {
                enabled: true,
                dry_run: false,
                undercut_minor: 2,
                buy_mode_enabled: false,
                buy_mode_threshold_percent: 15,
                buy_mode_min_buy_count: 3,
                ..crate::market_batch::MarketBatchConfig::default()
            },
            market_reprice: crate::market_reprice::MarketRepriceConfig::default(),
            dynamic_threshold: crate::daemon::DynamicThresholdConfig::default(),
            round_interval_secs: 30,
            max_rounds: None,
            consecutive_failure_pause_threshold: 3,
            max_backoff_secs: 600,
        };
        let active_daemon = DaemonSnapshot {
            running: true,
            mode: "live-daemon-gameplay".into(),
            market_batch: crate::market_batch::MarketBatchSnapshot {
                enabled: true,
                dry_run: false,
                ..Default::default()
            },
            config: daemon_cfg.public_view(),
            ..DaemonSnapshot::default()
        };
        let mstatus_active = project_live_market_status(&disk, &rt, &active_daemon, true);
        assert_eq!(mstatus_active["profiles"][0]["policy"]["enabled"], true);
        assert_eq!(mstatus_active["profiles"][0]["autoSell"]["enabled"], true);
        assert_eq!(mstatus_active["profiles"][0]["policy"]["pricing"]["underpricePrice"], "0.02");
        assert_eq!(mstatus_active["profiles"][0]["policy"]["pricing"]["buyModeEnabled"], false);
        assert_eq!(mstatus_active["profiles"][0]["policy"]["pricing"]["buyModeThresholdPercent"], 15);
        assert_eq!(mstatus_active["profiles"][0]["policy"]["pricing"]["buyModeMinBuyCount"], 3);
        // Blocked and disabled accounts must remain policy.enabled=false and autoSell.enabled=false
        assert_eq!(mstatus_active["profiles"][1]["policy"]["enabled"], false);
        assert_eq!(mstatus_active["profiles"][1]["autoSell"]["enabled"], false);
        assert_eq!(mstatus_active["profiles"][2]["policy"]["enabled"], false);
        assert_eq!(mstatus_active["profiles"][2]["autoSell"]["enabled"], false);

        // When live market control is enabled on serve, but daemon market_batch is disabled or dry-run,
        // autoSell.enabled MUST remain false (no false positive).
        let mut no_batch_daemon = active_daemon.clone();
        no_batch_daemon.market_batch.enabled = false;
        let mstatus_no_batch = project_live_market_status(&disk, &rt, &no_batch_daemon, true);
        assert_eq!(mstatus_no_batch["profiles"][0]["policy"]["enabled"], true);
        assert_eq!(mstatus_no_batch["profiles"][0]["autoSell"]["enabled"], false);

        // Dry-run daemon must NEVER project policy.enabled=true even if autoExportMarket=true in config.
        let mut dry_daemon = active_daemon.clone();
        dry_daemon.mode = "live-daemon-dry-run".into();
        let mstatus_dry = project_live_market_status(&disk, &rt, &dry_daemon, true);
        assert_eq!(mstatus_dry["profiles"][0]["policy"]["enabled"], false);

        // Effective threshold honors max(minMarketPriceMinor, anchor_price) and reports missing=true when absent.
        let mut high_floor_cfg = daemon_cfg.clone();
        high_floor_cfg.pool_args.strategy.min_market_price_minor = 35;
        let high_floor_daemon = DaemonSnapshot {
            running: true,
            mode: "live-daemon-gameplay".into(),
            config: high_floor_cfg.public_view(),
            ..DaemonSnapshot::default()
        };
        let mstatus_floor = project_live_market_status(&disk, &rt, &high_floor_daemon, false);
        assert_eq!(mstatus_floor["anchor"]["lowestFen"], 13);
        assert_eq!(mstatus_floor["anchor"]["minFloorFen"], 35);
        assert_eq!(mstatus_floor["anchor"]["effectiveThresholdFen"], 35);
        assert_eq!(mstatus_floor["anchor"]["missing"], false);

        // Unanchored daemon (marketPriceAnchorKey=None, minMarketPriceMinor=5, Bread King=13):
        // effectiveThresholdFen MUST be 5 (NOT 13) and anchor.configured == false.
        let mut unanchored_cfg = daemon_cfg.clone();
        unanchored_cfg.pool_args.strategy.market_price_anchor_key = None;
        unanchored_cfg.pool_args.strategy.min_market_price_minor = 5;
        let unanchored_daemon = DaemonSnapshot {
            running: true,
            mode: "live-daemon-gameplay".into(),
            config: unanchored_cfg.public_view(),
            ..DaemonSnapshot::default()
        };
        let mstatus_unanchored = project_live_market_status(&disk, &rt, &unanchored_daemon, false);
        assert_eq!(mstatus_unanchored["anchor"]["configured"], false);
        assert_eq!(mstatus_unanchored["anchor"]["effectiveThresholdFen"], 5);
        assert_eq!(mstatus_unanchored["profiles"][0]["policy"]["threshold"], "0.05");

        // Scoped daemon (all=false, profiles=["m-76561198000000999"]):
        // out-of-scope account `m-76561198000000001` MUST NOT project policy.enabled=true or autoSell.enabled=true.
        let mut scoped_cfg = daemon_cfg.clone();
        scoped_cfg.pool_args.all = false;
        scoped_cfg.pool_args.profiles = vec!["m-76561198000000999".to_string()];
        let scoped_daemon = DaemonSnapshot {
            running: true,
            mode: "live-daemon-gameplay".into(),
            market_batch: crate::market_batch::MarketBatchSnapshot {
                enabled: true,
                dry_run: false,
                ..Default::default()
            },
            config: scoped_cfg.public_view(),
            ..DaemonSnapshot::default()
        };
        let empty_rt = PoolRunSnapshot::default();
        let mstatus_scoped = project_live_market_status(&disk, &empty_rt, &scoped_daemon, true);
        assert_eq!(mstatus_scoped["profiles"][0]["policy"]["enabled"], false);
        assert_eq!(mstatus_scoped["profiles"][0]["autoSell"]["enabled"], false);

        // Threshold fallback: latest_lowest_minor == 0 -> rolling_median_minor; None -> minFloorFen + missing=true
        let mut disk_fallback = sample_disk_snapshot();
        disk_fallback.anchor_baseline.as_mut().unwrap().latest_lowest_minor = 0;
        let mstatus_median = project_live_market_status(&disk_fallback, &rt, &daemon, false);
        assert_eq!(mstatus_median["anchor"]["effectiveThresholdFen"], 14);
        assert_eq!(mstatus_median["profiles"][0]["policy"]["threshold"], "0.14");
        disk_fallback.anchor_baseline = None;
        let mstatus_default = project_live_market_status(&disk_fallback, &rt, &daemon, false);
        assert_eq!(mstatus_default["anchor"]["effectiveThresholdFen"], 5);
        assert_eq!(mstatus_default["anchor"]["missing"], true);
        assert_eq!(mstatus_default["profiles"][0]["policy"]["threshold"], "0.05");

        let listings = project_live_market_listings(&disk, &disk.accounts.accounts[0]);
        assert_eq!(listings["complete"], true);
        assert_eq!(listings["listings"][0]["listingId"], "L-888");
        assert_eq!(listings["listings"][0]["state"], "listed");
        assert_eq!(listings["listings"][0]["fen"], 13);

        // UYU wallet cache + FX conversion projection for /api/accounts, /api/market/status, /api/market/listings
        let mut disk_uyu = sample_disk_snapshot();
        disk_uyu.anchor_baseline.as_mut().unwrap().latest_lowest_minor = 6;
        disk_uyu.baselines[0].latest_lowest_minor = 6;
        disk_uyu.wallet_cache_by_profile.insert(
            disk_uyu.accounts.accounts[0].profile.clone(),
            AccountWalletCacheRecord {
                profile: disk_uyu.accounts.accounts[0].profile.clone(),
                steam_id: disk_uyu.accounts.accounts[0].steam_id.clone(),
                currency: 41,
                market_minimum: Some(100),
                currency_increment: Some(100),
                balance_minor: Some(500),
                delayed_balance_minor: Some(1200),
                updated_at_ms: 1_700_000_250_000,
            },
        );
        disk_uyu.market_listings[0].currency = Some(41);
        disk_uyu.market_listings[0].buyer_fen = Some(400);
        let mut fx_rates = BTreeMap::new();
        fx_rates.insert(
            "CNY".to_string(),
            platform_pool::statistics::FxQuote {
                rate: 1.0,
                date: "2026-11-29".into(),
            },
        );
        fx_rates.insert(
            "USD".to_string(),
            platform_pool::statistics::FxQuote {
                rate: 7.2,
                date: "2026-11-29".into(),
            },
        );
        fx_rates.insert(
            "UYU".to_string(),
            platform_pool::statistics::FxQuote {
                rate: 0.18,
                date: "2026-11-29".into(),
            },
        );
        disk_uyu.fx_snapshot = Some(FxRateSnapshot {
            source: "test".into(),
            url: "".into(),
            checked_at: 1_700_000_250_000,
            rates: fx_rates,
        });
        let accts_uyu = project_live_accounts_response(&disk_uyu, &rt, &daemon);
        assert_eq!(accts_uyu["accounts"][0]["walletCurrency"], 41);
        assert_eq!(accts_uyu["accounts"][0]["balanceMinor"], 500);
        assert_eq!(accts_uyu["accounts"][0]["delayedBalanceMinor"], 1200);
        assert_eq!(accts_uyu["accounts"][0]["delayedBalanceFen"], 1200);
        let mstatus_uyu = project_live_market_status(&disk_uyu, &rt, &daemon, false);
        assert_eq!(mstatus_uyu["profiles"][0]["wallet"]["currency"], 41);
        assert_eq!(mstatus_uyu["profiles"][0]["wallet"]["delayedBalanceMinor"], 1200);
        assert_eq!(mstatus_uyu["profiles"][0]["wallet"]["delayedBalanceFen"], 1200);
        assert_eq!(mstatus_uyu["profiles"][0]["effectiveThresholdFen"], 9);
        assert_eq!(mstatus_uyu["profiles"][0]["policy"]["threshold"], "0.09");
        let listings_uyu = project_live_market_listings(&disk_uyu, &disk_uyu.accounts.accounts[0]);
        // 6 USD cents * (7.2 / 0.18) = 240 UYU minor (2.40 UYU)
        assert_eq!(listings_uyu["listings"][0]["currency"], 41);
        assert_eq!(listings_uyu["listings"][0]["fen"], 240);
    }

    #[tokio::test]
    async fn disk_cache_caches_and_invalidates_cleanly() {
        let tmp = std::env::temp_dir().join(format!(
            "a3-web-proj-cache-test-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let cache = LivePoolDiskCache::default();

        let s1 = cache.get_or_load(tmp.clone(), 1, None).await;
        let s2 = cache.get_or_load(tmp.clone(), 1, None).await;
        assert!(Arc::ptr_eq(&s1, &s2));

        cache.invalidate();
        let s3 = cache.get_or_load(tmp.clone(), 1, None).await;
        assert!(!Arc::ptr_eq(&s1, &s3));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn disconnected_runtime_state_projects_as_failed_not_idle() {
        let disk = sample_disk_snapshot();
        let acct = &disk.accounts.accounts[0];
        let mut rt = PoolRunSnapshot::default();
        rt.mode = "live-gameplay".into();
        rt.running = true;
        rt.accounts.insert(
            acct.profile.clone(),
            AccountRuntimeStatus {
                profile: acct.profile.clone(),
                steam_id: Some(acct.steam_id.clone()),
                state: "disconnected".into(),
                proxy_route: None,
                clash_node_label: Some("JP-01".into()),
                logout_status: None,
                blocked_reason: None,
                disconnect_reason: Some("remote-disconnect".into()),
                engine: None,
                session_cycles_completed: 10,
                error: None,
                updated_at_ms: 1_700_000_000_000,
            },
        );
        let daemon = DaemonSnapshot {
            running: true,
            ..DaemonSnapshot::default()
        };
        let row = project_live_state_row(&disk, acct, &rt, &daemon, false);
        assert_eq!(row["state"], "运行异常");
        assert_eq!(row["tbh"]["job"]["state"], "failed");
        assert_eq!(row["error"], "remote-disconnect");
        assert_eq!(row["lastResult"], "remote-disconnect");
    }

    #[test]
    fn worker_runtime_dir_overlays_pending_exports_and_newer_checkpoints_without_double_counting() {
        let base = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join(".private")
            .join("tmp")
            .join(format!("worker-overlay-{}", uuid::Uuid::new_v4()));
        let data_dir = base.join("data");
        let worker_dir = base.join("worker-rt");
        std::fs::create_dir_all(&data_dir).unwrap();
        let steam_id = "76561198000012345";
        let profile = format!("m-{steam_id}");

        let accounts_payload = json!({
            "schema": "a3-accounts-v1",
            "accounts": {
                steam_id: {
                    "profile": profile,
                    "steamId": steam_id,
                    "account": "acc1",
                    "source": "test",
                    "importedAtMs": 1_000i64,
                    "disabled": false
                }
            }
        });
        let encrypted = a3_win::dpapi::dpapi_protect_json(&accounts_payload).unwrap();
        let envelope = json!({
            "format": "a3-dpapi-v1",
            "schema": "a3-accounts-v1",
            "encrypted": encrypted,
        });
        std::fs::write(
            data_dir.join("accounts.dpapi.json"),
            serde_json::to_vec_pretty(&envelope).unwrap(),
        )
        .unwrap();

        let primary_db =
            platform_pool::pool_import::account_ledger_path_for_mode(&data_dir, &profile, false)
                .unwrap();
        std::fs::create_dir_all(primary_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&primary_db).unwrap();
        a3_ledger::save_run_checkpoint(
            &primary_db,
            &RunCheckpoint {
                profile: profile.clone(),
                run_id: "old-run".into(),
                stage: 40,
                difficulty: "abyss".into(),
                total_kills: 100,
                total_boss_kills: 10,
                egg_total: 5,
                box_total: 10,
                kill_gold_earned_total: 1000,
                next_settle_after_ms: 30_000,
                save_generation: 0,
                updated_at_ms: 1_000,
            },
        )
        .unwrap();
        a3_ledger::upsert_market_listing(
            &primary_db,
            &MarketListingLedgerRecord {
                request_id: "hub:76561198000012345:5045040:777001".into(),
                profile: profile.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "777001".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("777001".into()),
                market_hash_name: None,
                available_at_ms: Some(2_000),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: Some(0),
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: 2_000,
                updated_at_ms: 2_000,
            },
        )
        .unwrap();

        let worker_db = worker_dir.join(steam_id).join("gameplay.sqlite");
        std::fs::create_dir_all(worker_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&worker_db).unwrap();
        a3_ledger::save_run_checkpoint(
            &worker_db,
            &RunCheckpoint {
                profile: profile.clone(),
                run_id: "new-run".into(),
                stage: 44,
                difficulty: "abyss".into(),
                total_kills: 500,
                total_boss_kills: 50,
                egg_total: 25,
                box_total: 40,
                kill_gold_earned_total: 5000,
                next_settle_after_ms: 30_000,
                save_generation: 0,
                updated_at_ms: 9_000,
            },
        )
        .unwrap();
        // 1. Pending export in 3h hold -> MUST appear in overlay with source="worker", in_hold=true, can_resume=false
        a3_ledger::upsert_market_listing(
            &worker_db,
            &MarketListingLedgerRecord {
                request_id: "req-worker-egg-1".into(),
                profile: profile.clone(),
                asset_kind: "egg".into(),
                instance_id: "egg-uuid-1".into(),
                export_status: "pending_hold".into(),
                grant_id: Some("grant-1".into()),
                steam_item_id: None,
                market_hash_name: None,
                available_at_ms: Some(9_999_999_999_999),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "awaiting_hold_release".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: 5_000,
                updated_at_ms: 5_000,
            },
        )
        .unwrap();
        // 2. Already handed-off row -> MUST NOT double count
        a3_ledger::upsert_market_listing(
            &worker_db,
            &MarketListingLedgerRecord {
                request_id: "req-worker-handed-off".into(),
                profile: profile.clone(),
                asset_kind: "monster".into(),
                instance_id: "mon-uuid-1".into(),
                export_status: "granted".into(),
                grant_id: Some("grant-2".into()),
                steam_item_id: Some("777001".into()),
                market_hash_name: None,
                available_at_ms: Some(2_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "handed_off_to_core".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: 2_000,
                updated_at_ms: 2_000,
            },
        )
        .unwrap();

        let snap = load_live_pool_disk_snapshot_scoped_with_workers(
            &data_dir,
            1,
            None,
            &[worker_dir],
        );
        assert_eq!(snap.accounts.accounts.len(), 1);
        let acct = &snap.accounts.accounts[0];
        assert_eq!(acct.checkpoint.as_ref().unwrap().stage, 44);
        assert_eq!(acct.checkpoint.as_ref().unwrap().egg_total, 25);
        assert_eq!(acct.market.total, 2);
        assert_eq!(acct.market.pending_hold, 1);
        assert_eq!(acct.market.ready_to_list, 1);

        let worker_item = snap
            .market_listings
            .iter()
            .find(|i| i.request_id == "req-worker-egg-1")
            .unwrap();
        assert_eq!(worker_item.source, "worker");
        assert!(worker_item.in_hold);
        assert!(!worker_item.can_resume);
        assert!(!worker_item.can_list_steam_asset);

        let _ = std::fs::remove_dir_all(&base);
    }
}
