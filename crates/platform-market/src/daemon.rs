//! 7x24 Daemon Orchestrator & Periodic Steam Market Price Refresher.
//!
//! Coordinates continuous or bounded multi-account pool rounds with:
//! - Single-instance `<data_dir>/daemon.lock` mutual exclusion (Windows `share_mode(0)` +
//!   opened-handle reparse/hard-link verification),
//! - Optional periodic Steam Market price scanning serialized in-process (`price_scan_lock`) and
//!   cross-process (`<data_dir>/price-scan.lock`),
//! - Circuit-breaker exponential backoff on consecutive round failures,
//! - Cancellation-safe graceful shutdown for both CLI (`run-daemon`) and Web (`/api/daemon/*`).

use crate::market_batch::{
    run_market_resume_batch, MarketBatchConfig, MarketBatchSnapshot,
};
use crate::market_reprice::{
    run_market_reprice_sweep, MarketRepriceConfig, MarketRepriceSnapshot,
};
use crate::price_refresh::{
    enqueue_exported_asset as enqueue_asset_to_ledger, install_shared_web_cookie_provider,
    scan_market_prices_for_app, SharedWebCookieProviderGuard,
};
pub use crate::price_refresh::SharedWebCookieProvider;
use a3_market::{SharedPriceCache, SteamRequestGate};
use a3_proxy::ProxySpec;
use platform_ipc::{MarketEnqueueRequest, MarketEnqueueResponse};
use platform_pool::pool_import::{
    canonicalize_account_identity, guard_data_dir, resolve_account_proxy_binding_from_net,
    AccountProxyBindingResolution,
};
use platform_pool::pool_types::{
    acquire_exclusive_lock_file, check_regular_db_file, current_resident_shared_handles,
    default_automation_config_public_view, default_runtime_config_public_view,
    load_clash_nodes_from_source, load_local_market_valuation, select_clash_node,
    validate_pool_run_args, AutomationStrategyConfig, ExclusiveLockFile, PoolRunArgs,
    PoolRunReport, PoolRunSnapshot, ResidentSharedHandles, ResidentSharedHandlesGuard,
    ScanMarketPricesArgs, ScanMarketPricesReport,
};
use platform_pool::proxy_heal::{
    is_missing_or_invalid_clash_binding_error, query_proxy_heal_health_with_config,
    query_ready_proxy_count, run_proxy_self_heal, ProxyHealConfig, ProxyHealSnapshot,
    ProxyHealTracker,
};
use platform_pool::resident_proxy::{ResidentProxyNode, ResidentProxyRouter};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub use platform_pool::pool_types::{
    log_and_sanitize_error, sanitize_pool_run_snapshot, sanitize_public_error,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceSnapshotResponse {
    pub currency_id: i64,
    pub updated_at_ms: i64,
    pub baseline_count: usize,
    pub prices: BTreeMap<String, i64>,
    pub thin_market_keys: Vec<String>,
}

const NETWORK_CACHE_TTL: Duration = Duration::from_secs(4);
const SALES_SYNC_FAIL_BACKOFF_MS: i64 = 60 * 60 * 1_000;
const SALES_SYNC_LOCK_CONTENTION_DEFER_MS: i64 = 60 * 1_000;
/// Extended baseline freshness window (24 hours) for non-A3 games (e.g. BoS `5367810`).
/// Live listing prices are always fetched fresh from the Steam orderbook by `market_batch`;
/// keeping thin high-value items (e.g. Supreme / Transcendent gear with 1 listing that briefly
/// sells out) visible in export valuation prevents them from dropping to 0 and stalling in storage.
pub const NON_A3_EXPORT_BASELINE_MAX_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SalesSyncErrorDisposition {
    BreakLoop,
    ShortDeferLockContention(i64),
    LongBackoff(i64),
}

fn classify_sales_sync_error(err: &str) -> SalesSyncErrorDisposition {
    if err.contains("CANCELLED_BY_SHUTDOWN")
        || err.contains("429")
        || err.contains("GateThrottled")
    {
        return SalesSyncErrorDisposition::BreakLoop;
    }
    let lower = err.to_ascii_lowercase();
    let has_os_error = |code: &str| {
        let needle = format!("os error {code}");
        lower.match_indices(&needle).any(|(idx, _)| {
            lower
                .as_bytes()
                .get(idx + needle.len())
                .is_none_or(|b| !b.is_ascii_digit())
        })
    };
    let is_perm_or_path_err = has_os_error("5")
        || has_os_error("2")
        || has_os_error("3")
        || lower.contains("access is denied")
        || lower.contains("permission denied")
        || lower.contains("reparse")
        || lower.contains("symlink");
    let is_market_lock_contention = !is_perm_or_path_err
        && (has_os_error("32")
            || has_os_error("33")
            || lower.contains("sharing violation")
            || lower.contains("already holds market.lock"));
    if is_market_lock_contention {
        return SalesSyncErrorDisposition::ShortDeferLockContention(
            SALES_SYNC_LOCK_CONTENTION_DEFER_MS,
        );
    }
    SalesSyncErrorDisposition::LongBackoff(SALES_SYNC_FAIL_BACKOFF_MS)
}

/// Decoupled multi-game pool coordinator replacing in-process A3 `PoolOrchestrator`.
/// Maintains the hot `SharedPriceCache`, resident Mihomo proxy router handles, a 4s-TTL
/// decrypted `AccountNetworkData` cache, and a pluggable external worker `PoolRunSnapshot`
/// updated by `steam-core`'s worker heartbeats.
pub struct PoolOrchestrator {
    data_dir: PathBuf,
    price_cache: Arc<SharedPriceCache>,
    dynamic_export_threshold_minor: Arc<AtomicI64>,
    active_strategy: RwLock<Option<AutomationStrategyConfig>>,
    external_snapshot: Arc<RwLock<Option<PoolRunSnapshot>>>,
    external_worker_managed: AtomicBool,
    network_cache: RwLock<Option<(Instant, Arc<a3_proxy::network_store::AccountNetworkData>)>>,
    admission_closed: AtomicBool,
    next_batch_id: AtomicU64,
    active_batch_id: AtomicU64,
    stop_tx: Mutex<Option<watch::Sender<bool>>>,
    /// Per-(steam_id, clash_fp) consecutive CM transport failure streak within a 10m window so
    /// opaque `stage=connect result=0` failures wait one retry before triggering migration.
    cm_failure_streaks: Mutex<BTreeMap<(String, String), (u32, i64)>>,
    /// Per-(steam_id, clash_fp) consecutive worker backend HTTP transport failure streak within a
    /// 10m window (kept separate from `cm_failure_streaks` so reused Steam CM connections never
    /// wipe out backend API transport failures on a split-broken exit like Traymon-unreachable).
    backend_failure_streaks: Mutex<BTreeMap<(String, String), (u32, i64)>>,
    /// Optional `steam-core` shared SteamBroker web cookie provider bound to `self.data_dir`.
    shared_web_cookie_provider:
        Mutex<Option<(Arc<dyn SharedWebCookieProvider>, SharedWebCookieProviderGuard)>>,
}

impl PoolOrchestrator {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            price_cache: Arc::new(SharedPriceCache::new(a3_market::DEFAULT_BASELINE_MAX_AGE_MS)),
            dynamic_export_threshold_minor: Arc::new(AtomicI64::new(-1)),
            active_strategy: RwLock::new(None),
            external_snapshot: Arc::new(RwLock::new(None)),
            external_worker_managed: AtomicBool::new(false),
            network_cache: RwLock::new(None),
            admission_closed: AtomicBool::new(false),
            next_batch_id: AtomicU64::new(1),
            active_batch_id: AtomicU64::new(0),
            stop_tx: Mutex::new(None),
            cm_failure_streaks: Mutex::new(BTreeMap::new()),
            backend_failure_streaks: Mutex::new(BTreeMap::new()),
            shared_web_cookie_provider: Mutex::new(None),
        }
    }

    /// Installs or clears the `SharedWebCookieProvider` for this orchestrator's `data_dir` so
    /// market sell, batch resume, reprice, sales sync, and cookie-profile price scans reuse the
    /// shared `SteamBroker` CM session instead of spawning duplicate `SteamKitProbe` logins.
    pub fn set_shared_web_cookie_provider(
        &self,
        provider: Option<Arc<dyn SharedWebCookieProvider>>,
    ) {
        let mut slot = self
            .shared_web_cookie_provider
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *slot = provider.map(|p| {
            let guard = install_shared_web_cookie_provider(&self.data_dir, Arc::clone(&p));
            (p, guard)
        });
    }

    pub fn shared_web_cookie_provider(&self) -> Option<Arc<dyn SharedWebCookieProvider>> {
        self.shared_web_cookie_provider
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(p, _)| Arc::clone(p))
    }

    pub fn set_active_strategy(&self, strategy: Option<AutomationStrategyConfig>) {
        let mut guard = self
            .active_strategy
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = strategy;
    }

    pub fn active_strategy(&self) -> Option<AutomationStrategyConfig> {
        self.active_strategy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_external_worker_managed(&self, managed: bool) {
        self.external_worker_managed
            .store(managed, Ordering::Release);
    }

    pub fn is_external_worker_managed(&self) -> bool {
        self.external_worker_managed.load(Ordering::Acquire)
    }

    pub fn invalidate_network_cache(&self) {
        let mut guard = self
            .network_cache
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }

    fn load_cached_network_data(&self) -> Option<Arc<a3_proxy::network_store::AccountNetworkData>> {
        {
            let guard = self
                .network_cache
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((fetched_at, data)) = guard.as_ref() {
                if fetched_at.elapsed() < NETWORK_CACHE_TTL {
                    return Some(Arc::clone(data));
                }
            }
        }
        let store = a3_proxy::network_store::AccountNetworkStore::new(&self.data_dir);
        let data = match check_regular_db_file(store.path()) {
            Ok(true) => store.load().ok()?,
            Ok(false) => a3_proxy::network_store::AccountNetworkData::default(),
            Err(_) => return None,
        };
        let arc = Arc::new(data);
        let mut guard = self
            .network_cache
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some((Instant::now(), Arc::clone(&arc)));
        Some(arc)
    }

    pub fn price_cache(&self) -> &SharedPriceCache {
        &self.price_cache
    }

    pub fn price_cache_arc(&self) -> Arc<SharedPriceCache> {
        Arc::clone(&self.price_cache)
    }

    pub fn set_dynamic_export_threshold_minor(&self, val: Option<i64>) {
        self.dynamic_export_threshold_minor
            .store(val.unwrap_or(-1), Ordering::Release);
    }

    pub fn dynamic_export_threshold_minor(&self) -> Option<i64> {
        let v = self.dynamic_export_threshold_minor.load(Ordering::Acquire);
        (v > 0).then_some(v)
    }

    pub fn external_pool_snapshot_handle(&self) -> Arc<RwLock<Option<PoolRunSnapshot>>> {
        self.external_snapshot.clone()
    }

    pub fn set_external_pool_snapshot(&self, snap: PoolRunSnapshot) {
        let mut guard = self
            .external_snapshot
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(snap);
    }

    pub fn snapshot(&self) -> PoolRunSnapshot {
        let guard = self
            .external_snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(snap) = guard.as_ref() {
            return snap.clone();
        }
        PoolRunSnapshot {
            batch_id: self.active_batch_id.load(Ordering::Acquire),
            running: self.active_batch_id.load(Ordering::Acquire) != 0,
            mode: "external-workers".into(),
            ..PoolRunSnapshot::default()
        }
    }

    pub fn is_running(&self) -> bool {
        if self.active_batch_id.load(Ordering::Acquire) != 0 {
            return true;
        }
        self.external_snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|s| s.running)
    }

    pub fn active_batch_id(&self) -> Option<u64> {
        let id = self.active_batch_id.load(Ordering::Acquire);
        (id != 0).then_some(id)
    }

    pub fn close_admission(&self) {
        self.admission_closed.store(true, Ordering::Release);
        self.request_stop();
    }

    pub fn request_stop(&self) {
        if let Some(tx) = self.stop_tx.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
            let _ = tx.send_replace(true);
        }
    }

    pub fn is_running_loopback(&self) -> bool {
        self.is_running()
            && self
                .external_snapshot
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|s| s.mode.contains("loopback"))
    }

    pub async fn stop(&self) -> PoolRunSnapshot {
        if self.external_worker_managed.load(Ordering::Acquire) {
            if self.active_batch_id.load(Ordering::Acquire) != 0 {
                self.request_stop();
                self.active_batch_id.store(0, Ordering::Release);
            }
            return self.snapshot();
        }
        self.request_stop();
        self.active_batch_id.store(0, Ordering::Release);
        self.snapshot()
    }

    pub async fn stop_batch(&self, batch_id: u64) {
        if self.active_batch_id.load(Ordering::Acquire) == batch_id {
            let _ = self.stop().await;
        }
    }

    pub async fn stop_if_batch(&self, batch_id: u64) {
        self.stop_batch(batch_id).await;
    }

    pub async fn start_background(&self, args: PoolRunArgs) -> std::result::Result<PoolRunSnapshot, String> {
        if self.external_worker_managed.load(Ordering::Acquire) {
            return Err("pool gameplay is managed by SteamHub hot-plug workers".into());
        }
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("pool orchestrator admission is closed".into());
        }
        validate_pool_run_args(&args)?;
        let batch_id = self.next_batch_id.fetch_add(1, Ordering::AcqRel);
        self.active_batch_id.store(batch_id, Ordering::Release);
        Ok(self.snapshot())
    }

    /// Resolves `(ProxySpec, proxy_label, exit_ip, clash_fingerprint, network_revision)` for
    /// `steam_id` from the resident Mihomo proxy router + cached `account-network.dpapi.json`
    /// binding for `steam-core` so CM sessions and ticket releases track real persisted revisions.
    pub fn resolve_account_proxy_spec_with_fp_and_revision(
        &self,
        steam_id: &str,
    ) -> Option<(ProxySpec, String, String, Option<String>, i64)> {
        let (_, canonical_sid) = canonicalize_account_identity(steam_id, Some(steam_id)).ok()?;
        let net = self.load_cached_network_data()?;
        let persisted_rev = net
            .bindings
            .get(&canonical_sid)
            .map(|b| b.revision)
            .unwrap_or(1)
            .max(1);
        let binding = resolve_account_proxy_binding_from_net(&net, &canonical_sid);
        match binding {
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let handles = current_resident_shared_handles(&self.data_dir)?;
                let router = handles.router?;
                let (spec, _lease, resolved_fp) =
                    router.resolve_active_proxy_with_fp_for_selector(&sel)?;
                let label = match sel.split_once('\n') {
                    Some((_, l)) if !l.trim().is_empty() => l.trim().to_string(),
                    _ => resolved_fp.clone(),
                };
                let fp = (!resolved_fp.is_empty()).then_some(resolved_fp);
                let exit_ip = lookup_account_exit_ip_from_net(&net, &canonical_sid)
                    .unwrap_or_else(|| "resident".into());
                Some((spec, label, exit_ip, fp, persisted_rev))
            }
            AccountProxyBindingResolution::ManualProxy(spec) => {
                let exit_ip = lookup_account_exit_ip_from_net(&net, &canonical_sid)
                    .unwrap_or_else(|| spec.redacted_label());
                let label = spec.redacted_label();
                Some((spec, label, exit_ip, None, persisted_rev))
            }
            _ => None,
        }
    }

    /// Resolves `(ProxySpec, proxy_label, exit_ip, clash_fingerprint)` for `steam_id` from the
    /// resident Mihomo proxy router + cached `account-network.dpapi.json` binding for `steam-core`.
    pub fn resolve_account_proxy_spec_with_fp(
        &self,
        steam_id: &str,
    ) -> Option<(ProxySpec, String, String, Option<String>)> {
        let (spec, label, exit_ip, fp, _) =
            self.resolve_account_proxy_spec_with_fp_and_revision(steam_id)?;
        Some((spec, label, exit_ip, fp))
    }

    /// Resolves the full upstream `(ProxySpec, proxy_label, exit_ip)` for `steam_id` from the
    /// resident Mihomo proxy router + cached `account-network.dpapi.json` binding for `steam-core`
    /// (preserving Mihomo's `http://wog:<pass>@127.0.0.1:<port>/` auth for host-side bridges).
    pub fn resolve_account_proxy_spec(&self, steam_id: &str) -> Option<(ProxySpec, String, String)> {
        let (spec, label, exit_ip, _) = self.resolve_account_proxy_spec_with_fp(steam_id)?;
        Some((spec, label, exit_ip))
    }

    /// Records a successful CM/backend transport connection on the exact `(steam_id, attempted_fp)`.
    pub fn record_account_transport_success(&self, steam_id: &str, attempted_fp: &str) {
        let fp = attempted_fp.trim();
        if fp.is_empty() {
            return;
        }
        if let Ok((_, canonical_sid)) = canonicalize_account_identity(steam_id, Some(steam_id)) {
            let mut streaks = self
                .cm_failure_streaks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            streaks.remove(&(canonical_sid, fp.to_string()));
        }
        if let Some(handles) = current_resident_shared_handles(&self.data_dir) {
            if let Some(router) = handles.router {
                router.record_node_success(fp, now_ms());
            }
        }
    }

    /// Returns the monotonic per-account connect success generation from the resident router.
    pub fn account_connect_success_gen(&self, steam_id: &str) -> u64 {
        let Ok((_, canonical_sid)) = canonicalize_account_identity(steam_id, Some(steam_id)) else {
            return 0;
        };
        current_resident_shared_handles(&self.data_dir)
            .and_then(|h| h.router)
            .map_or(0, |router| router.account_connect_success_gen(&canonical_sid))
    }

    /// Validates under `ResidentProxyRouter::commit_lock` that `steam_id`'s current binding still
    /// matches `attempted_fp` (and optional `expected_revision`) before bumping
    /// `connect_success_gen` and clearing failure streaks. Returns `Ok(false)` if the binding
    /// already migrated away.
    pub async fn record_account_connect_success(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        expected_revision: Option<i64>,
    ) -> std::result::Result<bool, String> {
        let fp = attempted_fp.trim();
        let Ok((_, canonical_sid)) = canonicalize_account_identity(steam_id, Some(steam_id)) else {
            return Ok(false);
        };
        let accepted = if let Some(router) =
            current_resident_shared_handles(&self.data_dir).and_then(|h| h.router)
        {
            router
                .record_account_connect_success(&canonical_sid, fp, expected_revision, now_ms())
                .await?
        } else {
            true
        };
        if accepted && !fp.is_empty() {
            let mut streaks = self
                .cm_failure_streaks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            streaks.remove(&(canonical_sid, fp.to_string()));
        }
        Ok(accepted)
    }

    /// Reports a live CM/proxy transport failure against the exact `attempted_fp` that failed
    /// (never re-reading a potentially newer binding on the async thread).
    ///
    /// Guards (A-P0-2):
    /// 1. Opaque `stage=connect result=0` (e.g. `InvalidOperationException`) and `stage=logon result=0`
    ///    NEVER migrate bindings; explicit `stage=connect result=0 (disconnected:remote_or_transport)`
    ///    requires repeated multi-CM failure (`streak >= 2`) before migrating.
    /// 2. Multi-Exit Local Outage Guard pauses pool-wide migrations for a fixed 3m window when
    ///    `>= (distinct_exits / 4).clamp(2, 6)` distinct exits fail within 60s.
    /// 3. `account-network.dpapi.json` `failover.enabled == false` strictly blocks any binding mutation.
    /// 4. Candidate target must pass a fresh CM WebSocket 101 + backend probe before committing.
    /// 5. Store commit re-verifies `failover.enabled`, source revision/binding, target health, exit capacity,
    ///    and monotonic per-account `connect_success_gen` under `commit_lock`.
    pub async fn report_account_transport_failure(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
    ) -> bool {
        self.report_account_transport_failure_with_expected_gen(steam_id, attempted_fp, err, None)
            .await
    }

    pub async fn report_account_transport_failure_with_expected_gen(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        expected_success_gen: Option<u64>,
    ) -> bool {
        let endpoints = a3_proxy::probe::ProbeEndpoints {
            verify_community: false,
            verify_steam_cm_ws: true,
            ..a3_proxy::probe::ProbeEndpoints::default()
        };
        self.report_account_transport_failure_with_endpoints_and_gen(
            steam_id,
            attempted_fp,
            err,
            &endpoints,
            expected_success_gen,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn report_account_transport_failure_with_endpoints(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
    ) -> bool {
        self.report_account_transport_failure_with_endpoints_and_gen(
            steam_id,
            attempted_fp,
            err,
            probe_endpoints,
            None,
        )
        .await
    }

    pub async fn report_account_backend_transport_failure(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
    ) -> bool {
        let endpoints = a3_proxy::probe::ProbeEndpoints {
            verify_community: false,
            verify_steam_cm_ws: true,
            ..a3_proxy::probe::ProbeEndpoints::default()
        };
        self.report_account_backend_transport_failure_with_endpoints(
            steam_id,
            attempted_fp,
            err,
            &endpoints,
        )
        .await
    }

    pub async fn report_account_backend_transport_failure_with_endpoints(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
    ) -> bool {
        const STREAK_WINDOW_MS: i64 = 10 * 60 * 1000;
        let current_fp = attempted_fp.trim();
        if current_fp.is_empty()
            || !ResidentProxyRouter::is_transport_error(err)
            || ResidentProxyRouter::is_ambiguous_cm_zero_result(err)
        {
            return false;
        }
        let Ok((canonical_profile, canonical_sid)) =
            canonicalize_account_identity(steam_id, Some(steam_id))
        else {
            return false;
        };
        let ts = now_ms();
        let Some(router) =
            current_resident_shared_handles(&self.data_dir).and_then(|h| h.router)
        else {
            return false;
        };

        let streak = {
            let mut streaks = self
                .backend_failure_streaks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            streaks.retain(|_, (_, last_ts)| ts.saturating_sub(*last_ts) <= STREAK_WINDOW_MS);
            let entry = streaks
                .entry((canonical_sid.clone(), current_fp.to_string()))
                .or_insert((0, ts));
            entry.0 = entry.0.saturating_add(1);
            entry.1 = ts;
            entry.0
        };
        if streak < 2 {
            return false;
        }
        if router.record_exit_transport_failure(current_fp, ts).await {
            eprintln!(
                "[steam-hub-proxy] multi-exit local outage guard active; pausing backend migration for {canonical_profile}"
            );
            return false;
        }
        self.migrate_account_after_confirmed_transport_failure(
            router,
            &canonical_profile,
            &canonical_sid,
            current_fp,
            err,
            probe_endpoints,
            None,
        )
        .await
    }

    pub async fn report_account_transport_failure_with_endpoints_and_gen(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
        expected_success_gen: Option<u64>,
    ) -> bool {
        const STREAK_WINDOW_MS: i64 = 10 * 60 * 1000;
        let current_fp = attempted_fp.trim();
        if current_fp.is_empty() || !ResidentProxyRouter::is_transport_error(err) {
            return false;
        }
        let Ok((canonical_profile, canonical_sid)) =
            canonicalize_account_identity(steam_id, Some(steam_id))
        else {
            return false;
        };
        let ts = now_ms();
        let Some(router) =
            current_resident_shared_handles(&self.data_dir).and_then(|h| h.router)
        else {
            return false;
        };
        let effective_expected_gen = expected_success_gen
            .unwrap_or_else(|| router.account_connect_success_gen(&canonical_sid));
        if router.account_connect_success_gen(&canonical_sid) != effective_expected_gen {
            return false;
        }

        if ResidentProxyRouter::is_ambiguous_cm_zero_result(err) {
            return false;
        }

        let streak = {
            let mut streaks = self
                .cm_failure_streaks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            streaks.retain(|_, (_, last_ts)| ts.saturating_sub(*last_ts) <= STREAK_WINDOW_MS);
            let entry = streaks
                .entry((canonical_sid.clone(), current_fp.to_string()))
                .or_insert((0, ts));
            entry.0 = entry.0.saturating_add(1);
            entry.1 = ts;
            entry.0
        };
        let effective_backoff_secs = if streak >= 2 { 60 } else { 0 };
        if !ResidentProxyRouter::should_migrate_on_retry(err, effective_backoff_secs) {
            return false;
        }
        // Only feed the Multi-Exit Outage Guard on confirmed repeated failures (`streak >= 2`),
        // not single-shot transient CM drops across a 211-account pool.
        if streak >= 2 && router.record_exit_transport_failure(current_fp, ts).await {
            eprintln!(
                "[steam-hub-proxy] multi-exit local outage guard active; pausing migration for {canonical_profile}"
            );
            return false;
        }
        self.migrate_account_after_confirmed_transport_failure(
            router,
            &canonical_profile,
            &canonical_sid,
            current_fp,
            err,
            probe_endpoints,
            Some(effective_expected_gen),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn migrate_account_after_confirmed_transport_failure(
        &self,
        router: Arc<ResidentProxyRouter>,
        canonical_profile: &str,
        canonical_sid: &str,
        current_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
        expected_connect_success_gen: Option<u64>,
    ) -> bool {
        const MAX_PROBE_CANDIDATES: usize = 2;

        // Fail-closed: inspect authoritative failover.enabled, source revision, allocation, and
        // per-exit occupancy off-Tokio before probing so occupied/exclusive exits are not re-picked.
        let data_dir = self.data_dir.clone();
        let sid_check = canonical_sid.to_string();
        let precheck = tokio::task::spawn_blocking(move || {
            let store = a3_proxy::network_store::AccountNetworkStore::new(&data_dir);
            let net = store.load().ok()?;
            if !net.failover.enabled || net.failover.interrupted {
                return None;
            }
            let binding = net.bindings.get(&sid_check)?;
            if !binding.enabled || binding.mode != "proxy" {
                return None;
            }
            let source_independent = binding.allocation == "independent";
            let mut exit_occupancy: HashMap<String, (usize, bool)> = HashMap::new();
            for (other_sid, other_b) in &net.bindings {
                if other_sid == &sid_check || !other_b.enabled || other_b.mode != "proxy" {
                    continue;
                }
                if let Some(exit) = other_b
                    .proxy_id
                    .as_deref()
                    .and_then(|id| net.find_proxy(id))
                    .and_then(|p| p.exit_ip())
                {
                    let entry = exit_occupancy.entry(exit.to_string()).or_insert((0, false));
                    entry.0 += 1;
                    entry.1 |= other_b.allocation == "independent";
                }
            }
            Some((binding.revision, source_independent, exit_occupancy))
        })
        .await
        .ok()
        .flatten();
        let Some((source_revision, source_independent, exit_occupancy)) = precheck else {
            return false;
        };

        // Select (via cancellation-safe RAII reservation), live-probe (CM WS 101 + backend), and
        // commit up to MAX_PROBE_CANDIDATES targets, excluding previously rejected fingerprints.
        // If this async future is cancelled/dropped mid-probe, `MigrationReservation::drop` releases
        // the capacity reservation while leaving `profile_to_fp`, occupancy, and cooldown untouched.
        let mut excluded_fps: HashSet<String> = HashSet::new();
        for attempt_idx in 0..MAX_PROBE_CANDIDATES {
            let attempt_ts = now_ms();
            let Some(mut reservation) = router
                .reserve_failure_migration_with_exclusions(
                    canonical_profile,
                    current_fp,
                    err,
                    attempt_ts,
                    false,
                    &excluded_fps,
                    Some(&exit_occupancy),
                    source_independent,
                )
                .await
            else {
                if attempt_idx == 0 {
                    eprintln!(
                        "[steam-hub-proxy] no eligible healthy failover target for {canonical_profile} (from_fp={current_fp}, source_independent={source_independent})"
                    );
                }
                return false;
            };
            reservation.route_mut().expected_source_revision = Some(source_revision);
            reservation.route_mut().expected_connect_success_gen = expected_connect_success_gen;
            let to_spec = reservation.route().to_spec.clone();
            let to_fp = reservation.route().to_fp.clone();
            let to_label = reservation.route().to_label.clone();

            let require_exit = !probe_endpoints.allow_loopback;
            let probe = a3_proxy::probe::probe_proxy_with_endpoints(
                &to_spec,
                Duration::from_secs(12),
                require_exit,
                probe_endpoints,
            )
            .await;
            if !probe.ok || !probe.steam_ok || !probe.backend_ok {
                excluded_fps.insert(to_fp.clone());
                drop(reservation);
                router.quarantine_node_in_memory(&to_fp, now_ms());
                eprintln!(
                    "[steam-hub-proxy] candidate {to_label} failed pre-migration live probe for {canonical_profile}: {}",
                    sanitize_public_error(probe.error.as_deref().unwrap_or("probe_failed"))
                );
                continue;
            }
            reservation.route_mut().verified_target_exit = probe.exit;

            match reservation.persist_and_commit(canonical_sid, now_ms()).await {
                Ok(route) => {
                    {
                        let mut streaks = self
                            .cm_failure_streaks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        streaks.remove(&(canonical_sid.to_string(), current_fp.to_string()));
                    }
                    {
                        let mut streaks = self
                            .backend_failure_streaks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        streaks.remove(&(canonical_sid.to_string(), current_fp.to_string()));
                    }
                    self.invalidate_network_cache();
                    eprintln!(
                        "[steam-hub-proxy] migrated {canonical_profile} off unhealthy node -> {} ({})",
                        route.to_label, route.reason
                    );
                    return true;
                }
                Err(persist_err) => {
                    excluded_fps.insert(to_fp);
                    eprintln!(
                        "[steam-hub-proxy] migration persist rejected for {canonical_profile}: {}",
                        sanitize_public_error(&persist_err)
                    );
                    if persist_err.contains("disabled")
                        || persist_err.contains("revision")
                        || persist_err.contains("binding changed")
                        || persist_err.contains("outage")
                        || persist_err.contains("paused")
                        || persist_err.contains("reconnected")
                    {
                        return false;
                    }
                }
            }
        }
        false
    }

    /// Resolves the active local proxy `(port, proxy_label, exit_ip)` for `steam_id` from
    /// the resident Mihomo proxy router + cached `account-network.dpapi.json` binding for
    /// `steam-core` IPC.
    ///
    /// ONLY returns `Some((port, ...))` when the proxy is strictly `http://127.0.0.1:<port>`
    /// (IPv4 loopback HTTP with NO username/password credentials).
    pub fn resolve_account_local_proxy(&self, steam_id: &str) -> Option<(u16, String, String)> {
        let (spec, label, exit_ip) = self.resolve_account_proxy_spec(steam_id)?;
        let port = extract_loopback_unauthenticated_proxy_port(&spec)?;
        Some((port, label, exit_ip))
    }

    /// Returns the latest valuation price snapshot from the hot `SharedPriceCache` (falling back
    /// to `<data_dir>/market-prices.sqlite` if the cache is empty).
    pub fn current_price_snapshot(&self, currency_id: i64) -> PriceSnapshotResponse {
        let ts = now_ms();
        let anti_dump = if currency_id == 1 {
            a3_market::DEFAULT_EXPORT_VALUATION_ANTI_DUMP_CAP_MINOR
        } else {
            0
        };
        let (mut prices, mut thin) = self.price_cache.snapshot_valuation_quotes_with_anti_dump(
            currency_id,
            ts,
            a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
            anti_dump,
        );
        if prices.is_empty() {
            if let Ok((loaded_prices, loaded_thin, _)) = load_local_market_valuation(
                &self.data_dir,
                currency_id,
                ts,
                a3_market::DEFAULT_BASELINE_MAX_AGE_MS,
                a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
                false,
                Some(&self.price_cache),
            ) {
                prices = loaded_prices;
                thin = loaded_thin;
            }
        }
        let updated_at_ms = if prices.is_empty() { 0 } else { ts };
        PriceSnapshotResponse {
            currency_id,
            updated_at_ms,
            baseline_count: prices.len(),
            prices,
            thin_market_keys: thin.into_iter().collect(),
        }
    }

    /// Per-AppID valuation snapshot: keeps `<data_dir>/market-prices.sqlite` & hot cache
    /// untouched for A3 (`5045040`) and isolates other supported apps into
    /// `<data_dir>/market-prices-<app_id>.sqlite`.
    pub fn current_price_snapshot_for_app(
        &self,
        app_id: u32,
        currency_id: i64,
    ) -> PriceSnapshotResponse {
        if app_id == a3_market::A3_STEAM_APP_ID {
            return self.current_price_snapshot(currency_id);
        }
        if !a3_market::is_supported_market_app_id(app_id) {
            return PriceSnapshotResponse {
                currency_id,
                updated_at_ms: 0,
                baseline_count: 0,
                prices: BTreeMap::new(),
                thin_market_keys: Vec::new(),
            };
        }
        let db_path = self
            .data_dir
            .join(a3_market::market_prices_db_filename_for_app(app_id));
        if !db_path.exists() {
            return PriceSnapshotResponse {
                currency_id,
                updated_at_ms: 0,
                baseline_count: 0,
                prices: BTreeMap::new(),
                thin_market_keys: Vec::new(),
            };
        }
        let ts = now_ms();
        let Ok(baselines) = a3_market::load_fresh_baselines(
            &db_path,
            currency_id,
            ts,
            NON_A3_EXPORT_BASELINE_MAX_AGE_MS,
        ) else {
            return PriceSnapshotResponse {
                currency_id,
                updated_at_ms: 0,
                baseline_count: 0,
                prices: BTreeMap::new(),
                thin_market_keys: Vec::new(),
            };
        };
        let mut prices = BTreeMap::new();
        let mut thin = Vec::new();
        let mut max_updated = 0i64;
        for b in baselines {
            max_updated = max_updated.max(b.updated_at_ms);
            if b.collided {
                thin.push(b.canonical_key.clone());
                continue;
            }
            // Non-A3 apps (e.g. BoS 5367810) only use this snapshot to rank/threshold Steam exports
            // (never to disassemble rare items); keep thin high-value items (1..9 listings) visible.
            if b.sell_listings < a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL {
                thin.push(b.canonical_key.clone());
            }
            if b.sell_listings >= 1 && b.latest_lowest_minor > 0 {
                prices.insert(b.canonical_key, b.latest_lowest_minor);
            }
        }
        PriceSnapshotResponse {
            currency_id,
            updated_at_ms: max_updated,
            baseline_count: prices.len(),
            prices,
            thin_market_keys: thin,
        }
    }

    /// Idempotently enqueues an exported Steam asset into the account's `ledger.sqlite`.
    pub fn enqueue_exported_asset(
        &self,
        req: &MarketEnqueueRequest,
    ) -> std::result::Result<MarketEnqueueResponse, String> {
        enqueue_asset_to_ledger(&self.data_dir, req)
    }

    /// Read-only lookup of the stored `market_hash_name` for `(steam_id, asset_id)` in the
    /// account's `ledger.sqlite` (returns `Ok(None)` if not present).
    pub fn lookup_exported_asset_hash(
        &self,
        steam_id: &str,
        asset_id: &str,
    ) -> std::result::Result<Option<String>, String> {
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id))?;
        let db_path = self.data_dir.join("accounts").join(&profile).join("ledger.sqlite");
        if !db_path.exists() {
            return Ok(None);
        }
        let rows = a3_ledger::list_market_listings_readonly(&db_path, Some(&profile))
            .map_err(|e| format!("read market listings: {e}"))?;
        Ok(rows
            .into_iter()
            .find(|r| r.steam_item_id.as_deref() == Some(asset_id))
            .and_then(|r| r.market_hash_name))
    }

    /// Read-only batch lookup of `(asset_id, listing_status, market_hash_name)` for a set of
    /// `asset_ids` belonging to `steam_id` in the account's `ledger.sqlite`.
    pub fn lookup_exported_asset_statuses_batch(
        &self,
        steam_id: &str,
        asset_ids: &[String],
    ) -> std::result::Result<Vec<(String, String, Option<String>)>, String> {
        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id))?;
        let db_path = self
            .data_dir
            .join("accounts")
            .join(&profile)
            .join("ledger.sqlite");
        if !db_path.exists() {
            return Ok(Vec::new());
        }
        let rows = a3_ledger::list_market_listings_readonly(&db_path, Some(&profile))
            .map_err(|e| format!("read market listings: {e}"))?;
        let wanted: std::collections::HashSet<&str> =
            asset_ids.iter().map(String::as_str).collect();
        let mut out = Vec::new();
        for r in rows {
            if let Some(item_id) = r.steam_item_id.as_deref().map(str::trim) {
                if wanted.contains(item_id) {
                    out.push((
                        item_id.to_string(),
                        r.listing_status,
                        r.market_hash_name,
                    ));
                }
            }
        }
        Ok(out)
    }

    /// Runs one decoupled resident daemon round: starts/maintains the resident Mihomo proxy router
    /// (exposing `ResidentSharedHandles` for market/reprice/sales/IPC) and waits until `stop_rx`
    /// triggers (or returns immediately for finite test rounds `max_cycles > 0`).
    pub async fn run_round_cancellable_with_batch(
        &self,
        args: PoolRunArgs,
        mut stop_rx: watch::Receiver<bool>,
        owned_batch_id: Option<&Arc<AtomicU64>>,
        _max_accounts_per_exit: Option<usize>,
    ) -> std::result::Result<PoolRunReport, String> {
        validate_pool_run_args(&args)?;
        let batch_id = self.next_batch_id.fetch_add(1, Ordering::AcqRel);
        self.active_batch_id.store(batch_id, Ordering::Release);
        if let Some(slot) = owned_batch_id {
            slot.store(batch_id, Ordering::Release);
        }

        let (local_stop_tx, mut local_stop_rx) = watch::channel(*stop_rx.borrow());
        {
            let mut slot = self.stop_tx.lock().unwrap_or_else(|e| e.into_inner());
            *slot = Some(local_stop_tx);
        }

        let mut _handles_guard: Option<ResidentSharedHandlesGuard> = None;
        let mut mihomo_groups = 0usize;
        let mut resident_mihomo_watchdog: Option<(
            Arc<a3_proxy::clash::ManagedMihomoPool>,
            Arc<ResidentProxyRouter>,
            Option<PathBuf>,
            Vec<a3_proxy::clash::ParsedClashNode>,
            Vec<(String, String)>,
            std::collections::HashMap<String, (String, Option<String>, Option<u64>)>,
        )> = None;
        if args.loopback_api_base.is_none() {
            let mihomo_pool =
                Arc::new(a3_proxy::clash::ManagedMihomoPool::new(args.data_dir.clone()));
            let bootstrap_res = bootstrap_resident_mihomo_router(&args, &mihomo_pool).await;
            let (
                router_nodes,
                initial_map,
                started_groups,
                exe_opt,
                retry_nodes,
                retry_profile_bindings,
                healthy_meta,
            ) = match bootstrap_res {
                Ok(v) => v,
                Err(e) => {
                    self.active_batch_id.store(0, Ordering::Release);
                    if let Some(slot) = owned_batch_id {
                        slot.store(0, Ordering::Release);
                    }
                    if let Ok(mut slot) = self.stop_tx.lock() {
                        *slot = None;
                    }
                    return Err(e);
                }
            };
            mihomo_groups = started_groups;
            let router = Arc::new(
                ResidentProxyRouter::new(args.data_dir.clone(), router_nodes, initial_map)
                    .with_clash_source(
                        mihomo_pool.clone(),
                        args.clash_config.clone(),
                        args.allow_insecure_tls,
                        _max_accounts_per_exit,
                    ),
            );
            _handles_guard = Some(ResidentSharedHandlesGuard::install(ResidentSharedHandles {
                data_dir: args.data_dir.clone(),
                router: Some(router.clone()),
                broker: None,
                broker_steam_ids: Arc::new(HashSet::new()),
            }));
            resident_mihomo_watchdog = Some((
                mihomo_pool,
                router,
                exe_opt,
                retry_nodes,
                retry_profile_bindings,
                healthy_meta,
            ));
        }

        // In continuous resident mode (`max_cycles == 0`), hold the resident proxy router open
        // and periodically recover any crashed Mihomo core (plus retry any partially failed
        // bootstrap chunks) until shutdown while external game workers report snapshots.
        if args.max_cycles == 0 && !*stop_rx.borrow() && !*local_stop_rx.borrow() {
            let mut mihomo_tick = tokio::time::interval(Duration::from_secs(30));
            mihomo_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            mihomo_tick.tick().await; // consume immediate tick
            loop {
                tokio::select! {
                    _ = async {
                        while !*stop_rx.borrow() {
                            if stop_rx.changed().await.is_err() {
                                break;
                            }
                        }
                    } => break,
                    _ = async {
                        while !*local_stop_rx.borrow() {
                            if local_stop_rx.changed().await.is_err() {
                                break;
                            }
                        }
                    } => break,
                    _ = mihomo_tick.tick() => {
                        if let Some((
                            ref pool,
                            ref router,
                            ref exe_opt,
                            ref mut pending_nodes,
                            ref mut pending_bindings,
                            ref healthy_meta,
                        )) = resident_mihomo_watchdog
                        {
                            let updated = pool.check_and_recover_dead_groups().await;
                            if !updated.is_empty() {
                                router.update_proxy_specs(&updated);
                            }
                            if !pending_nodes.is_empty() {
                                if let Some(exe) = exe_opt.as_deref() {
                                    let mut still_failed = Vec::new();
                                    let mut recovered = Vec::new();
                                    let mut recovered_fps: HashSet<String> = HashSet::new();
                                    for chunk in pending_nodes.chunks(
                                        a3_proxy::clash::ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES,
                                    ) {
                                        match pool.spawn_ephemeral_pool_group(exe, chunk).await {
                                            Ok(snap) => {
                                                for b in &snap.nodes {
                                                    let url = format!(
                                                        "http://{}:{}@127.0.0.1:{}/",
                                                        b.username, b.password, b.port
                                                    );
                                                    if let Ok(spec) = ProxySpec::parse(Some(&url)) {
                                                        recovered_fps.insert(b.fingerprint.clone());
                                                        let (proxy_id, exit_ip, latency_ms) = healthy_meta
                                                            .get(&b.fingerprint)
                                                            .map(|(id, exit, lat)| {
                                                                (Some(id.clone()), exit.clone(), *lat)
                                                            })
                                                            .unwrap_or((None, None, None));
                                                        recovered.push(ResidentProxyNode {
                                                            proxy_id,
                                                            clash_fingerprint: b.fingerprint.clone(),
                                                            label: b.label.clone(),
                                                            proxy_spec: spec,
                                                            exit_ip,
                                                            region: platform_pool::resident_proxy::extract_region_prefix(&b.label),
                                                            latency_ms,
                                                        });
                                                    }
                                                }
                                            }
                                            Err(_) => still_failed.extend(chunk.iter().cloned()),
                                        }
                                    }
                                    if !recovered.is_empty() {
                                        router.register_recovered_nodes(recovered, pending_bindings);
                                        pending_bindings
                                            .retain(|(_, fp)| !recovered_fps.contains(fp));
                                    }
                                    *pending_nodes = still_failed;
                                }
                            }
                        }
                    }
                }
            }
        }

        self.active_batch_id.store(0, Ordering::Release);
        if let Some(slot) = owned_batch_id {
            slot.store(0, Ordering::Release);
        }
        {
            let mut slot = self.stop_tx.lock().unwrap_or_else(|e| e.into_inner());
            *slot = None;
        }

        let snap = self.snapshot();
        let accounts: Vec<_> = snap.accounts.values().cloned().collect();
        Ok(PoolRunReport {
            ok: snap.failed_accounts == 0,
            mode: if args.loopback_api_base.is_some() {
                "loopback-external".into()
            } else {
                "resident-external".into()
            },
            backend_config: default_runtime_config_public_view(),
            automation_config: default_automation_config_public_view(),
            auth_concurrency: args.auth_concurrency,
            stagger_ms: args.stagger_ms,
            mihomo_groups,
            total_accounts: snap.total_accounts,
            completed_accounts: snap.completed_accounts,
            blocked_accounts: snap.blocked_accounts,
            failed_accounts: snap.failed_accounts,
            accounts,
            error: None,
        })
    }
}

/// Starts shared `ManagedMihomoPool` group(s) for all enabled Clash-bound accounts (plus extra
/// healthy failover nodes in continuous `max_cycles == 0` mode) so `ResidentProxyRouter` serves
/// live local Mihomo ports to both `steam-core` bridges and market/reprice sweeps.
///
/// Returns `Err` on fatal bootstrap failures (network-store/Clash load error, missing Mihomo
/// executable, or zero groups started when Clash bindings exist) so `DaemonSupervisor` retries
/// with exponential backoff rather than stalling with an empty router. Partial chunk failures are
/// returned in the retry list for the 30s resident watchdog.
async fn bootstrap_resident_mihomo_router(
    args: &PoolRunArgs,
    mihomo_pool: &a3_proxy::clash::ManagedMihomoPool,
) -> std::result::Result<
    (
        Vec<ResidentProxyNode>,
        std::collections::HashMap<String, String>,
        usize,
        Option<PathBuf>,
        Vec<a3_proxy::clash::ParsedClashNode>,
        Vec<(String, String)>,
        std::collections::HashMap<String, (String, Option<String>, Option<u64>)>,
    ),
    String,
> {
    let data_dir = args.data_dir.clone();
    let profiles_filter: HashSet<String> = args
        .profiles
        .iter()
        .filter_map(|p| canonicalize_account_identity(p, None).ok().map(|(_, s)| s))
        .collect();
    let include_extra_healthy = args.max_cycles == 0;
    let clash_cfg = args.clash_config.clone();
    let allow_insecure = args.allow_insecure_tls;

    let loaded = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
        let net_file = data_dir.join(a3_proxy::network_store::ACCOUNT_NETWORK_FILE);
        if !net_file
            .try_exists()
            .map_err(|e| format!("failed to inspect account-network store {}: {e}", net_file.display()))?
        {
            return Ok(None);
        }
        let net = a3_proxy::network_store::AccountNetworkStore::new(&data_dir)
            .load()
            .map_err(|e| format!("failed to load account-network store for resident Mihomo: {e}"))?;
        let mut clash_selectors: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let mut failed_fps: HashSet<String> = HashSet::new();
        let mut healthy_meta: std::collections::HashMap<
            String,
            (String, Option<String>, Option<u64>),
        > = std::collections::HashMap::new();
        let mut extra_selectors: Vec<String> = Vec::new();

        for p in &net.proxies {
            if !p.source.starts_with("clash") {
                continue;
            }
            let Some(fp) = p
                .clash_fingerprint
                .as_deref()
                .map(str::trim)
                .map(|s| s.strip_prefix("fp:").unwrap_or(s))
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let failed = p.quarantine.is_some()
                || p.check
                    .as_ref()
                    .is_some_and(|c| !c.steam_ok || !c.backend_ok);
            if failed {
                failed_fps.insert(fp.to_string());
                continue;
            }
            healthy_meta.insert(
                fp.to_string(),
                (
                    p.id.clone(),
                    p.exit_ip().map(String::from),
                    p.check.as_ref().map(|c| c.latency_ms).filter(|&ms| ms > 0),
                ),
            );
            if include_extra_healthy && p.is_healthy_for_failover() {
                let sel = if p.label.trim().is_empty() {
                    fp.to_string()
                } else {
                    format!("{fp}\n{}", p.label.trim())
                };
                extra_selectors.push(sel);
            }
        }

        for (sid, binding) in &net.bindings {
            if !binding.enabled {
                continue;
            }
            if !profiles_filter.is_empty() && !profiles_filter.contains(sid) {
                continue;
            }
            if let AccountProxyBindingResolution::ClashSelector(sel) =
                resolve_account_proxy_binding_from_net(&net, sid)
            {
                clash_selectors.insert(format!("m-{sid}"), sel);
            }
        }
        if clash_selectors.is_empty() && extra_selectors.is_empty() {
            return Ok(None);
        }
        let clash_doc = load_clash_nodes_from_source(clash_cfg.as_deref(), allow_insecure)
            .map_err(|e| format!("failed to load Clash nodes for resident Mihomo: {e}"))?;
        Ok(Some((
            clash_selectors,
            failed_fps,
            healthy_meta,
            extra_selectors,
            clash_doc,
        )))
    })
    .await
    .map_err(|e| format!("resident Mihomo bootstrap join error: {e}"))??;

    let Some((clash_selectors, failed_fps, healthy_meta, extra_selectors, (exe_opt, _, doc))) =
        loaded
    else {
        return Ok((
            Vec::new(),
            std::collections::HashMap::new(),
            0,
            None,
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
        ));
    };
    let Some(exe) = exe_opt else {
        return Err("cannot launch resident Mihomo pool: Mihomo executable not found".into());
    };

    let mut unique_nodes: Vec<a3_proxy::clash::ParsedClashNode> = Vec::new();
    let mut seen_fps: HashSet<String> = HashSet::new();
    let mut profile_to_fp: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();

    for (profile, selector) in &clash_selectors {
        if let Ok(chosen) = select_clash_node(&doc.nodes, selector) {
            if failed_fps.contains(&chosen.fingerprint) {
                continue;
            }
            profile_to_fp.insert(profile.clone(), chosen.fingerprint.clone());
            if seen_fps.insert(chosen.fingerprint.clone()) {
                unique_nodes.push(chosen.clone());
            }
        }
    }
    for extra_sel in &extra_selectors {
        if let Ok(chosen) = select_clash_node(&doc.nodes, extra_sel) {
            if !failed_fps.contains(&chosen.fingerprint)
                && seen_fps.insert(chosen.fingerprint.clone())
            {
                unique_nodes.push(chosen.clone());
            }
        }
    }

    if unique_nodes.is_empty() && !clash_selectors.is_empty() {
        return Err(
            "resident Mihomo bootstrap found 0 usable Clash nodes matching bound accounts".into(),
        );
    }

    let mut fp_to_proxy: std::collections::HashMap<String, (ProxySpec, String)> =
        std::collections::HashMap::new();
    let mut failed_nodes: Vec<a3_proxy::clash::ParsedClashNode> = Vec::new();
    let mut started_groups = 0usize;

    for chunk in unique_nodes.chunks(a3_proxy::clash::ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES)
    {
        let spawn_res = match mihomo_pool.spawn_ephemeral_pool_group(&exe, chunk).await {
            Ok(snap) => Ok(snap),
            Err(first_err) if chunk.len() > 1 => {
                let good = mihomo_pool.isolate_malformed_pool_nodes(&exe, chunk).await;
                if good.len() < chunk.len() && !good.is_empty() {
                    eprintln!(
                        "[steam-hub-mihomo] isolated {} malformed node(s); retrying {} healthy node(s)",
                        chunk.len() - good.len(),
                        good.len()
                    );
                    mihomo_pool.spawn_ephemeral_pool_group(&exe, &good).await
                } else {
                    Err(first_err)
                }
            }
            Err(e) => Err(e),
        };
        match spawn_res {
            Ok(snap) => {
                started_groups += 1;
                for b in &snap.nodes {
                    let proxy_url = format!(
                        "http://{}:{}@127.0.0.1:{}/",
                        b.username, b.password, b.port
                    );
                    if let Ok(spec) = ProxySpec::parse(Some(&proxy_url)) {
                        fp_to_proxy.insert(b.fingerprint.clone(), (spec, b.label.clone()));
                    }
                }
            }
            Err(e) => {
                eprintln!("[steam-hub-mihomo] failed to start Mihomo group: {e}");
                failed_nodes.extend(chunk.iter().cloned());
            }
        }
    }

    if started_groups == 0 && !unique_nodes.is_empty() {
        return Err("resident Mihomo bootstrap failed to start any Mihomo proxy group".into());
    }

    let mut router_nodes = Vec::with_capacity(fp_to_proxy.len());
    for (fp, (spec, label)) in &fp_to_proxy {
        if failed_fps.contains(fp) {
            continue;
        }
        let (proxy_id, exit_ip, latency_ms) = healthy_meta
            .get(fp)
            .map(|(id, exit, lat)| (Some(id.clone()), exit.clone(), *lat))
            .unwrap_or((None, None, None));
        router_nodes.push(ResidentProxyNode {
            proxy_id,
            clash_fingerprint: fp.clone(),
            label: label.clone(),
            proxy_spec: spec.clone(),
            exit_ip,
            region: None,
            latency_ms,
        });
    }
    let mut initial_map: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut pending_bindings: Vec<(String, String)> = Vec::new();
    for (profile, fp) in profile_to_fp {
        if fp_to_proxy.contains_key(&fp) {
            initial_map.insert(profile, fp);
        } else {
            pending_bindings.push((profile, fp));
        }
    }
    let eligible_failover = router_nodes.iter().filter(|n| n.proxy_id.is_some()).count();
    eprintln!(
        "[steam-hub-mihomo] started {} resident group(s) covering {} node(s) (eligible_failover={}) for {} bound account(s) (retry_pending={})",
        started_groups,
        router_nodes.len(),
        eligible_failover,
        initial_map.len(),
        failed_nodes.len()
    );
    Ok((
        router_nodes,
        initial_map,
        started_groups,
        Some(exe),
        failed_nodes,
        pending_bindings,
        healthy_meta,
    ))
}

/// Returns `Some(port)` ONLY if `spec` is strictly `http://127.0.0.1:<port>`
/// (IPv4 loopback HTTP with NO username/password credentials). Rejects `socks5://`,
/// `socks5h://`, `https://`, `[::1]`, `localhost`, remote hosts, and authenticated proxies.
fn extract_loopback_unauthenticated_proxy_port(spec: &ProxySpec) -> Option<u16> {
    match spec {
        ProxySpec::Direct => None,
        ProxySpec::ProxyUrl { url } => {
            let parsed = reqwest::Url::parse(url).ok()?;
            if !parsed.scheme().eq_ignore_ascii_case("http") {
                return None;
            }
            if !parsed.username().is_empty() || parsed.password().is_some() {
                return None;
            }
            if parsed.host_str()? != "127.0.0.1" {
                return None;
            }
            parsed.port_or_known_default()
        }
    }
}

fn lookup_account_exit_ip_from_net(
    net: &a3_proxy::network_store::AccountNetworkData,
    steam_id: &str,
) -> Option<String> {
    let binding = net.bindings.get(steam_id)?;
    let pid = binding.proxy_id.as_deref()?;
    net.proxies
        .iter()
        .find(|p| p.id == pid)
        .and_then(|p| p.exit_ip())
        .map(String::from)
}

pub const DAEMON_LOCK_FILENAME: &str = "daemon.lock";
pub const DEFAULT_PRICE_REFRESH_INTERVAL_SECS: u64 = 1_800;
pub const DEFAULT_PRICE_REFRESH_MAX_PAGES: u32 = 5;
pub const DEFAULT_PRICE_REFRESH_PAGE_GAP_MS: u64 = 1_500;
pub const DEFAULT_PRICE_REFRESH_CURRENCY: i64 = 1;
pub const DEFAULT_PRICE_REFRESH_RETENTION_HOURS: u64 = 72;

pub const DEFAULT_ROUND_INTERVAL_SECS: u64 = 300;
pub const DEFAULT_CONSECUTIVE_FAILURE_PAUSE_THRESHOLD: u32 = 5;
pub const DEFAULT_MAX_BACKOFF_SECS: u64 = 1_800;

pub const DEFAULT_DYNAMIC_THRESHOLD_MIN_FLOOR_MINOR: i64 = 6;
pub const DEFAULT_DYNAMIC_THRESHOLD_MAX_CEILING_MINOR: i64 = 12;
pub const DEFAULT_DYNAMIC_THRESHOLD_QUEUE_LOW: usize = 40;
pub const DEFAULT_DYNAMIC_THRESHOLD_QUEUE_HIGH: usize = 120;
pub const DEFAULT_DYNAMIC_THRESHOLD_ADJUST_INTERVAL_SECS: u64 = 1_800;
pub const DEFAULT_DYNAMIC_THRESHOLD_STEP_MINOR: i64 = 1;

/// Strictly greater than `PoolOrchestrator::STOP_AWAIT_TIMEOUT_SECS` (85s) so graceful stop
/// lets the orchestrator finish logout + broker shutdown + Mihomo teardown cleanly.
const DAEMON_STOP_TIMEOUT_SECS: u64 = 105;
const PRICE_TASK_JOIN_TIMEOUT_SECS: u64 = 5;

/// Sentinel for "no runtime override" of the buy-order immediate-fill spread threshold.
const BUY_MODE_THRESHOLD_NO_OVERRIDE: i64 = -1;

/// Returns the runtime buy-order spread threshold override (percent) when one is set within the
/// same `0..=99` bounds enforced at daemon start; otherwise keeps the start-time `configured` value.
fn effective_buy_mode_threshold_percent(slot: &AtomicI64, configured: i64) -> i64 {
    let v = slot.load(Ordering::Acquire);
    if (0..=99).contains(&v) {
        v
    } else {
        configured
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn redact_proxy_input(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("direct") {
        return "direct".to_string();
    }
    ProxySpec::parse(Some(trimmed))
        .map(|spec| spec.redacted_label())
        .unwrap_or_else(|_| "<redacted-proxy>".to_string())
}

fn is_literal_loopback_proxy(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("direct") {
        return true;
    }
    if trimmed.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
        return false;
    }
    let Some((_scheme, rest)) = trimmed.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, hp)| hp);
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        let Some((ip_literal, suffix)) = after_bracket.split_once(']') else {
            return false;
        };
        if ip_literal != "::1" {
            return false;
        }
        suffix
            .strip_prefix(':')
            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        let Some((host, port)) = host_port.split_once(':') else {
            return false;
        };
        host == "127.0.0.1" && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
    }
}

/// Strips Windows/UNC absolute paths (`\\?\...`, `\\server\...`, `C:\...`, `E:/...`),
/// embedded URL credentials (`scheme://user:pass@host`), Bearer tokens, JWTs (`eyJ...`),
/// and sensitive cookie/token key-value pairs before exposing strings over HTTP.

/// Exclusive single-instance lock file held for the full lifetime of a daemon run.
pub struct DaemonLock {
    _inner: ExclusiveLockFile,
}

/// Acquires `<data_dir>/daemon.lock` with exclusive sharing (`share_mode(0)` on Windows),
/// validating the opened handle against reparse points, directories, and hard links.
pub fn acquire_daemon_lock(data_dir: &Path) -> std::result::Result<DaemonLock, String> {
    let inner = acquire_exclusive_lock_file(data_dir, DAEMON_LOCK_FILENAME)?;
    Ok(DaemonLock { _inner: inner })
}

#[derive(Debug, Clone)]
pub struct PriceRefreshConfig {
    pub enabled: bool,
    pub primary_app_id: u32,
    pub secondary_app_ids: Vec<u32>,
    pub interval_secs: u64,
    pub clash_config: Option<PathBuf>,
    pub clash_node: Option<String>,
    pub raw_proxies: Vec<String>,
    pub max_pages: u32,
    pub page_gap_ms: u64,
    pub currency: i64,
    pub retention_hours: u64,
    pub loopback_market_origin: Option<String>,
    pub scan_before_first_round: bool,
}

impl Default for PriceRefreshConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            primary_app_id: a3_market::A3_STEAM_APP_ID,
            secondary_app_ids: Vec::new(),
            interval_secs: DEFAULT_PRICE_REFRESH_INTERVAL_SECS,
            clash_config: None,
            clash_node: None,
            raw_proxies: Vec::new(),
            max_pages: DEFAULT_PRICE_REFRESH_MAX_PAGES,
            page_gap_ms: DEFAULT_PRICE_REFRESH_PAGE_GAP_MS,
            currency: DEFAULT_PRICE_REFRESH_CURRENCY,
            retention_hours: DEFAULT_PRICE_REFRESH_RETENTION_HOURS,
            loopback_market_origin: None,
            scan_before_first_round: true,
        }
    }
}

impl PriceRefreshConfig {
    pub fn validate(&self, fast_sleep_for_test: bool) -> std::result::Result<(), String> {
        if !a3_market::is_supported_market_app_id(self.primary_app_id) {
            return Err(format!(
                "invalid price_refresh.primary_app_id {} (unsupported Steam AppID)",
                self.primary_app_id
            ));
        }
        for &sec_app in &self.secondary_app_ids {
            if !a3_market::is_supported_market_app_id(sec_app) {
                return Err(format!(
                    "invalid price_refresh.secondary_app_id {} (unsupported Steam AppID)",
                    sec_app
                ));
            }
        }
        let is_loopback = self.loopback_market_origin.is_some();
        let min_interval = if fast_sleep_for_test && is_loopback {
            1
        } else {
            60
        };
        if !(min_interval..=86_400).contains(&self.interval_secs) {
            return Err(format!(
                "invalid price_refresh.interval_secs {} (must be within {}..=86400)",
                self.interval_secs, min_interval
            ));
        }
        if !(1..=50).contains(&self.max_pages) {
            return Err(format!(
                "invalid price_refresh.max_pages {} (must be within 1..=50)",
                self.max_pages
            ));
        }
        if self.page_gap_ms > 60_000 {
            return Err(format!(
                "invalid price_refresh.page_gap_ms {} (must be within 0..=60000)",
                self.page_gap_ms
            ));
        }
        if a3_market::currency_id(self.currency).is_none() {
            return Err(format!(
                "invalid price_refresh.currency {} (must be Steam currency ID 1..=47)",
                self.currency
            ));
        }
        if !(1..=720).contains(&self.retention_hours) {
            return Err(format!(
                "invalid price_refresh.retention_hours {} (must be within 1..=720)",
                self.retention_hours
            ));
        }
        if let Some(raw_origin) = self.loopback_market_origin.as_deref() {
            let trimmed = raw_origin.trim().trim_end_matches('/');
            let parsed = a3_proxy::parse_loopback_http_url(trimmed).ok_or_else(|| {
                format!(
                    "invalid loopback_market_origin {raw_origin:?}: must be a literal loopback http://127.0.0.1[:port] or http://[::1][:port] origin"
                )
            })?;
            if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
                return Err(format!(
                    "invalid loopback_market_origin {raw_origin:?}: must not include path, query, or fragment"
                ));
            }
            if self.clash_config.is_some() || self.clash_node.is_some() {
                return Err(
                    "clash_config and clash_node are forbidden when loopback_market_origin is set"
                        .to_string(),
                );
            }
        }
        for raw in &self.raw_proxies {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if is_loopback && !is_literal_loopback_proxy(trimmed) {
                return Err(format!(
                    "invalid price_refresh proxy {} for loopback_market_origin: host must be literal 127.0.0.1 / [::1] or \"direct\"",
                    redact_proxy_input(trimmed)
                ));
            }
            ProxySpec::parse(Some(trimmed)).map_err(|e| {
                format!(
                    "invalid price_refresh proxy {}: {e}",
                    redact_proxy_input(trimmed)
                )
            })?;
        }
        Ok(())
    }

    pub fn public_view(&self) -> Value {
        let redacted_proxies: Vec<String> = self
            .raw_proxies
            .iter()
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(redact_proxy_input)
            .collect();
        json!({
            "enabled": self.enabled,
            "primaryAppId": self.primary_app_id,
            "secondaryAppIds": self.secondary_app_ids,
            "intervalSecs": self.interval_secs,
            "clashConfigConfigured": self.clash_config.is_some(),
            "clashNode": self.clash_node,
            "proxyCount": redacted_proxies.len(),
            "proxies": redacted_proxies,
            "maxPages": self.max_pages,
            "pageGapMs": self.page_gap_ms,
            "currency": self.currency,
            "retentionHours": self.retention_hours,
            "loopbackMarketOrigin": self.loopback_market_origin,
            "scanBeforeFirstRound": self.scan_before_first_round,
        })
    }
}

/// Bounded queue-depth adaptive export threshold controller (opt-in, default disabled).
/// Dynamically steps the pool-wide export threshold between `[min_floor_minor, max_ceiling_minor]`
/// by `±step_minor` every `adjust_interval_secs` based on total export-to-listing pipeline depth
/// (`skipped_in_hold + ready_candidates`), while per-wallet physical floors (e.g. UYU `>= $0.09`)
/// remain strictly enforced per account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicThresholdConfig {
    pub enabled: bool,
    pub min_floor_minor: i64,
    pub max_ceiling_minor: i64,
    pub target_queue_low: usize,
    pub target_queue_high: usize,
    pub adjust_interval_secs: u64,
    pub step_minor: i64,
}

impl Default for DynamicThresholdConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            min_floor_minor: DEFAULT_DYNAMIC_THRESHOLD_MIN_FLOOR_MINOR,
            max_ceiling_minor: DEFAULT_DYNAMIC_THRESHOLD_MAX_CEILING_MINOR,
            target_queue_low: DEFAULT_DYNAMIC_THRESHOLD_QUEUE_LOW,
            target_queue_high: DEFAULT_DYNAMIC_THRESHOLD_QUEUE_HIGH,
            adjust_interval_secs: DEFAULT_DYNAMIC_THRESHOLD_ADJUST_INTERVAL_SECS,
            step_minor: DEFAULT_DYNAMIC_THRESHOLD_STEP_MINOR,
        }
    }
}

impl DynamicThresholdConfig {
    pub fn validate(&self, fast_sleep_for_test: bool) -> std::result::Result<(), String> {
        if !(4..=100).contains(&self.min_floor_minor) {
            return Err(format!(
                "invalid dynamic_threshold.min_floor_minor {} (must be within 4..=100)",
                self.min_floor_minor
            ));
        }
        if !(self.min_floor_minor..=500).contains(&self.max_ceiling_minor) {
            return Err(format!(
                "invalid dynamic_threshold.max_ceiling_minor {} (must be within {}..=500)",
                self.max_ceiling_minor, self.min_floor_minor
            ));
        }
        if !(1..=5_000).contains(&self.target_queue_low) {
            return Err(format!(
                "invalid dynamic_threshold.target_queue_low {} (must be within 1..=5000)",
                self.target_queue_low
            ));
        }
        if !(self.target_queue_low..=10_000).contains(&self.target_queue_high) {
            return Err(format!(
                "invalid dynamic_threshold.target_queue_high {} (must be within {}..=10000)",
                self.target_queue_high, self.target_queue_low
            ));
        }
        let min_interval = if fast_sleep_for_test { 0 } else { 300 };
        if !(min_interval..=7_200).contains(&self.adjust_interval_secs) {
            return Err(format!(
                "invalid dynamic_threshold.adjust_interval_secs {} (must be within {}..=7200)",
                self.adjust_interval_secs, min_interval
            ));
        }
        if !(1..=10).contains(&self.step_minor) {
            return Err(format!(
                "invalid dynamic_threshold.step_minor {} (must be within 1..=10)",
                self.step_minor
            ));
        }
        Ok(())
    }

    pub fn initial_effective_minor(&self, configured_base_minor: i64) -> i64 {
        configured_base_minor.clamp(self.min_floor_minor, self.max_ceiling_minor)
    }

    pub fn public_view(&self) -> Value {
        json!({
            "enabled": self.enabled,
            "minFloorMinor": self.min_floor_minor,
            "maxCeilingMinor": self.max_ceiling_minor,
            "targetQueueLow": self.target_queue_low,
            "targetQueueHigh": self.target_queue_high,
            "adjustIntervalSecs": self.adjust_interval_secs,
            "stepMinor": self.step_minor,
        })
    }
}

/// Evaluates one hysteresis step for the queue-depth adaptive export threshold.
/// Returns `(next_effective_minor, changed, reason)`.
pub fn evaluate_dynamic_threshold_step(
    cfg: &DynamicThresholdConfig,
    current_minor: i64,
    queue_depth: usize,
    halted_by_throttle: bool,
    last_adjusted_at_ms: i64,
    now_ms: i64,
) -> (i64, bool, &'static str) {
    let clamped = current_minor.clamp(cfg.min_floor_minor, cfg.max_ceiling_minor);
    let cooldown_ms = (cfg.adjust_interval_secs as i64).saturating_mul(1_000);
    if cooldown_ms > 0 && now_ms.saturating_sub(last_adjusted_at_ms) < cooldown_ms {
        return (clamped, false, "cooldown_active");
    }
    if queue_depth > cfg.target_queue_high {
        let next = clamped
            .saturating_add(cfg.step_minor)
            .min(cfg.max_ceiling_minor);
        if next > clamped {
            (next, true, "queue_above_high_step_up")
        } else {
            (clamped, false, "at_max_ceiling")
        }
    } else if halted_by_throttle {
        (clamped, false, "throttled_hold")
    } else if queue_depth < cfg.target_queue_low {
        let next = clamped
            .saturating_sub(cfg.step_minor)
            .max(cfg.min_floor_minor);
        if next < clamped {
            (next, true, "queue_below_low_step_down")
        } else {
            (clamped, false, "at_min_floor")
        }
    } else {
        (clamped, false, "within_target_band")
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicThresholdSnapshot {
    pub enabled: bool,
    pub current_effective_minor: i64,
    pub min_floor_minor: i64,
    pub max_ceiling_minor: i64,
    pub target_queue_low: usize,
    pub target_queue_high: usize,
    pub adjust_interval_secs: u64,
    pub step_minor: i64,
    pub last_queue_depth: usize,
    pub last_in_hold: usize,
    pub last_ready_candidates: usize,
    pub last_adjusted_at_ms: Option<i64>,
    pub last_evaluated_at_ms: Option<i64>,
    pub last_reason: Option<String>,
    pub adjustments_count: u64,
}

#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub pool_args: PoolRunArgs,
    pub price_refresh: PriceRefreshConfig,
    pub proxy_heal: ProxyHealConfig,
    pub market_batch: MarketBatchConfig,
    pub market_reprice: MarketRepriceConfig,
    pub dynamic_threshold: DynamicThresholdConfig,
    pub round_interval_secs: u64,
    pub max_rounds: Option<u32>,
    pub consecutive_failure_pause_threshold: u32,
    pub max_backoff_secs: u64,
}

impl DaemonConfig {
    pub fn mode(&self) -> String {
        if self.pool_args.loopback_api_base.is_some() {
            "loopback-daemon".to_string()
        } else if self.pool_args.dry_run {
            "live-daemon-dry-run".to_string()
        } else {
            "live-daemon-gameplay".to_string()
        }
    }

    pub fn validate(&self) -> std::result::Result<(), String> {
        // Validate permanent pool configuration before acquiring daemon.lock.
        validate_pool_run_args(&self.pool_args)?;

        let is_loopback_pool = self.pool_args.loopback_api_base.is_some();
        let fast_loopback_pool = self.pool_args.fast_sleep_for_test && is_loopback_pool;
        let min_round_interval = if fast_loopback_pool { 0 } else { 10 };
        if !(min_round_interval..=86_400).contains(&self.round_interval_secs) {
            return Err(format!(
                "invalid round_interval_secs {} (must be within {}..=86400)",
                self.round_interval_secs, min_round_interval
            ));
        }

        if let Some(max_rounds) = self.max_rounds {
            if !(1..=100_000).contains(&max_rounds) {
                return Err(format!(
                    "invalid max_rounds {max_rounds} (must be within 1..=100000)"
                ));
            }
        }
        if self.round_interval_secs == 0 && self.max_rounds.is_none() {
            return Err(
                "round_interval_secs=0 requires an explicit max_rounds bound".to_string(),
            );
        }

        if !(1..=100).contains(&self.consecutive_failure_pause_threshold) {
            return Err(format!(
                "invalid consecutive_failure_pause_threshold {} (must be within 1..=100)",
                self.consecutive_failure_pause_threshold
            ));
        }

        let min_backoff = if fast_loopback_pool { 0 } else { 10 };
        if !(min_backoff..=86_400).contains(&self.max_backoff_secs) {
            return Err(format!(
                "invalid max_backoff_secs {} (must be within {}..=86400)",
                self.max_backoff_secs, min_backoff
            ));
        }
        if self.max_backoff_secs < self.round_interval_secs {
            return Err(format!(
                "invalid max_backoff_secs {} (must be >= round_interval_secs {})",
                self.max_backoff_secs, self.round_interval_secs
            ));
        }

        // Bidirectional loopback vs live isolation.
        if is_loopback_pool {
            if self.price_refresh.clash_config.is_some() || self.price_refresh.clash_node.is_some()
            {
                return Err(
                    "price_refresh clash_config and clash_node are forbidden in loopback daemon mode"
                        .to_string(),
                );
            }
            for raw in &self.price_refresh.raw_proxies {
                let trimmed = raw.trim();
                if !trimmed.is_empty() && !is_literal_loopback_proxy(trimmed) {
                    return Err(format!(
                        "non-loopback price_refresh proxy {} is forbidden in loopback daemon mode",
                        redact_proxy_input(trimmed)
                    ));
                }
            }
            if self.price_refresh.enabled && self.price_refresh.loopback_market_origin.is_none() {
                return Err(
                    "loopback daemon with price_refresh.enabled=true requires price_refresh.loopback_market_origin"
                        .to_string(),
                );
            }
        } else if self.price_refresh.loopback_market_origin.is_some() {
            return Err(
                "price_refresh.loopback_market_origin is forbidden in live daemon mode".to_string(),
            );
        }

        if self.price_refresh.enabled
            && self.price_refresh.currency != self.pool_args.market_currency
        {
            return Err(format!(
                "price_refresh.currency ({}) must match pool_args.market_currency ({}) when price refresh is enabled",
                self.price_refresh.currency, self.pool_args.market_currency
            ));
        }

        self.price_refresh
            .validate(self.pool_args.fast_sleep_for_test)?;
        self.proxy_heal.validate(is_loopback_pool)?;
        self.market_batch.validate(is_loopback_pool)?;
        if self.market_batch.enabled {
            let pool_dir = guard_data_dir(&self.pool_args.data_dir)?;
            let batch_dir = guard_data_dir(&self.market_batch.data_dir)?;
            if pool_dir != batch_dir {
                return Err(
                    "market_batch.data_dir must match pool_args.data_dir when market_batch is enabled"
                        .to_string(),
                );
            }
        }
        self.market_reprice.validate(is_loopback_pool)?;
        if self.market_reprice.enabled {
            let pool_dir = guard_data_dir(&self.pool_args.data_dir)?;
            let reprice_dir = guard_data_dir(&self.market_reprice.data_dir)?;
            if pool_dir != reprice_dir {
                return Err(
                    "market_reprice.data_dir must match pool_args.data_dir when market_reprice is enabled"
                        .to_string(),
                );
            }
        }
        self.dynamic_threshold
            .validate(self.pool_args.fast_sleep_for_test && is_loopback_pool)?;
        Ok(())
    }

    pub fn public_view(&self) -> Value {
        let proxy_redacted = self
            .pool_args
            .proxy
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(redact_proxy_input);
        json!({
            "mode": self.mode(),
            "roundIntervalSecs": self.round_interval_secs,
            "maxRounds": self.max_rounds,
            "consecutiveFailurePauseThreshold": self.consecutive_failure_pause_threshold,
            "maxBackoffSecs": self.max_backoff_secs,
            "priceRefresh": self.price_refresh.public_view(),
            "proxyHeal": self.proxy_heal.public_view(),
            "marketBatch": self.market_batch.public_view(),
            "marketReprice": self.market_reprice.public_view(),
            "dynamicThreshold": self.dynamic_threshold.public_view(),
            "pool": {
                "all": self.pool_args.all,
                "profiles": self.pool_args.profiles,
                "profileCount": self.pool_args.profiles.len(),
                "limit": self.pool_args.limit,
                "dryRun": self.pool_args.dry_run,
                "enableLiveSession": self.pool_args.enable_live_session,
                "enableLiveGameplay": self.pool_args.enable_live_gameplay,
                "loopbackMode": self.pool_args.loopback_api_base.is_some(),
                "clashConfigConfigured": self.pool_args.clash_config.is_some(),
                "clashNode": self.pool_args.clash_node,
                "proxy": proxy_redacted,
                "authConcurrency": self.pool_args.auth_concurrency,
                "staggerMs": self.pool_args.stagger_ms,
                "stage": self.pool_args.stage,
                "difficulty": self.pool_args.difficulty,
                "maxCycles": self.pool_args.max_cycles,
                "reconcileIntervalSecs": self.pool_args.reconcile_interval_secs,
                "marketCurrency": self.pool_args.market_currency,
                "autoExportMarket": self.pool_args.strategy.auto_export_market,
                "minMarketPriceMinor": self.pool_args.strategy.min_market_price_minor,
                "marketPriceAnchorKey": self.pool_args.strategy.market_price_anchor_key,
                "strategy": self.pool_args.strategy.public_view(),
            }
        })
    }
}

/// Computes bounded exponential backoff in seconds when consecutive failures reach the threshold.
/// Returns `round_interval_secs` while below `threshold`, and
/// `min(round_interval_secs * 2^(consecutive_failures - threshold + 1), max_backoff_secs.max(round_interval_secs))`
/// at or above `threshold`.
pub fn compute_circuit_breaker_backoff_secs(
    round_interval_secs: u64,
    consecutive_failures: u32,
    threshold: u32,
    max_backoff_secs: u64,
) -> u64 {
    if consecutive_failures < threshold {
        return round_interval_secs;
    }
    let excess = consecutive_failures
        .saturating_sub(threshold)
        .saturating_add(1)
        .min(30);
    let factor = 1u64 << excess;
    let cap = max_backoff_secs.max(round_interval_secs);
    round_interval_secs
        .saturating_mul(factor)
        .min(cap)
        .max(round_interval_secs)
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceRefreshSnapshot {
    pub enabled: bool,
    pub primary_app_id: u32,
    pub scanning: bool,
    pub interval_secs: u64,
    pub currency_id: i64,
    pub scans_succeeded: u64,
    pub scans_failed: u64,
    pub last_scan_at_ms: Option<i64>,
    pub next_scan_at_ms: Option<i64>,
    pub last_items_parsed: usize,
    pub last_baselines_updated: usize,
    pub last_throttled: bool,
    pub last_error: Option<String>,
    pub config_source_configured: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonRoundSummary {
    pub round: u64,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub ok: bool,
    pub total_accounts: usize,
    pub completed_accounts: usize,
    pub blocked_accounts: usize,
    pub failed_accounts: usize,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonSnapshot {
    pub running: bool,
    pub mode: String,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub rounds_completed: u64,
    pub rounds_failed: u64,
    pub consecutive_failures: u32,
    pub circuit_breaker_active: bool,
    pub current_backoff_secs: u64,
    pub last_round_at_ms: Option<i64>,
    pub next_round_at_ms: Option<i64>,
    pub last_round: Option<DaemonRoundSummary>,
    pub price_refresh: PriceRefreshSnapshot,
    pub proxy_heal: ProxyHealSnapshot,
    pub market_batch: MarketBatchSnapshot,
    pub market_reprice: MarketRepriceSnapshot,
    pub dynamic_threshold: DynamicThresholdSnapshot,
    pub pool_runtime: PoolRunSnapshot,
    pub config: Value,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonRunReport {
    pub ok: bool,
    pub stopped_early: bool,
    pub mode: String,
    pub rounds_completed: u64,
    pub rounds_failed: u64,
    pub consecutive_failures: u32,
    pub circuit_breaker_active: bool,
    pub price_refresh: PriceRefreshSnapshot,
    pub proxy_heal: ProxyHealSnapshot,
    pub market_batch: MarketBatchSnapshot,
    pub market_reprice: MarketRepriceSnapshot,
    pub dynamic_threshold: DynamicThresholdSnapshot,
    pub last_round: Option<DaemonRoundSummary>,
    pub error: Option<String>,
}

struct ActiveDaemonRun {
    stop_tx: watch::Sender<bool>,
    task: Option<JoinHandle<DaemonRunReport>>,
    owned_batch_id: Arc<AtomicU64>,
    lock_slot: Arc<Mutex<Option<DaemonLock>>>,
    loopback_mode: bool,
}

impl Drop for ActiveDaemonRun {
    fn drop(&mut self) {
        let _ = self.stop_tx.send_replace(true);
    }
}

/// Supervises a single 7x24 daemon loop and on-demand/periodic Steam Market price refreshes
/// against one `data_dir`, enforcing mutual exclusion via `<data_dir>/daemon.lock`.
pub struct DaemonSupervisor {
    data_dir: PathBuf,
    orchestrator: Arc<PoolOrchestrator>,
    admission_closed: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    snapshot: Arc<RwLock<DaemonSnapshot>>,
    price_scan_lock: Arc<tokio::sync::Mutex<()>>,
    active: tokio::sync::Mutex<Option<ActiveDaemonRun>>,
    default_price_cfg: RwLock<Option<PriceRefreshConfig>>,
    buy_mode_threshold_override: Arc<AtomicI64>,
}

impl DaemonSupervisor {
    pub fn new(data_dir: PathBuf, orchestrator: Arc<PoolOrchestrator>) -> Self {
        let initial = DaemonSnapshot {
            pool_runtime: orchestrator.snapshot(),
            config: Value::Null,
            ..DaemonSnapshot::default()
        };
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            data_dir,
            orchestrator,
            admission_closed: AtomicBool::new(false),
            shutdown_tx,
            snapshot: Arc::new(RwLock::new(initial)),
            price_scan_lock: Arc::new(tokio::sync::Mutex::new(())),
            active: tokio::sync::Mutex::new(None),
            default_price_cfg: RwLock::new(None),
            buy_mode_threshold_override: Arc::new(AtomicI64::new(BUY_MODE_THRESHOLD_NO_OVERRIDE)),
        }
    }

    /// Returns the shared external worker snapshot handle so `steam-core` can push real-time
    /// worker heartbeat snapshots into `daemon` and `web_projection`.
    pub fn external_pool_snapshot_handle(&self) -> Arc<RwLock<Option<PoolRunSnapshot>>> {
        self.orchestrator.external_pool_snapshot_handle()
    }

    /// Updates the external worker pool snapshot projected into `daemon` and `web_projection`.
    pub fn set_external_pool_snapshot(&self, snap: PoolRunSnapshot) {
        self.orchestrator.set_external_pool_snapshot(snap);
    }

    /// Resolves `(ProxySpec, proxy_label, proxy_exit_ip, clash_fingerprint, network_revision)`
    /// for `steam-core` host CM bridges so transport outcomes and ticket releases track real revisions.
    pub fn resolve_account_proxy_spec_with_fp_and_revision(
        &self,
        steam_id: &str,
    ) -> Option<(ProxySpec, String, String, Option<String>, i64)> {
        self.orchestrator
            .resolve_account_proxy_spec_with_fp_and_revision(steam_id)
    }

    /// Resolves `(ProxySpec, proxy_label, proxy_exit_ip, clash_fingerprint)` for `steam-core`
    /// host CM bridges so transport outcomes are attributed strictly to the attempted node.
    pub fn resolve_account_proxy_spec_with_fp(
        &self,
        steam_id: &str,
    ) -> Option<(ProxySpec, String, String, Option<String>)> {
        self.orchestrator.resolve_account_proxy_spec_with_fp(steam_id)
    }

    /// Resolves the full upstream `(ProxySpec, proxy_label, proxy_exit_ip)` for a Steam account
    /// from the resident Mihomo proxy pool for `steam-core` host bridges.
    pub fn resolve_account_proxy_spec(
        &self,
        steam_id: &str,
    ) -> Option<(ProxySpec, String, String)> {
        self.orchestrator.resolve_account_proxy_spec(steam_id)
    }

    /// Returns the monotonic per-account connect success generation from the resident router.
    pub fn account_connect_success_gen(&self, steam_id: &str) -> u64 {
        self.orchestrator.account_connect_success_gen(steam_id)
    }

    /// Records a successful CM/backend transport connection on the exact attempted Clash node.
    pub fn record_account_transport_success(&self, steam_id: &str, attempted_fp: &str) {
        self.orchestrator
            .record_account_transport_success(steam_id, attempted_fp);
    }

    /// Invalidates the short-TTL cached `account-network.dpapi.json` snapshot so the next
    /// route resolution reads the latest persisted bindings immediately.
    pub fn invalidate_network_cache(&self) {
        self.orchestrator.invalidate_network_cache();
    }

    /// Validates under `ResidentProxyRouter::commit_lock` that `steam_id`'s current binding still
    /// matches `attempted_fp` (and optional `expected_revision`) before bumping
    /// `connect_success_gen`. Returns `Ok(false)` if the binding already migrated away.
    pub async fn record_account_connect_success(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        expected_revision: Option<i64>,
    ) -> std::result::Result<bool, String> {
        self.orchestrator
            .record_account_connect_success(steam_id, attempted_fp, expected_revision)
            .await
    }

    /// Reports a live CM/proxy transport failure against `attempted_fp` so accounts on a dead
    /// Clash node auto-migrate without attributing stale timeouts to a newer binding.
    pub async fn report_account_transport_failure(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
    ) -> bool {
        self.orchestrator
            .report_account_transport_failure(steam_id, attempted_fp, err)
            .await
    }

    /// Reports a live CM/proxy transport failure bound to `expected_success_gen` captured before
    /// spawning background failover probes.
    pub async fn report_account_transport_failure_with_expected_gen(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        expected_success_gen: Option<u64>,
    ) -> bool {
        self.orchestrator
            .report_account_transport_failure_with_expected_gen(
                steam_id,
                attempted_fp,
                err,
                expected_success_gen,
            )
            .await
    }

    #[doc(hidden)]
    pub async fn report_account_transport_failure_with_endpoints_and_gen(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
        expected_success_gen: Option<u64>,
    ) -> bool {
        self.orchestrator
            .report_account_transport_failure_with_endpoints_and_gen(
                steam_id,
                attempted_fp,
                err,
                probe_endpoints,
                expected_success_gen,
            )
            .await
    }

    /// Reports a worker backend HTTP proxy transport failure (e.g. `api.dungekon.com`
    /// unreachable through a node whose Steam CM is still alive). Uses an independent streak
    /// tracker so reused Steam CM sessions never wipe out repeated backend transport failures.
    pub async fn report_account_backend_transport_failure(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
    ) -> bool {
        self.orchestrator
            .report_account_backend_transport_failure(steam_id, attempted_fp, err)
            .await
    }

    #[doc(hidden)]
    pub async fn report_account_backend_transport_failure_with_endpoints(
        &self,
        steam_id: &str,
        attempted_fp: &str,
        err: &str,
        probe_endpoints: &a3_proxy::probe::ProbeEndpoints,
    ) -> bool {
        self.orchestrator
            .report_account_backend_transport_failure_with_endpoints(
                steam_id,
                attempted_fp,
                err,
                probe_endpoints,
            )
            .await
    }

    /// Resolves `(local_proxy_port, proxy_label, proxy_exit_ip)` for a Steam account from the
    /// resident Mihomo proxy pool for `steam-core` IPC.
    pub fn resolve_account_local_proxy(&self, steam_id: &str) -> Option<(u16, String, String)> {
        self.orchestrator.resolve_account_local_proxy(steam_id)
    }

    /// Returns the current valuation price snapshot for `steam-core` IPC.
    pub fn current_price_snapshot(&self, currency_id: i64) -> PriceSnapshotResponse {
        self.orchestrator.current_price_snapshot(currency_id)
    }

    pub fn current_price_snapshot_for_app(
        &self,
        app_id: u32,
        currency_id: i64,
    ) -> PriceSnapshotResponse {
        self.orchestrator
            .current_price_snapshot_for_app(app_id, currency_id)
    }

    /// Idempotently enqueues an exported asset into the account's `ledger.sqlite` for `steam-core` IPC.
    pub fn enqueue_exported_asset(
        &self,
        req: &MarketEnqueueRequest,
    ) -> std::result::Result<MarketEnqueueResponse, String> {
        self.orchestrator.enqueue_exported_asset(req)
    }

    pub fn lookup_exported_asset_hash(
        &self,
        steam_id: &str,
        asset_id: &str,
    ) -> std::result::Result<Option<String>, String> {
        self.orchestrator
            .lookup_exported_asset_hash(steam_id, asset_id)
    }

    /// Rejects any new `start_background` or manual refresh calls during panel/process shutdown
    /// and signals any in-flight on-demand refresh to cancel promptly.
    pub fn close_admission(&self) {
        self.admission_closed.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send_replace(true);
    }

    /// Returns true if a daemon run is currently active (or draining).
    pub fn is_running(&self) -> bool {
        match self.active.try_lock() {
            Ok(guard) => guard.as_ref().is_some_and(|a| {
                a.task.as_ref().map_or(true, |t| !t.is_finished())
                    || a.owned_batch_id.load(Ordering::Acquire) != 0
            }),
            Err(_) => true,
        }
    }

    /// Returns true if an active daemon run is executing in loopback mode.
    pub fn is_running_loopback(&self) -> bool {
        match self.active.try_lock() {
            Ok(guard) => guard.as_ref().is_some_and(|a| {
                a.loopback_mode
                    && (a.task.as_ref().map_or(true, |t| !t.is_finished())
                        || a.owned_batch_id.load(Ordering::Acquire) != 0)
            }),
            Err(_) => {
                let snap = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
                snap.running && snap.mode == "loopback-daemon"
            }
        }
    }

    pub fn set_server_price_config(&self, cfg: PriceRefreshConfig) {
        {
            let mut guard = self
                .default_price_cfg
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = Some(cfg.clone());
        }
        let mut snap = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
        if !snap.running {
            snap.price_refresh.enabled = cfg.enabled;
            snap.price_refresh.primary_app_id = cfg.primary_app_id;
            snap.price_refresh.interval_secs = cfg.interval_secs;
            snap.price_refresh.currency_id = cfg.currency;
            snap.price_refresh.config_source_configured = cfg.clash_config.is_some();
        }
    }

    pub fn server_price_config(&self) -> Option<PriceRefreshConfig> {
        self.default_price_cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Hot-updates the buy-order immediate-fill spread threshold (percent, `0..=99`) used by the
    /// running daemon's Stage 2 listing and reprice sweeps. Takes effect from the next sweep, is
    /// mirrored into the snapshot's public config view, and is reset by the next daemon start.
    pub fn set_buy_mode_threshold_percent(
        &self,
        percent: i64,
    ) -> std::result::Result<DaemonSnapshot, String> {
        if !(0..=99).contains(&percent) {
            return Err(format!(
                "invalid buy_mode_threshold_percent {percent} (must be within 0..=99)"
            ));
        }
        {
            let mut snap = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
            if !snap.running {
                return Err("daemon is not running".to_string());
            }
            self.buy_mode_threshold_override
                .store(percent, Ordering::Release);
            for section in ["marketBatch", "marketReprice"] {
                if let Some(obj) = snap.config.get_mut(section).and_then(Value::as_object_mut) {
                    obj.insert("buyModeThresholdPercent".into(), json!(percent));
                }
            }
        }
        eprintln!(
            "[a3-market-pricing] buy-mode threshold hot-updated to {percent}% (listing + reprice sweeps)"
        );
        Ok(self.snapshot())
    }

    pub fn snapshot(&self) -> DaemonSnapshot {
        let mut snap = self
            .snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut pool_rt = self.orchestrator.snapshot();
        sanitize_pool_run_snapshot(&mut pool_rt);
        snap.pool_runtime = pool_rt;
        snap
    }

    /// Triggers an immediate serialized Steam Market price scan and refreshes the orchestrator's
    /// local baseline cache (non-loopback mode). Fails closed if admission is closed, if price
    /// refresh is unconfigured or disabled when `cfg_override` is `None`, if a loopback daemon is
    /// active while a live refresh is requested, or if another scan is already in progress.
    pub async fn trigger_price_refresh_now(
        &self,
        cfg_override: Option<PriceRefreshConfig>,
    ) -> std::result::Result<ScanMarketPricesReport, String> {
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("daemon supervisor is shutting down".to_string());
        }
        let cfg = match cfg_override {
            Some(c) => c,
            None => match self.server_price_config() {
                Some(c) if c.enabled => c,
                _ => return Err("price refresh is disabled or not configured".to_string()),
            },
        };
        if self.is_running_loopback() && cfg.loopback_market_origin.is_none() {
            return Err("cannot run live price refresh while loopback daemon is active".to_string());
        }
        cfg.validate(cfg.loopback_market_origin.is_some())?;

        let _scan_guard = self
            .price_scan_lock
            .try_lock()
            .map_err(|_| "price refresh already in progress".to_string())?;
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("daemon supervisor is shutting down".to_string());
        }
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        tokio::select! {
            res = run_single_price_refresh(&self.data_dir, &self.orchestrator, &self.snapshot, &cfg) => res,
            _ = wait_for_stop(&mut shutdown_rx) => {
                Err("daemon supervisor is shutting down".to_string())
            }
        }
    }

    /// Starts the daemon loop in the background after validating config, verifying canonical
    /// `data_dir` ownership and orchestrator idleness, and acquiring `<data_dir>/daemon.lock`
    /// synchronously.
    pub async fn start_background(
        &self,
        cfg: DaemonConfig,
    ) -> std::result::Result<DaemonSnapshot, String> {
        let mut active_guard = self.active.lock().await;
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("daemon supervisor is shutting down".to_string());
        }
        if let Some(existing) = active_guard.as_ref() {
            let still_active = existing.task.as_ref().map_or(true, |t| !t.is_finished())
                || existing.owned_batch_id.load(Ordering::Acquire) != 0;
            if still_active {
                return Err("daemon is already running".to_string());
            }
            *active_guard = None;
        }

        let cfg_dir = guard_data_dir(&cfg.pool_args.data_dir)?;
        let sup_dir = guard_data_dir(&self.data_dir)?;
        if !a3_win::layout::same_location(&cfg_dir, &sup_dir) {
            return Err("daemon data_dir does not match supervisor data_dir".to_string());
        }

        cfg.validate()?;
        let embedded_pool_running = self.orchestrator.active_batch_id().is_some()
            || (!self.orchestrator.is_external_worker_managed()
                && self.orchestrator.is_running());
        if embedded_pool_running {
            return Err(
                "cannot start daemon while pool orchestrator is already running".to_string(),
            );
        }
        let loopback_mode = cfg.pool_args.loopback_api_base.is_some();
        if loopback_mode && self.price_scan_lock.try_lock().is_err() {
            return Err(
                "cannot start loopback daemon while a price refresh scan is already in progress"
                    .to_string(),
            );
        }

        let lock = acquire_daemon_lock(&cfg.pool_args.data_dir)?;
        let lock_slot = Arc::new(Mutex::new(Some(lock)));
        let owned_batch_id = Arc::new(AtomicU64::new(0));

        let (stop_tx, stop_rx) = watch::channel(false);
        self.buy_mode_threshold_override
            .store(BUY_MODE_THRESHOLD_NO_OVERRIDE, Ordering::Release);
        let buy_mode_override_for_loop = self.buy_mode_threshold_override.clone();
        {
            let mut snap = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
            let currently_scanning = snap.price_refresh.scanning;
            *snap = initial_daemon_snapshot(&cfg, self.orchestrator.snapshot(), currently_scanning);
        }

        let orchestrator = self.orchestrator.clone();
        let snapshot = self.snapshot.clone();
        let price_scan_lock = self.price_scan_lock.clone();
        let batch_for_loop = owned_batch_id.clone();
        let lock_for_loop = lock_slot.clone();
        let task = tokio::spawn(async move {
            execute_daemon_loop(
                cfg,
                orchestrator,
                snapshot,
                price_scan_lock,
                stop_rx,
                batch_for_loop,
                lock_for_loop,
                buy_mode_override_for_loop,
            )
            .await
        });

        *active_guard = Some(ActiveDaemonRun {
            stop_tx,
            task: Some(task),
            owned_batch_id,
            lock_slot,
            loopback_mode,
        });
        Ok(self.snapshot())
    }

    /// Signals stop without blocking (safe for synchronous shutdown hooks).
    /// Signals only the daemon's own `stop_tx` so an unrelated manual pool run is never killed.
    pub fn request_stop(&self) {
        if let Ok(guard) = self.active.try_lock() {
            if let Some(active) = guard.as_ref() {
                let _ = active.stop_tx.send_replace(true);
            }
        }
    }

    /// Gracefully stops the active daemon run while holding `self.active` and `DaemonLock`
    /// in-place until BOTH `active.task` exits AND `orchestrator.stop_if_batch(owned_batch)`
    /// completes. Safe to retry if a previous `stop()` call was cancelled mid-await.
    pub async fn stop(&self) -> DaemonSnapshot {
        let mut active_guard = self.active.lock().await;
        if let Some(active) = active_guard.as_mut() {
            let _ = active.stop_tx.send_replace(true);
            if let Some(task) = active.task.as_mut() {
                if tokio::time::timeout(Duration::from_secs(DAEMON_STOP_TIMEOUT_SECS), task)
                    .await
                    .is_err()
                {
                    if let Some(mut timed_out) = active.task.take() {
                        timed_out.abort();
                        let _ = (&mut timed_out).await;
                    }
                    let ts = now_ms();
                    let mut snap = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
                    snap.running = false;
                    snap.finished_at_ms = Some(ts);
                    snap.next_round_at_ms = None;
                    snap.price_refresh.next_scan_at_ms = None;
                    snap.last_error
                        .get_or_insert_with(|| "daemon stopped after shutdown timeout".to_string());
                } else {
                    active.task = None;
                }
            }
            let owned_batch = active.owned_batch_id.load(Ordering::Acquire);
            if owned_batch != 0 {
                self.orchestrator.stop_if_batch(owned_batch).await;
                active.owned_batch_id.store(0, Ordering::Release);
            }
            // Drop DaemonLock ONLY AFTER both active.task and owned orchestrator batch have exited.
            {
                let mut lock_guard = active.lock_slot.lock().unwrap_or_else(|e| e.into_inner());
                *lock_guard = None;
            }
            *active_guard = None;
        }
        self.snapshot()
    }

    /// CLI entry point for `run-daemon`: acquires `<data_dir>/daemon.lock`, wires Ctrl-C to
    /// graceful stop, executes the daemon loop to completion, and guarantees lock/task cleanup.
    pub async fn run_to_completion(
        cfg: DaemonConfig,
    ) -> std::result::Result<DaemonRunReport, String> {
        cfg.validate()?;
        let lock = acquire_daemon_lock(&cfg.pool_args.data_dir)?;
        let lock_slot = Arc::new(Mutex::new(Some(lock)));
        let owned_batch_id = Arc::new(AtomicU64::new(0));
        let orchestrator = Arc::new(PoolOrchestrator::new(cfg.pool_args.data_dir.clone()));
        let snapshot = Arc::new(RwLock::new(initial_daemon_snapshot(
            &cfg,
            orchestrator.snapshot(),
            false,
        )));
        let price_scan_lock = Arc::new(tokio::sync::Mutex::new(()));
        let (stop_tx, stop_rx) = watch::channel(false);

        let stop_tx_for_ctrlc = stop_tx.clone();
        let orch_for_ctrlc = orchestrator.clone();
        let mut ctrlc_guard = AbortOnDrop(Some(tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                let _ = stop_tx_for_ctrlc.send_replace(true);
                orch_for_ctrlc.request_stop();
            }
        })));

        let report = execute_daemon_loop(
            cfg,
            orchestrator.clone(),
            snapshot,
            price_scan_lock,
            stop_rx,
            owned_batch_id.clone(),
            lock_slot.clone(),
            Arc::new(AtomicI64::new(BUY_MODE_THRESHOLD_NO_OVERRIDE)),
        )
        .await;
        ctrlc_guard.abort_and_clear().await;
        let batch = owned_batch_id.load(Ordering::Acquire);
        if batch != 0 {
            orchestrator.stop_if_batch(batch).await;
        }
        {
            let mut lock_guard = lock_slot.lock().unwrap_or_else(|e| e.into_inner());
            *lock_guard = None;
        }
        Ok(report)
    }
}

fn initial_daemon_snapshot(
    cfg: &DaemonConfig,
    pool_runtime: PoolRunSnapshot,
    currently_scanning: bool,
) -> DaemonSnapshot {
    DaemonSnapshot {
        running: true,
        mode: cfg.mode(),
        started_at_ms: Some(now_ms()),
        finished_at_ms: None,
        rounds_completed: 0,
        rounds_failed: 0,
        consecutive_failures: 0,
        circuit_breaker_active: false,
        current_backoff_secs: cfg.round_interval_secs,
        last_round_at_ms: None,
        next_round_at_ms: None,
        last_round: None,
        price_refresh: PriceRefreshSnapshot {
            enabled: cfg.price_refresh.enabled,
            primary_app_id: cfg.price_refresh.primary_app_id,
            scanning: currently_scanning,
            interval_secs: cfg.price_refresh.interval_secs,
            currency_id: cfg.price_refresh.currency,
            scans_succeeded: 0,
            scans_failed: 0,
            last_scan_at_ms: None,
            next_scan_at_ms: None,
            last_items_parsed: 0,
            last_baselines_updated: 0,
            last_throttled: false,
            last_error: None,
            config_source_configured: cfg.price_refresh.clash_config.is_some(),
        },
        proxy_heal: ProxyHealSnapshot {
            enabled: cfg.proxy_heal.enabled,
            ..ProxyHealSnapshot::default()
        },
        market_batch: MarketBatchSnapshot {
            enabled: cfg.market_batch.enabled,
            dry_run: cfg.market_batch.dry_run,
            ..MarketBatchSnapshot::default()
        },
        market_reprice: MarketRepriceSnapshot {
            enabled: cfg.market_reprice.enabled,
            dry_run: cfg.market_reprice.dry_run,
            ..MarketRepriceSnapshot::default()
        },
        dynamic_threshold: DynamicThresholdSnapshot {
            enabled: cfg.dynamic_threshold.enabled,
            current_effective_minor: if cfg.dynamic_threshold.enabled {
                cfg.dynamic_threshold
                    .initial_effective_minor(cfg.pool_args.strategy.min_market_price_minor)
            } else {
                cfg.pool_args.strategy.min_market_price_minor
            },
            min_floor_minor: cfg.dynamic_threshold.min_floor_minor,
            max_ceiling_minor: cfg.dynamic_threshold.max_ceiling_minor,
            target_queue_low: cfg.dynamic_threshold.target_queue_low,
            target_queue_high: cfg.dynamic_threshold.target_queue_high,
            adjust_interval_secs: cfg.dynamic_threshold.adjust_interval_secs,
            step_minor: cfg.dynamic_threshold.step_minor,
            last_reason: cfg
                .dynamic_threshold
                .enabled
                .then(|| "initialized".to_string()),
            ..DynamicThresholdSnapshot::default()
        },
        pool_runtime,
        config: cfg.public_view(),
        last_error: None,
    }
}

struct ScanningResetGuard {
    snapshot: Arc<RwLock<DaemonSnapshot>>,
}

impl Drop for ScanningResetGuard {
    fn drop(&mut self) {
        let mut snap = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
        snap.price_refresh.scanning = false;
    }
}

struct AbortOnDrop(Option<JoinHandle<()>>);

impl AbortOnDrop {
    /// Awaits the inner handle in-place (without `.take()`ing before `.await`) so if this
    /// future itself is cancelled mid-await, `Drop` still aborts the worker instead of detaching.
    async fn join_with_timeout(&mut self, timeout: Duration) {
        if let Some(handle) = self.0.as_mut() {
            if tokio::time::timeout(timeout, handle).await.is_err() {
                if let Some(mut h) = self.0.take() {
                    h.abort();
                    let _ = (&mut h).await;
                }
            } else {
                self.0 = None;
            }
        }
    }

    async fn abort_and_clear(&mut self) {
        if let Some(mut handle) = self.0.take() {
            handle.abort();
            let _ = (&mut handle).await;
        }
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

fn is_stop_signaled(stop_rx: &watch::Receiver<bool>) -> bool {
    *stop_rx.borrow() || stop_rx.has_changed().is_err()
}

async fn wait_for_stop(stop_rx: &mut watch::Receiver<bool>) {
    loop {
        if is_stop_signaled(stop_rx) {
            return;
        }
        if stop_rx.changed().await.is_err() {
            return;
        }
    }
}

fn classify_scan_zero_page_failure(report: &ScanMarketPricesReport) -> Option<String> {
    if report.pages_scanned == 0 && (report.throttled || report.last_error.is_some()) {
        let reason = report
            .last_error
            .clone()
            .unwrap_or_else(|| "market scan throttled with 0 pages scanned".to_string());
        Some(reason)
    } else {
        None
    }
}

async fn run_single_price_refresh(
    data_dir: &Path,
    orchestrator: &PoolOrchestrator,
    snapshot: &Arc<RwLock<DaemonSnapshot>>,
    cfg: &PriceRefreshConfig,
) -> std::result::Result<ScanMarketPricesReport, String> {
    {
        let mut snap = snapshot.write().unwrap_or_else(|e| e.into_inner());
        snap.price_refresh.scanning = true;
        snap.price_refresh.primary_app_id = cfg.primary_app_id;
        snap.price_refresh.interval_secs = cfg.interval_secs;
        snap.price_refresh.currency_id = cfg.currency;
        snap.price_refresh.config_source_configured = cfg.clash_config.is_some();
    }
    let _reset_guard = ScanningResetGuard {
        snapshot: snapshot.clone(),
    };

    let scan_args = ScanMarketPricesArgs {
        data_dir: data_dir.to_path_buf(),
        raw_proxies: cfg.raw_proxies.clone(),
        clash_node: cfg.clash_node.clone(),
        clash_config: cfg.clash_config.clone(),
        max_pages: cfg.max_pages,
        page_gap_ms: cfg.page_gap_ms,
        currency: cfg.currency,
        retention_hours: cfg.retention_hours,
        loopback_market_origin: cfg.loopback_market_origin.clone(),
        cookie_profile: None,
        steamkit_exe: None,
    };

    let primary_app_id = if a3_market::is_supported_market_app_id(cfg.primary_app_id) {
        cfg.primary_app_id
    } else {
        a3_market::A3_STEAM_APP_ID
    };

    match scan_market_prices_for_app(scan_args, primary_app_id).await {
        Ok(report) => {
            if let Some(fail_reason) = classify_scan_zero_page_failure(&report) {
                let sanitized = log_and_sanitize_error("price-refresh", &fail_reason);
                let ts = now_ms();
                let mut snap = snapshot.write().unwrap_or_else(|e| e.into_inner());
                snap.price_refresh.scans_failed = snap.price_refresh.scans_failed.saturating_add(1);
                snap.price_refresh.last_scan_at_ms = Some(ts);
                snap.price_refresh.primary_app_id = primary_app_id;
                snap.price_refresh.currency_id = report.currency_id;
                snap.price_refresh.last_items_parsed = report.items_parsed;
                snap.price_refresh.last_baselines_updated = report.baselines_updated;
                snap.price_refresh.last_throttled = report.throttled;
                snap.price_refresh.last_error = Some(sanitized.clone());
                return Err(sanitized);
            }

            let mut cache_err: Option<String> = None;
            if cfg.loopback_market_origin.is_none() {
                if primary_app_id == a3_market::A3_STEAM_APP_ID {
                    let dd_bg = data_dir.to_path_buf();
                    let cur_id = report.currency_id;
                    let cache_bg = orchestrator.price_cache_arc();
                    let ts_bg = now_ms();
                    let reload_res = tokio::task::spawn_blocking(move || {
                        load_local_market_valuation(
                            &dd_bg,
                            cur_id,
                            ts_bg,
                            a3_market::DEFAULT_BASELINE_MAX_AGE_MS,
                            a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
                            false,
                            Some(&cache_bg),
                        )
                    })
                    .await
                    .map_err(|e| format!("price cache reload join error: {e}"))
                    .and_then(|r| r);
                    if let Err(err) = reload_res {
                        cache_err = Some(log_and_sanitize_error("price-cache-reload", &err));
                    }
                }
                for &sec_app_id in &cfg.secondary_app_ids {
                    if sec_app_id == primary_app_id
                        || !a3_market::is_supported_market_app_id(sec_app_id)
                    {
                        continue;
                    }
                    let sec_scan_args = ScanMarketPricesArgs {
                        data_dir: data_dir.to_path_buf(),
                        raw_proxies: cfg.raw_proxies.clone(),
                        clash_node: cfg.clash_node.clone(),
                        clash_config: cfg.clash_config.clone(),
                        max_pages: cfg.max_pages,
                        page_gap_ms: cfg.page_gap_ms,
                        currency: cfg.currency,
                        retention_hours: cfg.retention_hours,
                        loopback_market_origin: None,
                        cookie_profile: None,
                        steamkit_exe: None,
                    };
                    match scan_market_prices_for_app(sec_scan_args, sec_app_id).await {
                        Ok(sec_report) => {
                            if let Some(reason) = classify_scan_zero_page_failure(&sec_report) {
                                let _ = log_and_sanitize_error(
                                    &format!("price-refresh-app-{sec_app_id}"),
                                    &reason,
                                );
                            } else {
                                if let Some(ref warn_err) = sec_report.last_error {
                                    let _ = log_and_sanitize_error(
                                        &format!("price-refresh-app-{sec_app_id}-warning"),
                                        warn_err,
                                    );
                                }
                                if sec_app_id == a3_market::A3_STEAM_APP_ID {
                                    let dd_bg = data_dir.to_path_buf();
                                    let cur_id = sec_report.currency_id;
                                    let cache_bg = orchestrator.price_cache_arc();
                                    let ts_bg = now_ms();
                                    let reload_res = tokio::task::spawn_blocking(move || {
                                        load_local_market_valuation(
                                            &dd_bg,
                                            cur_id,
                                            ts_bg,
                                            a3_market::DEFAULT_BASELINE_MAX_AGE_MS,
                                            a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
                                            false,
                                            Some(&cache_bg),
                                        )
                                    })
                                    .await
                                    .map_err(|e| format!("price cache reload join error: {e}"))
                                    .and_then(|r| r);
                                    if let Err(err) = reload_res {
                                        let _ = log_and_sanitize_error(
                                            "price-cache-reload-secondary-a3",
                                            &err,
                                        );
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            let _ = log_and_sanitize_error(
                                &format!("price-refresh-app-{sec_app_id}"),
                                &err,
                            );
                        }
                    }
                }
            }
            let report_err = report
                .last_error
                .as_deref()
                .map(|e| log_and_sanitize_error("price-refresh-warning", e));
            let ts = now_ms();
            let mut snap = snapshot.write().unwrap_or_else(|e| e.into_inner());
            snap.price_refresh.scans_succeeded =
                snap.price_refresh.scans_succeeded.saturating_add(1);
            snap.price_refresh.last_scan_at_ms = Some(ts);
            snap.price_refresh.primary_app_id = primary_app_id;
            snap.price_refresh.currency_id = report.currency_id;
            snap.price_refresh.last_items_parsed = report.items_parsed;
            snap.price_refresh.last_baselines_updated = report.baselines_updated;
            snap.price_refresh.last_throttled = report.throttled;
            snap.price_refresh.last_error = report_err.or(cache_err);
            Ok(report)
        }
        Err(err) => {
            let sanitized = log_and_sanitize_error("price-refresh", &err);
            let ts = now_ms();
            let mut snap = snapshot.write().unwrap_or_else(|e| e.into_inner());
            snap.price_refresh.scans_failed = snap.price_refresh.scans_failed.saturating_add(1);
            snap.price_refresh.last_scan_at_ms = Some(ts);
            snap.price_refresh.last_error = Some(sanitized.clone());
            Err(sanitized)
        }
    }
}

async fn run_serialized_price_refresh(
    data_dir: &Path,
    orchestrator: &PoolOrchestrator,
    snapshot: &Arc<RwLock<DaemonSnapshot>>,
    price_scan_lock: &Arc<tokio::sync::Mutex<()>>,
    cfg: &PriceRefreshConfig,
) {
    let _scan_guard = price_scan_lock.lock().await;
    let _ = run_single_price_refresh(data_dir, orchestrator, snapshot, cfg).await;
}

struct DynamicThresholdResetGuard {
    orchestrator: Arc<PoolOrchestrator>,
}

impl Drop for DynamicThresholdResetGuard {
    fn drop(&mut self) {
        self.orchestrator.set_dynamic_export_threshold_minor(None);
        self.orchestrator.set_active_strategy(None);
    }
}

async fn execute_daemon_loop(
    cfg: DaemonConfig,
    orchestrator: Arc<PoolOrchestrator>,
    snapshot: Arc<RwLock<DaemonSnapshot>>,
    price_scan_lock: Arc<tokio::sync::Mutex<()>>,
    mut stop_rx: watch::Receiver<bool>,
    owned_batch_id: Arc<AtomicU64>,
    lock_slot: Arc<Mutex<Option<DaemonLock>>>,
    buy_mode_threshold_override: Arc<AtomicI64>,
) -> DaemonRunReport {
    let daemon_started_at_ms = now_ms();
    orchestrator.set_active_strategy(Some(cfg.pool_args.strategy.clone()));
    let initial_dyn_minor = cfg
        .dynamic_threshold
        .initial_effective_minor(cfg.pool_args.strategy.min_market_price_minor);
    if cfg.dynamic_threshold.enabled {
        orchestrator.set_dynamic_export_threshold_minor(Some(initial_dyn_minor));
        eprintln!(
            "[a3-dynamic-threshold] enabled initial={} floor={} ceiling={} band={}..={} interval={}s step={}",
            initial_dyn_minor,
            cfg.dynamic_threshold.min_floor_minor,
            cfg.dynamic_threshold.max_ceiling_minor,
            cfg.dynamic_threshold.target_queue_low,
            cfg.dynamic_threshold.target_queue_high,
            cfg.dynamic_threshold.adjust_interval_secs,
            cfg.dynamic_threshold.step_minor,
        );
    } else {
        orchestrator.set_dynamic_export_threshold_minor(None);
    }
    let _dyn_threshold_guard = DynamicThresholdResetGuard {
        orchestrator: orchestrator.clone(),
    };
    let (price_stop_tx, price_stop_rx) = watch::channel(false);

    if cfg.price_refresh.enabled
        && cfg.price_refresh.scan_before_first_round
        && !is_stop_signaled(&stop_rx)
    {
        let mut stop_for_init = stop_rx.clone();
        tokio::select! {
            biased;
            _ = wait_for_stop(&mut stop_for_init) => {}
            _ = run_serialized_price_refresh(
                &cfg.pool_args.data_dir,
                &orchestrator,
                &snapshot,
                &price_scan_lock,
                &cfg.price_refresh,
            ) => {}
        }
    }

    let mut price_task = AbortOnDrop(
        if cfg.price_refresh.enabled && !is_stop_signaled(&stop_rx) {
            let data_dir = cfg.pool_args.data_dir.clone();
            let orch = orchestrator.clone();
            let snap = snapshot.clone();
            let scan_lock = price_scan_lock.clone();
            let price_cfg = cfg.price_refresh.clone();
            let mut daemon_stop = stop_rx.clone();
            let mut local_stop = price_stop_rx;
            Some(tokio::spawn(async move {
                let interval = Duration::from_secs(price_cfg.interval_secs);
                loop {
                    if is_stop_signaled(&daemon_stop) || is_stop_signaled(&local_stop) {
                        break;
                    }
                    {
                        let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                        guard.price_refresh.next_scan_at_ms = Some(
                            now_ms().saturating_add(
                                (price_cfg.interval_secs as i64).saturating_mul(1_000),
                            ),
                        );
                    }
                    tokio::select! {
                        biased;
                        _ = wait_for_stop(&mut daemon_stop) => break,
                        _ = wait_for_stop(&mut local_stop) => break,
                        _ = tokio::time::sleep(interval) => {}
                    }
                    {
                        let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                        guard.price_refresh.next_scan_at_ms = None;
                    }
                    if is_stop_signaled(&daemon_stop) || is_stop_signaled(&local_stop) {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = wait_for_stop(&mut daemon_stop) => break,
                        _ = wait_for_stop(&mut local_stop) => break,
                        _ = run_serialized_price_refresh(&data_dir, &orch, &snap, &scan_lock, &price_cfg) => {}
                    }
                }
                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                guard.price_refresh.next_scan_at_ms = None;
            }))
        } else {
            None
        },
    );

    let mut round_num: u64 = 0;
    let mut rounds_completed: u64 = 0;
    let mut rounds_failed: u64 = 0;
    let mut consecutive_failures: u32 = 0;
    let mut circuit_breaker_active = false;
    let mut had_partial_account_failure = false;
    let mut had_subtask_failure = false;
    let mut last_round: Option<DaemonRoundSummary> = None;
    let mut last_error: Option<String> = None;

    let mut proxy_heal_tracker = ProxyHealTracker::default();
    if cfg.proxy_heal.enabled {
        proxy_heal_tracker.seed_config_hash(
            cfg.proxy_heal
                .clash_config
                .as_deref()
                .or(cfg.pool_args.clash_config.as_deref()),
        );
    }
    let shared_market_gate = if (cfg.market_batch.fast_poll_for_test
        && cfg.market_batch.loopback_api_base.is_some())
        || (cfg.market_reprice.fast_poll_for_test
            && cfg.market_reprice.loopback_community_origin.is_some())
    {
        SteamRequestGate::new(0, 0, 0, 10_000)
    } else {
        SteamRequestGate::default()
    };
    let market_heal_notify = Arc::new(tokio::sync::Notify::new());
    let market_heal_requested = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut resident_proxy_heal_task = AbortOnDrop(
        if cfg.pool_args.max_cycles == 0 && cfg.proxy_heal.enabled && !is_stop_signaled(&stop_rx) {
            let mut resident_proxy_heal_cfg = cfg.proxy_heal.clone();
            if resident_proxy_heal_cfg.clash_config.is_none() {
                resident_proxy_heal_cfg.clash_config = cfg.pool_args.clash_config.clone();
            }
            let resident_data_dir = cfg.pool_args.data_dir.clone();
            let orch_for_heal = orchestrator.clone();
            let snap = snapshot.clone();
            let mut heal_stop = stop_rx.clone();
            let wake_notify = market_heal_notify.clone();
            let wake_flag = market_heal_requested.clone();
            Some(tokio::spawn(async move {
                let mut resident_heal_tracker = {
                    let seed_cfg_path = resident_proxy_heal_cfg.clash_config.clone();
                    tokio::task::spawn_blocking(move || {
                        let mut tracker = ProxyHealTracker::default();
                        tracker.seed_config_hash(seed_cfg_path.as_deref());
                        tracker
                    })
                    .await
                    .unwrap_or_default()
                };
                let mut first_tick = true;
                let mut pending_mount_retry = false;
                loop {
                    let wait = if first_tick {
                        first_tick = false;
                        Duration::from_secs(15)
                    } else {
                        Duration::from_secs(60)
                    };
                    tokio::select! {
                        biased;
                        _ = wait_for_stop(&mut heal_stop) => break,
                        _ = wake_notify.notified() => {}
                        _ = tokio::time::sleep(wait) => {}
                    }
                    if is_stop_signaled(&heal_stop) {
                        break;
                    }
                    let heal_now = now_ms();
                    let market_triggered =
                        wake_flag.swap(false, std::sync::atomic::Ordering::AcqRel);
                    let router_opt = platform_pool::pool_types::current_resident_shared_handles(
                        &resident_data_dir,
                    )
                    .and_then(|h| h.router);
                    let (router_unhealthy, _router_unhealthy_count, router_stranded_accounts) =
                        router_opt
                            .as_ref()
                            .map(|r| r.unhealthy_health_summary(heal_now))
                            .unwrap_or_default();

                    let eval_dir = resident_data_dir.clone();
                    let eval_cfg = resident_proxy_heal_cfg.clone();
                    let tracker_in = std::mem::take(&mut resident_heal_tracker);
                    let (tracker_out, ready_err, mut trigger_reason, mut suspects) =
                        tokio::task::spawn_blocking(move || {
                            let mut tracker = tracker_in;
                            let watched_clash_path =
                                platform_pool::proxy_heal::resolve_watched_clash_path(
                                    eval_cfg.clash_config.as_deref(),
                                );
                            let (mut health, ready_err) = match query_proxy_heal_health_with_config(
                                &eval_dir,
                                watched_clash_path.as_deref(),
                                eval_cfg.allow_insecure_tls,
                            ) {
                                Ok(health) => (health, None),
                                Err(e) => (Default::default(), Some(e)),
                            };
                            // Deduct ONLY in-memory quarantined nodes that are still counted as healthy on disk
                            // (prevents double-counting nodes already marked failed on disk).
                            let newly_unhealthy_in_mem = router_unhealthy
                                .iter()
                                .filter(|fp| health.ready_fps.contains(*fp))
                                .count();
                            health.ready_count = health
                                .ready_count
                                .map(|n| n.saturating_sub(newly_unhealthy_in_mem));
                            let mut reason = tracker.evaluate_resident(
                                &eval_cfg,
                                watched_clash_path.as_deref(),
                                &health,
                                heal_now,
                            );
                            if reason.is_none()
                                && router_stranded_accounts > 0
                                && eval_cfg.enabled
                                && !tracker.cooldown_active(heal_now, eval_cfg.min_heal_interval_secs)
                            {
                                reason = Some(format!(
                                    "resident_stranded_accounts_on_unhealthy_nodes (count={router_stranded_accounts})"
                                ));
                            }
                            for fp in router_unhealthy {
                                if !health.reprobe.contains(&fp) {
                                    health.reprobe.push(fp);
                                }
                            }
                            (tracker, ready_err, reason, health.reprobe)
                        })
                        .await
                        .unwrap_or_else(|e| {
                            (
                                ProxyHealTracker::default(),
                                Some(format!("proxy-heal eval join error: {e}")),
                                None,
                                Vec::new(),
                            )
                        });
                    resident_heal_tracker = tracker_out;
                    if trigger_reason.is_none() && (market_triggered || pending_mount_retry) {
                        if !resident_heal_tracker.cooldown_active(
                            heal_now,
                            resident_proxy_heal_cfg.min_heal_interval_secs,
                        ) {
                            trigger_reason = Some(if pending_mount_retry {
                                "resident_supplemental_mount_retry".to_string()
                            } else {
                                "resident_market_clash_binding_error".to_string()
                            });
                        } else if market_triggered {
                            // Preserve pending market wake signal until cooldown expires.
                            wake_flag.store(true, std::sync::atomic::Ordering::Release);
                        }
                    }
                    if let Some(err) = ready_err {
                        let clean = log_and_sanitize_error("proxy-heal-ready-check", &err);
                        let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                        guard.proxy_heal.last_error = Some(clean);
                    }
                    if let Some(reason) = trigger_reason {
                        let heal_started_at_ms = now_ms();
                        {
                            let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                            guard.proxy_heal.heals_attempted =
                                guard.proxy_heal.heals_attempted.saturating_add(1);
                            guard.proxy_heal.last_trigger_reason = Some(reason);
                        }
                        suspects.sort();
                        suspects.dedup();
                        // Mark external binding mutation in flight BEFORE `run_proxy_self_heal`
                        // writes to disk and hold until `sync_bindings_from_store` completes so
                        // stale pre-heal ACKs cannot bypass authoritative revision validation.
                        let mut external_binding_sync_guard =
                            platform_pool::pool_types::current_resident_shared_handles(
                                &resident_data_dir,
                            )
                            .and_then(|h| h.router)
                            .map(|r| r.begin_external_binding_sync());
                        match run_proxy_self_heal(
                            &resident_data_dir,
                            &resident_proxy_heal_cfg,
                            suspects,
                            Some(heal_stop.clone()),
                        )
                        .await
                        {
                            Ok(rep) => {
                                let ts = now_ms();
                                let mut mount_err: Option<String> = None;
                                // Push fresh disk health back into live ResidentProxyRouter (bidirectional sync).
                                if let Some(router) =
                                    platform_pool::pool_types::current_resident_shared_handles(
                                        &resident_data_dir,
                                    )
                                    .and_then(|h| h.router)
                                {
                                    let sync_dir = resident_data_dir.clone();
                                    match tokio::task::spawn_blocking(move || {
                                            let store = a3_proxy::network_store::AccountNetworkStore::new(&sync_dir);
                                            let net = store.load().map_err(|e| e.to_string())?;
                                            let mut ready = std::collections::HashMap::new();
                                            let mut bad = std::collections::HashSet::new();
                                            let mut id_to_fp = std::collections::HashMap::new();
                                            for p in &net.proxies {
                                                if let Some(fp) = p.clash_fingerprint.clone() {
                                                    id_to_fp.insert(p.id.clone(), fp);
                                                }
                                                if !p.source.starts_with("clash") {
                                                    continue;
                                                }
                                                let Some(fp) = p.clash_fingerprint.clone() else {
                                                    continue;
                                                };
                                                if p.is_healthy_for_failover() && !net.is_public_proxy(p) {
                                                    let verified_at_ms = p
                                                        .last_verification
                                                        .as_ref()
                                                        .map(|v| v.at)
                                                        .or_else(|| p.check.as_ref().map(|c| c.at))
                                                        .unwrap_or(0);
                                                    ready.insert(
                                                        fp,
                                                        (
                                                            p.id.clone(),
                                                            p.exit_ip().map(str::to_string),
                                                            p.check.as_ref().map(|c| c.latency_ms),
                                                            verified_at_ms,
                                                        ),
                                                    );
                                                } else {
                                                    bad.insert(fp);
                                                }
                                            }
                                            let mut bindings = std::collections::HashMap::new();
                                            let mut enabled_bound_fps =
                                                std::collections::HashSet::new();
                                            for (sid, b) in &net.bindings {
                                                if let Some(pid) = b.proxy_id.as_deref() {
                                                    if let Some(fp) = id_to_fp.get(pid) {
                                                        bindings.insert(
                                                            sid.clone(),
                                                            (fp.clone(), b.revision.max(1)),
                                                        );
                                                        if b.enabled && b.mode == "proxy" {
                                                            enabled_bound_fps.insert(fp.clone());
                                                        }
                                                    }
                                                }
                                            }
                                            Ok::<_, String>((
                                                ready,
                                                bad,
                                                bindings,
                                                enabled_bound_fps,
                                            ))
                                        })
                                        .await
                                    {
                                        Ok(Ok((
                                            ready_meta,
                                            unhealthy_fps,
                                            synced_bindings,
                                            enabled_bound_fps,
                                        ))) => {
                                            match router
                                                .ensure_bound_clash_nodes_ready(
                                                    &ready_meta,
                                                    &enabled_bound_fps,
                                                )
                                                .await
                                            {
                                                Ok(mounted) if mounted > 0 => {
                                                    eprintln!(
                                                        "[steam-hub-proxy] proxy-heal mounted {mounted} supplemental Clash listener(s) into live resident router"
                                                    );
                                                }
                                                Ok(_) => {}
                                                Err(err) => {
                                                    let clean = log_and_sanitize_error(
                                                        "proxy-heal-mount",
                                                        &err,
                                                    );
                                                    mount_err = Some(clean);
                                                }
                                            }
                                            router.sync_health_from_store(
                                                &ready_meta,
                                                &unhealthy_fps,
                                                heal_started_at_ms,
                                                ts,
                                            );
                                            router.sync_bindings_from_store(&synced_bindings).await;
                                            if let Some(g) = external_binding_sync_guard.take() {
                                                g.mark_synced();
                                            }
                                        }
                                        Ok(Err(err)) => {
                                            mount_err = Some(log_and_sanitize_error(
                                                "proxy-heal-sync-load",
                                                &err,
                                            ));
                                        }
                                        Err(err) => {
                                            mount_err = Some(log_and_sanitize_error(
                                                "proxy-heal-sync-join",
                                                &err.to_string(),
                                            ));
                                        }
                                    }
                                }
                                orch_for_heal.invalidate_network_cache();
                                pending_mount_retry = mount_err.is_some();
                                resident_heal_tracker.record_heal_attempt(ts, mount_err.is_none());
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                if let Some(err) = mount_err {
                                    guard.proxy_heal.heals_failed =
                                        guard.proxy_heal.heals_failed.saturating_add(1);
                                    guard.proxy_heal.last_error = Some(err);
                                } else {
                                    guard.proxy_heal.heals_succeeded =
                                        guard.proxy_heal.heals_succeeded.saturating_add(1);
                                    guard.proxy_heal.last_error = None;
                                }
                                guard.proxy_heal.last_heal_at_ms = Some(ts);
                                guard.proxy_heal.last_ready_proxies = Some(rep.ready_count);
                                guard.proxy_heal.last_bound_accounts =
                                    Some(rep.bound_account_count);
                            }
                            Err(err) => {
                                let ts = now_ms();
                                let is_cancel = err.contains("CANCELLED_BY_SHUTDOWN");
                                if !is_cancel {
                                    resident_heal_tracker.record_heal_attempt(ts, false);
                                }
                                let clean = log_and_sanitize_error("proxy-heal", &err);
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                if !is_cancel {
                                    guard.proxy_heal.heals_failed =
                                        guard.proxy_heal.heals_failed.saturating_add(1);
                                    guard.proxy_heal.last_heal_at_ms = Some(ts);
                                }
                                guard.proxy_heal.last_error = Some(clean);
                            }
                        }
                    }
                }
            }))
        } else {
            None
        },
    );
    let mut resident_market_batch_task = AbortOnDrop(
        if cfg.pool_args.max_cycles == 0
            && (cfg.market_batch.enabled || cfg.market_reprice.enabled)
            && !is_stop_signaled(&stop_rx)
        {
            let batch_cfg = cfg.market_batch.clone();
            let buy_mode_override = buy_mode_threshold_override.clone();
            let reprice_cfg = cfg.market_reprice.clone();
            let dyn_threshold_cfg = cfg.dynamic_threshold.clone();
            let orch_for_dyn = orchestrator.clone();
            let proxy_heal_enabled = cfg.proxy_heal.enabled;
            let market_wake_notify = market_heal_notify.clone();
            let market_wake_flag = market_heal_requested.clone();
            let gate = shared_market_gate.clone();
            let snap = snapshot.clone();
            let mut batch_stop = stop_rx.clone();
            Some(tokio::spawn(async move {
                let mut current_dyn_minor = initial_dyn_minor;
                let mut last_dyn_adjusted_at_ms = daemon_started_at_ms;
                let tick_secs = match (batch_cfg.enabled, reprice_cfg.enabled) {
                    (true, true) => batch_cfg
                        .sweep_interval_secs
                        .min(reprice_cfg.sweep_interval_secs)
                        .max(30),
                    (true, false) => batch_cfg.sweep_interval_secs.max(30),
                    (false, true) => reprice_cfg.sweep_interval_secs.max(60),
                    (false, false) => 60,
                };
                let interval = Duration::from_secs(tick_secs);
                let mut first_sweep = true;
                let mut last_batch_sweep_at_ms: i64 = 0;
                let mut last_reprice_sweep_at_ms: i64 = 0;
                let mut last_sales_sync_at_ms: i64 = 0;
                const SALES_SYNC_INTERVAL_MS: i64 = 3 * 60 * 1_000;
                const SALES_SYNC_STALE_IDLE_MS: i64 = 60 * 60 * 1_000;
                const SALES_SYNC_MAX_ACCOUNTS_PER_TICK: usize = 12;
                let mut sales_sync_fail_until: std::collections::HashMap<String, i64> =
                    std::collections::HashMap::new();
                loop {
                    let wait = if first_sweep {
                        first_sweep = false;
                        Duration::from_secs(15)
                    } else {
                        interval
                    };
                    tokio::select! {
                        biased;
                        _ = wait_for_stop(&mut batch_stop) => break,
                        _ = tokio::time::sleep(wait) => {}
                    }
                    if is_stop_signaled(&batch_stop) {
                        break;
                    }

                    let mut sweep_throttled = false;
                    let mut market_clash_binding_err = false;
                    let batch_now = now_ms();
                    let batch_interval_ms =
                        (batch_cfg.sweep_interval_secs as i64).saturating_mul(1_000);
                    if batch_cfg.enabled
                        && (last_batch_sweep_at_ms == 0
                            || batch_now.saturating_sub(last_batch_sweep_at_ms)
                                >= batch_interval_ms)
                    {
                        last_batch_sweep_at_ms = batch_now;
                        let mut sweep_batch_cfg = batch_cfg.clone();
                        sweep_batch_cfg.buy_mode_threshold_percent =
                            effective_buy_mode_threshold_percent(
                                &buy_mode_override,
                                batch_cfg.buy_mode_threshold_percent,
                            );
                        match run_market_resume_batch(
                            &sweep_batch_cfg,
                            Some(gate.clone()),
                            Some(batch_stop.clone()),
                        )
                        .await
                        {
                            Ok(rep) => {
                                sweep_throttled |= rep.halted_by_throttle;
                                market_clash_binding_err |= rep.items.iter().any(|i| {
                                    i.error
                                        .as_deref()
                                        .is_some_and(is_missing_or_invalid_clash_binding_error)
                                });
                                let ts = now_ms();
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                guard.market_batch.sweeps_run =
                                    guard.market_batch.sweeps_run.saturating_add(1);
                                guard.market_batch.listings_succeeded = guard
                                    .market_batch
                                    .listings_succeeded
                                    .saturating_add(rep.succeeded as u64);
                                guard.market_batch.listings_failed = guard
                                    .market_batch
                                    .listings_failed
                                    .saturating_add(rep.failed as u64);
                                guard.market_batch.last_sweep_at_ms = Some(ts);
                                guard.market_batch.last_ready_candidates = rep.ready_candidates;
                                guard.market_batch.last_halted_by_throttle =
                                    rep.halted_by_throttle;
                                guard.market_batch.last_error = rep
                                    .items
                                    .iter()
                                    .filter(|i| i.status != "pending_hold")
                                    .find_map(|i| i.error.clone())
                                    .or_else(|| rep.ledger_errors.first().cloned());

                                if dyn_threshold_cfg.enabled {
                                    let queue_depth = rep
                                        .skipped_in_hold
                                        .saturating_add(rep.ready_candidates);
                                    let (next_minor, changed, reason) =
                                        evaluate_dynamic_threshold_step(
                                            &dyn_threshold_cfg,
                                            current_dyn_minor,
                                            queue_depth,
                                            rep.halted_by_throttle,
                                            last_dyn_adjusted_at_ms,
                                            ts,
                                        );
                                    if changed {
                                        eprintln!(
                                            "[a3-dynamic-threshold] adjusted {} -> {} (queue_depth={}, in_hold={}, ready={}, reason={})",
                                            current_dyn_minor,
                                            next_minor,
                                            queue_depth,
                                            rep.skipped_in_hold,
                                            rep.ready_candidates,
                                            reason,
                                        );
                                        current_dyn_minor = next_minor;
                                        last_dyn_adjusted_at_ms = ts;
                                        orch_for_dyn
                                            .set_dynamic_export_threshold_minor(Some(next_minor));
                                        guard.dynamic_threshold.last_adjusted_at_ms = Some(ts);
                                        guard.dynamic_threshold.adjustments_count = guard
                                            .dynamic_threshold
                                            .adjustments_count
                                            .saturating_add(1);
                                    }
                                    guard.dynamic_threshold.current_effective_minor =
                                        current_dyn_minor;
                                    guard.dynamic_threshold.last_queue_depth = queue_depth;
                                    guard.dynamic_threshold.last_in_hold = rep.skipped_in_hold;
                                    guard.dynamic_threshold.last_ready_candidates =
                                        rep.ready_candidates;
                                    guard.dynamic_threshold.last_evaluated_at_ms = Some(ts);
                                    guard.dynamic_threshold.last_reason = Some(reason.to_string());
                                }
                            }
                            Err(err) => {
                                market_clash_binding_err |=
                                    is_missing_or_invalid_clash_binding_error(&err);
                                let ts = now_ms();
                                let clean = log_and_sanitize_error("market-batch", &err);
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                guard.market_batch.sweeps_run =
                                    guard.market_batch.sweeps_run.saturating_add(1);
                                guard.market_batch.last_sweep_at_ms = Some(ts);
                                guard.market_batch.last_error = Some(clean);
                            }
                        }
                    }

                    // Conservative anti-stampede auto-reprice sweep (shares SteamRequestGate,
                    // yields immediately if batch sweep hit throttle or shutdown).
                    let reprice_now = now_ms();
                    let reprice_interval_ms =
                        (reprice_cfg.sweep_interval_secs as i64).saturating_mul(1_000);
                    if reprice_cfg.enabled
                        && !sweep_throttled
                        && !is_stop_signaled(&batch_stop)
                        && (last_reprice_sweep_at_ms == 0
                            || reprice_now.saturating_sub(last_reprice_sweep_at_ms)
                                >= reprice_interval_ms)
                    {
                        last_reprice_sweep_at_ms = reprice_now;
                        let mut sweep_reprice_cfg = reprice_cfg.clone();
                        sweep_reprice_cfg.buy_mode_threshold_percent =
                            effective_buy_mode_threshold_percent(
                                &buy_mode_override,
                                reprice_cfg.buy_mode_threshold_percent,
                            );
                        match run_market_reprice_sweep(
                            &sweep_reprice_cfg,
                            Some(gate.clone()),
                            Some(batch_stop.clone()),
                        )
                        .await
                        {
                            Ok(rep) => {
                                sweep_throttled |= rep.halted_by_throttle;
                                market_clash_binding_err |= rep.items.iter().any(|i| {
                                    i.error
                                        .as_deref()
                                        .is_some_and(is_missing_or_invalid_clash_binding_error)
                                });
                                let ts = now_ms();
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                guard.market_reprice.sweeps_run =
                                    guard.market_reprice.sweeps_run.saturating_add(1);
                                guard.market_reprice.reprices_succeeded = guard
                                    .market_reprice
                                    .reprices_succeeded
                                    .saturating_add(rep.succeeded as u64);
                                guard.market_reprice.reprices_reconciled_sold = guard
                                    .market_reprice
                                    .reprices_reconciled_sold
                                    .saturating_add(rep.reconciled_sold as u64);
                                guard.market_reprice.reprices_skipped = guard
                                    .market_reprice
                                    .reprices_skipped
                                    .saturating_add(rep.skipped as u64);
                                guard.market_reprice.reprices_failed = guard
                                    .market_reprice
                                    .reprices_failed
                                    .saturating_add(rep.failed as u64);
                                guard.market_reprice.last_sweep_at_ms = Some(ts);
                                guard.market_reprice.last_candidates = rep.candidates_found;
                                guard.market_reprice.last_halted_by_throttle =
                                    rep.halted_by_throttle;
                                guard.market_reprice.last_error = rep
                                    .items
                                    .iter()
                                    .find_map(|i| i.error.clone())
                                    .or_else(|| rep.ledger_errors.first().cloned());
                            }
                            Err(err) => {
                                market_clash_binding_err |=
                                    is_missing_or_invalid_clash_binding_error(&err);
                                let ts = now_ms();
                                let clean = log_and_sanitize_error("market-reprice", &err);
                                let mut guard = snap.write().unwrap_or_else(|e| e.into_inner());
                                guard.market_reprice.sweeps_run =
                                    guard.market_reprice.sweeps_run.saturating_add(1);
                                guard.market_reprice.last_sweep_at_ms = Some(ts);
                                guard.market_reprice.last_error = Some(clean);
                            }
                        }
                    }

                    // Signal independent `resident_proxy_heal_task` asynchronously without blocking market sweeps.
                    if market_clash_binding_err
                        && proxy_heal_enabled
                        && !is_stop_signaled(&batch_stop)
                    {
                        market_wake_flag.store(true, std::sync::atomic::Ordering::Release);
                        market_wake_notify.notify_one();
                    }

                    // Option A low-rate background `/market/myhistory/` sales sync:
                    // runs every 15 minutes through the shared SteamRequestGate (up to 3 accounts/tick),
                    // prioritizing accounts with active listings (`verified_active`) so natural sales
                    // populate `market_sales` and reconcile listings to `verified_sold`.
                    let sync_now = now_ms();
                    let live_sales_sync_allowed = (batch_cfg.enabled
                        && !batch_cfg.dry_run
                        && batch_cfg.loopback_api_base.is_none()
                        && batch_cfg.enable_live_session
                        && batch_cfg.enable_live_market)
                        || (reprice_cfg.enabled
                            && !reprice_cfg.dry_run
                            && reprice_cfg.loopback_community_origin.is_none()
                            && reprice_cfg.enable_live_session
                            && reprice_cfg.enable_live_market);
                    if !sweep_throttled
                        && live_sales_sync_allowed
                        && !is_stop_signaled(&batch_stop)
                        && sync_now.saturating_sub(last_sales_sync_at_ms) >= SALES_SYNC_INTERVAL_MS
                    {
                        last_sales_sync_at_ms = sync_now;
                        let sync_dir = if batch_cfg.enabled {
                            batch_cfg.data_dir.clone()
                        } else {
                            reprice_cfg.data_dir.clone()
                        };
                        let allowed_scope = if batch_cfg.enabled {
                            batch_cfg.allowed_profiles.clone()
                        } else {
                            reprice_cfg.allowed_profiles.clone()
                        };
                        let steamkit_exe = batch_cfg
                            .steamkit_exe
                            .as_deref()
                            .or(reprice_cfg.steamkit_exe.as_deref());
                        let clash_config = batch_cfg
                            .clash_config
                            .as_deref()
                            .or(reprice_cfg.clash_config.as_deref());
                        let allow_insecure_tls =
                            batch_cfg.allow_insecure_tls || reprice_cfg.allow_insecure_tls;
                        sales_sync_fail_until.retain(|_, until| *until > sync_now);
                        let skip_failed: std::collections::HashSet<String> =
                            sales_sync_fail_until.keys().cloned().collect();
                        let sync_dir_for_blocking = sync_dir.clone();
                        let due_profiles = tokio::task::spawn_blocking(move || {
                            select_due_sales_sync_profiles(
                                &sync_dir_for_blocking,
                                allowed_scope.as_ref(),
                                &skip_failed,
                                sync_now,
                                SALES_SYNC_INTERVAL_MS,
                                SALES_SYNC_STALE_IDLE_MS,
                                SALES_SYNC_MAX_ACCOUNTS_PER_TICK,
                            )
                        })
                        .await
                        .unwrap_or_default();

                        for prof in due_profiles {
                            if is_stop_signaled(&batch_stop) {
                                break;
                            }
                            match crate::price_refresh::sync_account_sales_history(
                                &sync_dir,
                                &prof,
                                steamkit_exe,
                                clash_config,
                                allow_insecure_tls,
                                gate.clone(),
                                Some(batch_stop.clone()),
                            )
                            .await
                            {
                                Ok((_, throttled)) if throttled => break,
                                Ok(_) => {
                                    sales_sync_fail_until.remove(&prof);
                                }
                                Err(err) => {
                                    let _ = log_and_sanitize_error("sales-sync", &err);
                                    match classify_sales_sync_error(&err) {
                                        SalesSyncErrorDisposition::BreakLoop => break,
                                        SalesSyncErrorDisposition::ShortDeferLockContention(
                                            defer_ms,
                                        ) => {
                                            sales_sync_fail_until
                                                .insert(prof, now_ms() + defer_ms);
                                        }
                                        SalesSyncErrorDisposition::LongBackoff(backoff_ms) => {
                                            sales_sync_fail_until
                                                .insert(prof, now_ms() + backoff_ms);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }))
        } else {
            None
        },
    );
    let mut last_market_sweep_at_ms: Option<i64> = None;
    let mut last_reprice_sweep_at_ms: Option<i64> = None;
    let mut proxy_pool_unhealthy = false;

    loop {
        if is_stop_signaled(&stop_rx) {
            break;
        }
        if let Some(max_r) = cfg.max_rounds {
            if round_num >= u64::from(max_r) {
                break;
            }
        }

        round_num = round_num.saturating_add(1);
        let round_started_ms = now_ms();
        {
            let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
            guard.next_round_at_ms = None;
        }

        let round_res = orchestrator
            .run_round_cancellable_with_batch(
                cfg.pool_args.clone(),
                stop_rx.clone(),
                Some(&owned_batch_id),
                cfg.proxy_heal
                    .enabled
                    .then_some(cfg.proxy_heal.max_accounts_per_exit),
            )
            .await;
        let round_finished_ms = now_ms();
        let stopped_during_round = is_stop_signaled(&stop_rx);

        let mut round_report_opt: Option<PoolRunReport> = None;
        match round_res {
            Ok(report) => {
                let round_failed = classify_pool_round_failed(&report, stopped_during_round);
                let round_ok = report.ok && !round_failed && !stopped_during_round;
                let sanitized_err = report
                    .error
                    .as_deref()
                    .map(|e| log_and_sanitize_error("pool-round", e));
                let summary = DaemonRoundSummary {
                    round: round_num,
                    started_at_ms: round_started_ms,
                    finished_at_ms: round_finished_ms,
                    ok: round_ok,
                    total_accounts: report.total_accounts,
                    completed_accounts: report.completed_accounts,
                    blocked_accounts: report.blocked_accounts,
                    failed_accounts: report.failed_accounts,
                    error: sanitized_err.clone(),
                };
                last_round = Some(summary);

                let majority_failed = report.total_accounts > 0
                    && report.failed_accounts > report.completed_accounts;
                if round_failed || majority_failed {
                    rounds_failed = rounds_failed.saturating_add(1);
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    last_error = sanitized_err.or_else(|| {
                        Some(format!(
                            "pool round degraded/failed (completed={}, failed={}, blocked={})",
                            report.completed_accounts,
                            report.failed_accounts,
                            report.blocked_accounts
                        ))
                    });
                } else if !stopped_during_round {
                    rounds_completed = rounds_completed.saturating_add(1);
                    consecutive_failures = 0;
                    if !report.ok {
                        had_partial_account_failure = true;
                        last_error = sanitized_err.or_else(|| {
                            Some(format!(
                                "pool round had partial failures (failed={}, blocked={})",
                                report.failed_accounts, report.blocked_accounts
                            ))
                        });
                    } else {
                        last_error = None;
                    }
                }
                round_report_opt = Some(report);
            }
            Err(err) => {
                let sanitized = log_and_sanitize_error("pool-round", &err);
                let summary = DaemonRoundSummary {
                    round: round_num,
                    started_at_ms: round_started_ms,
                    finished_at_ms: round_finished_ms,
                    ok: false,
                    total_accounts: 0,
                    completed_accounts: 0,
                    blocked_accounts: 0,
                    failed_accounts: 0,
                    error: Some(sanitized.clone()),
                };
                last_round = Some(summary);
                if !stopped_during_round {
                    rounds_failed = rounds_failed.saturating_add(1);
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    last_error = Some(sanitized);
                }
            }
        }

        circuit_breaker_active = consecutive_failures >= cfg.consecutive_failure_pause_threshold;
        let sleep_secs = compute_circuit_breaker_backoff_secs(
            cfg.round_interval_secs,
            consecutive_failures,
            cfg.consecutive_failure_pause_threshold,
            cfg.max_backoff_secs,
        );

        {
            let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
            guard.rounds_completed = rounds_completed;
            guard.rounds_failed = rounds_failed;
            guard.consecutive_failures = consecutive_failures;
            guard.circuit_breaker_active = circuit_breaker_active;
            guard.current_backoff_secs = sleep_secs;
            guard.last_round_at_ms = Some(round_finished_ms);
            guard.last_round = last_round.clone();
            guard.last_error = last_error.clone();
        }

        if is_stop_signaled(&stop_rx) {
            break;
        }

        // Between-round P0-2b: Proxy subscription rotation / dead-node self-heal (runs strictly
        // between rounds while daemon.lock is held and zero pool workers are active).
        if cfg.proxy_heal.enabled && !is_stop_signaled(&stop_rx) {
            let heal_now = now_ms();
            let ready_count = match query_ready_proxy_count(&cfg.pool_args.data_dir) {
                Ok(n) => {
                    if n < cfg.proxy_heal.min_ready_proxies {
                        proxy_pool_unhealthy = true;
                    }
                    Some(n)
                }
                Err(e) => {
                    let clean = log_and_sanitize_error("proxy-heal-ready-check", &e);
                    let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                    guard.proxy_heal.last_error = Some(clean);
                    had_subtask_failure = true;
                    proxy_pool_unhealthy = true;
                    None
                }
            };
            let watched_clash_path = platform_pool::proxy_heal::resolve_watched_clash_path(
                cfg.proxy_heal
                    .clash_config
                    .as_deref()
                    .or(cfg.pool_args.clash_config.as_deref()),
            );
            if let Some(reason) = proxy_heal_tracker.evaluate_after_round(
                &cfg.proxy_heal,
                watched_clash_path.as_deref(),
                round_report_opt.as_ref(),
                ready_count,
                heal_now,
            ) {
                {
                    let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                    guard.proxy_heal.heals_attempted =
                        guard.proxy_heal.heals_attempted.saturating_add(1);
                    guard.proxy_heal.last_trigger_reason = Some(reason.clone());
                }
                let mut heal_cfg = cfg.proxy_heal.clone();
                if heal_cfg.clash_config.is_none() {
                    heal_cfg.clash_config = cfg.pool_args.clash_config.clone();
                }
                let suspect_labels = proxy_heal_tracker.suspect_node_labels();
                match run_proxy_self_heal(
                    &cfg.pool_args.data_dir,
                    &heal_cfg,
                    suspect_labels,
                    Some(stop_rx.clone()),
                )
                .await
                {
                    Ok(rep) => {
                        let ts = now_ms();
                        proxy_heal_tracker.record_heal_attempt(ts, true);
                        proxy_pool_unhealthy = false;
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        guard.proxy_heal.heals_succeeded =
                            guard.proxy_heal.heals_succeeded.saturating_add(1);
                        guard.proxy_heal.last_heal_at_ms = Some(ts);
                        guard.proxy_heal.last_ready_proxies = Some(rep.ready_count);
                        guard.proxy_heal.last_bound_accounts = Some(rep.bound_account_count);
                        guard.proxy_heal.last_error = None;
                    }
                    Err(err) => {
                        let ts = now_ms();
                        let is_cancel = err.contains("CANCELLED_BY_SHUTDOWN");
                        if !is_cancel {
                            proxy_heal_tracker.record_heal_attempt(ts, false);
                            had_subtask_failure = true;
                            proxy_pool_unhealthy = true;
                        }
                        let clean = log_and_sanitize_error("proxy-heal", &err);
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        if !is_cancel {
                            guard.proxy_heal.heals_failed =
                                guard.proxy_heal.heals_failed.saturating_add(1);
                            guard.proxy_heal.last_heal_at_ms = Some(ts);
                        }
                        guard.proxy_heal.last_error = Some(clean);
                    }
                }
            } else if proxy_heal_tracker.has_pending_heal() {
                proxy_pool_unhealthy = true;
            } else if ready_count.is_some_and(|n| n >= cfg.proxy_heal.min_ready_proxies) {
                proxy_pool_unhealthy = false;
            }
        }

        // Between-round P0-1b: Controlled Stage 2 batch resume & listing sweep (strictly between
        // rounds, sharing one cross-account SteamRequestGate, default disabled).
        // Skip whenever proxy_pool_unhealthy is latched (until a healthy check or self-heal succeeds).
        if cfg.market_batch.enabled && !proxy_pool_unhealthy && !is_stop_signaled(&stop_rx) {
            let sweep_now = now_ms();
            let interval_ms = (cfg.market_batch.sweep_interval_secs as i64).saturating_mul(1_000);
            let due = last_market_sweep_at_ms
                .is_none_or(|prev| sweep_now.saturating_sub(prev) >= interval_ms);
            if due {
                last_market_sweep_at_ms = Some(sweep_now);
                let mut scoped_batch_cfg = cfg.market_batch.clone();
                scoped_batch_cfg.buy_mode_threshold_percent = effective_buy_mode_threshold_percent(
                    &buy_mode_threshold_override,
                    cfg.market_batch.buy_mode_threshold_percent,
                );
                if !cfg.pool_args.all
                    || !cfg.pool_args.profiles.is_empty()
                    || cfg.pool_args.limit.is_some()
                {
                    let mut parent_scope = std::collections::BTreeSet::new();
                    if let Some(ref rep) = round_report_opt {
                        for acct in &rep.accounts {
                            if let Ok((canon, _)) =
                                platform_pool::pool_import::canonicalize_account_identity(&acct.profile, None)
                            {
                                parent_scope.insert(canon);
                            }
                        }
                    } else if !cfg.pool_args.profiles.is_empty() {
                        let mut ordered = Vec::new();
                        let mut seen = std::collections::HashSet::new();
                        for raw in &cfg.pool_args.profiles {
                            for part in raw.split(',') {
                                if let Ok((canon, _)) =
                                    platform_pool::pool_import::canonicalize_account_identity(part, None)
                                {
                                    if seen.insert(canon.clone()) {
                                        ordered.push(canon);
                                    }
                                }
                            }
                        }
                        if let Some(limit) = cfg.pool_args.limit {
                            ordered.truncate(limit);
                        }
                        parent_scope.extend(ordered);
                    }
                    // Note: if `cfg.pool_args.all && cfg.pool_args.limit.is_some()` and pool prep failed
                    // (`round_report_opt.is_none()`), `parent_scope` stays empty (fail-closed) so
                    // market_batch never exceeds the configured `--limit` canary subset.
                    scoped_batch_cfg.allowed_profiles = match scoped_batch_cfg.allowed_profiles {
                        Some(existing) => Some(existing.intersection(&parent_scope).cloned().collect()),
                        None => Some(parent_scope),
                    };
                }
                match run_market_resume_batch(
                    &scoped_batch_cfg,
                    Some(shared_market_gate.clone()),
                    Some(stop_rx.clone()),
                )
                .await
                {
                    Ok(rep) => {
                        let ts = now_ms();
                        if !rep.ok && !rep.halted_by_shutdown {
                            had_subtask_failure = true;
                        }
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        guard.market_batch.sweeps_run =
                            guard.market_batch.sweeps_run.saturating_add(1);
                        guard.market_batch.listings_succeeded = guard
                            .market_batch
                            .listings_succeeded
                            .saturating_add(rep.succeeded as u64);
                        guard.market_batch.listings_failed = guard
                            .market_batch
                            .listings_failed
                            .saturating_add(rep.failed as u64);
                        guard.market_batch.last_sweep_at_ms = Some(ts);
                        guard.market_batch.last_ready_candidates = rep.ready_candidates;
                        guard.market_batch.last_halted_by_throttle = rep.halted_by_throttle;
                        guard.market_batch.last_error = rep
                            .items
                            .iter()
                            .filter(|i| i.status != "pending_hold")
                            .find_map(|i| i.error.clone())
                            .or_else(|| rep.ledger_errors.first().cloned());
                    }
                    Err(err) => {
                        let ts = now_ms();
                        if !err.contains("CANCELLED_BY_SHUTDOWN") {
                            had_subtask_failure = true;
                        }
                        let clean = log_and_sanitize_error("market-batch", &err);
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        guard.market_batch.sweeps_run =
                            guard.market_batch.sweeps_run.saturating_add(1);
                        guard.market_batch.last_sweep_at_ms = Some(ts);
                        guard.market_batch.last_error = Some(clean);
                    }
                }
            }
        }

        // Between-round conservative auto-reprice sweep (non-resident rounds; shares SteamRequestGate).
        if cfg.market_reprice.enabled && !proxy_pool_unhealthy && !is_stop_signaled(&stop_rx) {
            let sweep_now = now_ms();
            let interval_ms = (cfg.market_reprice.sweep_interval_secs as i64).saturating_mul(1_000);
            let due = last_reprice_sweep_at_ms
                .is_none_or(|prev| sweep_now.saturating_sub(prev) >= interval_ms);
            if due {
                last_reprice_sweep_at_ms = Some(sweep_now);
                let mut scoped_reprice_cfg = cfg.market_reprice.clone();
                scoped_reprice_cfg.buy_mode_threshold_percent = effective_buy_mode_threshold_percent(
                    &buy_mode_threshold_override,
                    cfg.market_reprice.buy_mode_threshold_percent,
                );
                if !cfg.pool_args.all
                    || !cfg.pool_args.profiles.is_empty()
                    || cfg.pool_args.limit.is_some()
                {
                    let mut parent_scope = std::collections::BTreeSet::new();
                    if let Some(ref rep) = round_report_opt {
                        for acct in &rep.accounts {
                            if let Ok((canon, _)) =
                                platform_pool::pool_import::canonicalize_account_identity(&acct.profile, None)
                            {
                                parent_scope.insert(canon);
                            }
                        }
                    } else if !cfg.pool_args.profiles.is_empty() {
                        let mut ordered = Vec::new();
                        let mut seen = std::collections::HashSet::new();
                        for raw in &cfg.pool_args.profiles {
                            for part in raw.split(',') {
                                if let Ok((canon, _)) =
                                    platform_pool::pool_import::canonicalize_account_identity(part, None)
                                {
                                    if seen.insert(canon.clone()) {
                                        ordered.push(canon);
                                    }
                                }
                            }
                        }
                        if let Some(limit) = cfg.pool_args.limit {
                            ordered.truncate(limit);
                        }
                        parent_scope.extend(ordered);
                    }
                    scoped_reprice_cfg.allowed_profiles = match scoped_reprice_cfg.allowed_profiles
                    {
                        Some(existing) => Some(existing.intersection(&parent_scope).cloned().collect()),
                        None => Some(parent_scope),
                    };
                }
                match run_market_reprice_sweep(
                    &scoped_reprice_cfg,
                    Some(shared_market_gate.clone()),
                    Some(stop_rx.clone()),
                )
                .await
                {
                    Ok(rep) => {
                        let ts = now_ms();
                        if !rep.ok && !rep.halted_by_shutdown {
                            had_subtask_failure = true;
                        }
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        guard.market_reprice.sweeps_run =
                            guard.market_reprice.sweeps_run.saturating_add(1);
                        guard.market_reprice.reprices_succeeded = guard
                            .market_reprice
                            .reprices_succeeded
                            .saturating_add(rep.succeeded as u64);
                        guard.market_reprice.reprices_reconciled_sold = guard
                            .market_reprice
                            .reprices_reconciled_sold
                            .saturating_add(rep.reconciled_sold as u64);
                        guard.market_reprice.reprices_skipped = guard
                            .market_reprice
                            .reprices_skipped
                            .saturating_add(rep.skipped as u64);
                        guard.market_reprice.reprices_failed = guard
                            .market_reprice
                            .reprices_failed
                            .saturating_add(rep.failed as u64);
                        guard.market_reprice.last_sweep_at_ms = Some(ts);
                        guard.market_reprice.last_candidates = rep.candidates_found;
                        guard.market_reprice.last_halted_by_throttle = rep.halted_by_throttle;
                        guard.market_reprice.last_error = rep
                            .items
                            .iter()
                            .find_map(|i| i.error.clone())
                            .or_else(|| rep.ledger_errors.first().cloned());
                    }
                    Err(err) => {
                        let ts = now_ms();
                        if !err.contains("CANCELLED_BY_SHUTDOWN") {
                            had_subtask_failure = true;
                        }
                        let clean = log_and_sanitize_error("market-reprice", &err);
                        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                        guard.market_reprice.sweeps_run =
                            guard.market_reprice.sweeps_run.saturating_add(1);
                        guard.market_reprice.last_sweep_at_ms = Some(ts);
                        guard.market_reprice.last_error = Some(clean);
                    }
                }
            }
        }

        if is_stop_signaled(&stop_rx) {
            break;
        }
        if let Some(max_r) = cfg.max_rounds {
            if round_num >= u64::from(max_r) {
                break;
            }
        }

        if sleep_secs > 0 {
            {
                let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
                guard.next_round_at_ms =
                    Some(now_ms().saturating_add((sleep_secs as i64).saturating_mul(1_000)));
            }
            tokio::select! {
                biased;
                _ = wait_for_stop(&mut stop_rx) => {}
                _ = tokio::time::sleep(Duration::from_secs(sleep_secs)) => {}
            }
            let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
            guard.next_round_at_ms = None;
        }
    }

    let _ = price_stop_tx.send_replace(true);
    price_task
        .join_with_timeout(Duration::from_secs(PRICE_TASK_JOIN_TIMEOUT_SECS))
        .await;
    resident_proxy_heal_task
        .join_with_timeout(Duration::from_secs(PRICE_TASK_JOIN_TIMEOUT_SECS))
        .await;
    resident_market_batch_task
        .join_with_timeout(Duration::from_secs(PRICE_TASK_JOIN_TIMEOUT_SECS))
        .await;

    let (
        price_refresh_snap,
        proxy_heal_snap,
        market_batch_snap,
        market_reprice_snap,
        dynamic_threshold_snap,
    ) = {
        let mut guard = snapshot.write().unwrap_or_else(|e| e.into_inner());
        guard.running = false;
        guard.finished_at_ms = Some(now_ms());
        guard.next_round_at_ms = None;
        guard.price_refresh.next_scan_at_ms = None;
        (
            guard.price_refresh.clone(),
            guard.proxy_heal.clone(),
            guard.market_batch.clone(),
            guard.market_reprice.clone(),
            guard.dynamic_threshold.clone(),
        )
    };

    // Release DaemonLock only after orchestrator round & price_task have completely exited.
    {
        let mut lock_guard = lock_slot.lock().unwrap_or_else(|e| e.into_inner());
        *lock_guard = None;
    }

    let stopped_early = is_stop_signaled(&stop_rx);
    let ok = !stopped_early
        && rounds_failed == 0
        && !had_partial_account_failure
        && !had_subtask_failure;
    DaemonRunReport {
        ok,
        stopped_early,
        mode: cfg.mode(),
        rounds_completed,
        rounds_failed,
        consecutive_failures,
        circuit_breaker_active,
        price_refresh: price_refresh_snap,
        proxy_heal: proxy_heal_snap,
        market_batch: market_batch_snap,
        market_reprice: market_reprice_snap,
        dynamic_threshold: dynamic_threshold_snap,
        last_round,
        error: last_error,
    }
}

fn classify_pool_round_failed(report: &PoolRunReport, stopped_early: bool) -> bool {
    report.error.is_some()
        || (report.total_accounts > 0 && report.completed_accounts == 0 && !stopped_early)
}

/// Selects up to `limit` enabled, non-blocked pool accounts due for a low-rate `/market/myhistory/`
/// sales sync, prioritizing accounts with active `verified_active` listings not synced in
/// `active_interval_ms`, followed by accounts never synced or stale beyond `idle_interval_ms`.
fn select_due_sales_sync_profiles(
    data_dir: &Path,
    allowed_profiles: Option<&std::collections::BTreeSet<String>>,
    skip_profiles: &std::collections::HashSet<String>,
    now_ms: i64,
    active_interval_ms: i64,
    idle_interval_ms: i64,
    limit: usize,
) -> Vec<String> {
    if limit == 0 {
        return Vec::new();
    }
    let Ok(accounts) = platform_pool::pool_import::list_pool_accounts_readonly(data_dir) else {
        return Vec::new();
    };
    let mut ranked: Vec<(u8, i64, String)> = Vec::new();
    for acct in accounts {
        if acct.disabled || skip_profiles.contains(&acct.profile) {
            continue;
        }
        if let Some(allowed) = allowed_profiles {
            if !allowed.contains(&acct.profile) {
                continue;
            }
        }
        if platform_pool::pool_import::check_existing_account_block(data_dir, &acct.profile, false)
            .ok()
            .flatten()
            .is_some()
        {
            continue;
        }
        let Ok(db_path) =
            platform_pool::pool_import::account_ledger_path_for_mode(data_dir, &acct.profile, false)
        else {
            continue;
        };
        let has_active_listing = a3_ledger::list_market_listings_readonly(&db_path, Some(&acct.profile))
            .ok()
            .is_some_and(|rows| {
                rows.iter()
                    .any(|r| r.listing_status == "verified_active" || r.listing_status == "submitted_no_conf")
            });
        let last_checked = a3_ledger::get_market_sales_sync_readonly(&db_path, &acct.profile)
            .ok()
            .flatten()
            .and_then(|s| s.last_checked_at_ms)
            .unwrap_or(0);
        let age = now_ms.saturating_sub(last_checked);
        if has_active_listing && age >= active_interval_ms {
            ranked.push((0, last_checked, acct.profile.clone()));
        } else if age >= idle_interval_ms {
            ranked.push((1, last_checked, acct.profile.clone()));
        }
    }
    ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
    ranked.into_iter().take(limit).map(|(_, _, p)| p).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_pool::pool_types::AutomationStrategyConfig;
    use std::collections::{BTreeMap, BTreeSet};

    fn temp_test_dir(prefix: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "traymon-daemon-test-{}-{}",
            prefix,
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        dir
    }

    fn base_pool_args(data_dir: PathBuf) -> PoolRunArgs {
        PoolRunArgs {
            data_dir,
            profiles: vec!["m-76561198000000001".to_string()],
            all: false,
            limit: None,
            enable_live_session: false,
            enable_live_gameplay: false,
            dry_run: true,
            loopback_api_base: Some("http://127.0.0.1:18080".to_string()),
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            fixture_ticket_hex: Some("deadbeef".to_string()),
            steamkit_exe: None,
            cm_endpoint: None,
            device_id_prefix: None,
            auth_concurrency: 2,
            stagger_ms: 0,
            stage: 1,
            difficulty: "normal".to_string(),
            max_cycles: 1,
            reconcile_interval_secs: 60,
            fast_sleep_for_test: true,
            auto_select_starters: false,
            auto_incubate: false,
            auto_claim_ready: false,
            auto_release_below_grade: None,
            strategy: AutomationStrategyConfig::default(),
            market_currency: 1,
            market_price_lookup: BTreeMap::new(),
            thin_market_keys: BTreeSet::new(),
        }
    }

    fn base_daemon_config(data_dir: PathBuf) -> DaemonConfig {
        DaemonConfig {
            pool_args: base_pool_args(data_dir),
            price_refresh: PriceRefreshConfig::default(),
            proxy_heal: ProxyHealConfig::default(),
            market_batch: MarketBatchConfig::default(),
            market_reprice: MarketRepriceConfig::default(),
            dynamic_threshold: DynamicThresholdConfig::default(),
            round_interval_secs: DEFAULT_ROUND_INTERVAL_SECS,
            max_rounds: None,
            consecutive_failure_pause_threshold: DEFAULT_CONSECUTIVE_FAILURE_PAUSE_THRESHOLD,
            max_backoff_secs: DEFAULT_MAX_BACKOFF_SECS,
        }
    }

    #[test]
    fn daemon_config_validates_bounds_and_redacts_public_view() {
        let dir = temp_test_dir("validate");
        // Live dry-run config with Clash/proxy settings to verify redaction.
        let mut live_cfg = base_daemon_config(dir.clone());
        live_cfg.pool_args.loopback_api_base = None;
        live_cfg.pool_args.enable_live_session = true;
        live_cfg.pool_args.fast_sleep_for_test = false;
        live_cfg.pool_args.reconcile_interval_secs = 60;
        live_cfg.pool_args.fixture_ticket_hex = None;
        live_cfg.pool_args.proxy =
            Some("http://alice:super-secret-pass@127.0.0.1:8080".to_string());
        live_cfg.pool_args.clash_config = Some(PathBuf::from(r"C:\secret\clash\profile.yaml"));
        live_cfg.price_refresh.clash_config = Some(PathBuf::from(r"C:\secret\price\clash.yaml"));
        live_cfg.price_refresh.raw_proxies = vec![
            "http://bob:top-secret-pw@127.0.0.1:9090".to_string(),
            "direct".to_string(),
        ];

        assert!(live_cfg.validate().is_ok());

        let view = live_cfg.public_view();
        let serialized = view.to_string();
        assert!(!serialized.contains("super-secret-pass"));
        assert!(!serialized.contains("top-secret-pw"));
        assert!(!serialized.contains("profile.yaml"));
        assert!(!serialized.contains("clash.yaml"));
        assert_eq!(view["priceRefresh"]["clashConfigConfigured"], json!(true));
        assert_eq!(view["priceRefresh"]["proxyCount"], json!(2));
        assert_eq!(view["pool"]["clashConfigConfigured"], json!(true));

        // Reject live daemon with loopback_market_origin.
        let mut live_with_loopback_market = live_cfg.clone();
        live_with_loopback_market.price_refresh.clash_config = None;
        live_with_loopback_market.price_refresh.loopback_market_origin =
            Some("http://127.0.0.1:18123".to_string());
        assert!(live_with_loopback_market.validate().is_err());

        // Reject loopback daemon with price_refresh.enabled=true and no loopback_market_origin.
        let mut loopback_no_origin = base_daemon_config(dir.clone());
        loopback_no_origin.price_refresh.enabled = true;
        assert!(loopback_no_origin.validate().is_err());

        // Reject loopback daemon with clash_config on pool or price_refresh.
        let mut loopback_clash = base_daemon_config(dir.clone());
        loopback_clash.pool_args.clash_config = Some(PathBuf::from(r"C:\clash.yaml"));
        assert!(loopback_clash.validate().is_err());

        let mut loopback_price_clash = base_daemon_config(dir.clone());
        loopback_price_clash.price_refresh.clash_node = Some("HK-01".to_string());
        assert!(loopback_price_clash.validate().is_err());

        // Reject non-loopback origin in loopback_market_origin.
        let mut bad_origin = base_daemon_config(dir.clone());
        bad_origin.price_refresh.loopback_market_origin = Some("http://example.com".to_string());
        assert!(bad_origin.validate().is_err());

        // Reject max_backoff_secs < round_interval_secs.
        let mut bad_backoff = base_daemon_config(dir.clone());
        bad_backoff.round_interval_secs = 600;
        bad_backoff.max_backoff_secs = 300;
        assert!(bad_backoff.validate().is_err());

        // Reject round_interval_secs == 0 without max_rounds.
        let mut bad_zero_interval = base_daemon_config(dir.clone());
        bad_zero_interval.round_interval_secs = 0;
        bad_zero_interval.max_rounds = None;
        assert!(bad_zero_interval.validate().is_err());

        // Reject currency mismatch when price_refresh is enabled.
        let mut bad_currency_match = base_daemon_config(dir.clone());
        bad_currency_match.price_refresh.enabled = true;
        bad_currency_match.price_refresh.loopback_market_origin =
            Some("http://127.0.0.1:18123".to_string());
        bad_currency_match.price_refresh.currency = 23;
        bad_currency_match.pool_args.market_currency = 1;
        assert!(bad_currency_match.validate().is_err());

        // Reject out-of-bounds max_pages / retention_hours / currency / threshold / max_rounds.
        let mut bad_pages = base_daemon_config(dir.clone());
        bad_pages.price_refresh.max_pages = 51;
        assert!(bad_pages.validate().is_err());

        let mut bad_retention = base_daemon_config(dir.clone());
        bad_retention.price_refresh.retention_hours = 0;
        assert!(bad_retention.validate().is_err());

        let mut bad_currency = base_daemon_config(dir.clone());
        bad_currency.price_refresh.currency = 999;
        assert!(bad_currency.validate().is_err());

        let mut bad_threshold = base_daemon_config(dir.clone());
        bad_threshold.consecutive_failure_pause_threshold = 0;
        assert!(bad_threshold.validate().is_err());

        let mut bad_rounds = base_daemon_config(dir.clone());
        bad_rounds.max_rounds = Some(0);
        assert!(bad_rounds.validate().is_err());

        // Fail-closed: dry_run=false requires enable_live_gameplay=true.
        let mut bad_live = base_daemon_config(dir.clone());
        bad_live.pool_args.dry_run = false;
        bad_live.pool_args.enable_live_gameplay = false;
        assert!(bad_live.validate().is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sanitize_public_error_strips_paths_and_proxy_credentials() {
        let raw = "🇯🇵 Node-JP-Test failed to open \\\\?\\D:\\mock\\do-assistant\\data\\market-prices.sqlite and C:\\Users\\alice\\clash.yaml via http://bob:secret123@10.0.0.1:8080/path {\"accessToken\"\n\t:\n\t\"tok_json_secret\", \"refreshToken\" : \"ref_json_secret\", \"cookie\": \"json_cookie_secret\"} Authorization:\tBearer\topaque_non_jwt_token_999\r\nCookie: 'prefs'=SINGLE_QUOTE_LEAK; meta=\"foo}bar]baz\"; sessionid=\"quoted_abc\"; steamLoginSecure=\"7656119_SECRET\"; plain_after=AFTER_BRACE_LEAK\r\nCookie:   \r\nX-Trail: ok";
        let clean = sanitize_public_error(raw);
        assert!(clean.contains("🇯🇵 Node-JP-Test"));
        assert!(!clean.contains("market-prices.sqlite"));
        assert!(!clean.contains("clash.yaml"));
        assert!(!clean.contains("secret123"));
        assert!(!clean.contains("bob:"));
        assert!(!clean.contains("tok_json_secret"));
        assert!(!clean.contains("ref_json_secret"));
        assert!(!clean.contains("json_cookie_secret"));
        assert!(!clean.contains("opaque_non_jwt_token_999"));
        assert!(!clean.contains("SINGLE_QUOTE_LEAK"));
        assert!(!clean.contains("quoted_abc"));
        assert!(!clean.contains("7656119_SECRET"));
        assert!(!clean.contains("AFTER_BRACE_LEAK"));
        assert!(clean.contains("X-Trail: ok"));
        assert!(clean.contains("<redacted-path>"));
        assert!(clean.contains("http://<redacted>@10.0.0.1:8080/path"));

        // Windows drive paths containing spaces in folder names must be redacted completely.
        let spaced = sanitize_public_error("failed reading C:\\Private Folder\\operator.txt now");
        assert!(!spaced.contains("Private"));
        assert!(!spaced.contains("Folder"));
        assert!(!spaced.contains("operator.txt"));
        assert!(spaced.contains("<redacted-path>"));
        assert!(spaced.ends_with(" now"));
    }

    #[test]
    fn zero_page_throttled_scan_classified_as_failure() {
        let report = ScanMarketPricesReport {
            pages_scanned: 0,
            items_parsed: 0,
            baselines_updated: 0,
            target_currency_baselines_updated: 0,
            samples_inserted: 0,
            currency_id: 1,
            observed_currency_ids: Vec::new(),
            throttled: true,
            proxy_switches: 1,
            db_path: "market-prices.sqlite".to_string(),
            last_error: Some("HTTP 429 Too Many Requests".to_string()),
        };
        assert!(classify_scan_zero_page_failure(&report).is_some());

        let ok_report = ScanMarketPricesReport {
            pages_scanned: 2,
            items_parsed: 20,
            throttled: true,
            ..report
        };
        assert!(classify_scan_zero_page_failure(&ok_report).is_none());
    }

    #[test]
    fn daemon_lock_enforces_single_instance_per_data_dir() {
        let dir = temp_test_dir("lock");
        let first = acquire_daemon_lock(&dir).expect("first lock should succeed");
        let second = acquire_daemon_lock(&dir);
        assert!(
            second.is_err(),
            "second lock must fail closed while first holds daemon.lock"
        );
        drop(first);

        let third = acquire_daemon_lock(&dir);
        assert!(
            third.is_ok(),
            "lock acquisition must succeed after previous lock is dropped"
        );
        drop(third);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn circuit_breaker_computes_bounded_exponential_backoff() {
        // Below threshold: normal round_interval_secs.
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 0, 3, 600), 60);
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 2, 3, 600), 60);
        // At and above threshold: exponential doubling capped at max_backoff_secs.
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 3, 3, 600), 120);
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 4, 3, 600), 240);
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 5, 3, 600), 480);
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 6, 3, 600), 600);
        assert_eq!(compute_circuit_breaker_backoff_secs(60, 100, 3, 600), 600);
        // Even if caller passes max_backoff < round_interval, never drops below round_interval.
        assert_eq!(compute_circuit_breaker_backoff_secs(300, 5, 3, 60), 300);
    }

    #[tokio::test]
    async fn trigger_price_refresh_rejects_unconfigured_or_disabled_server_config() {
        let dir = temp_test_dir("price-auth");
        let orchestrator = Arc::new(PoolOrchestrator::new(dir.clone()));
        let supervisor = DaemonSupervisor::new(dir.clone(), orchestrator);

        // Unconfigured server price config -> fail closed.
        let err1 = supervisor
            .trigger_price_refresh_now(None)
            .await
            .expect_err("unconfigured server price refresh must fail closed");
        assert!(err1.contains("disabled or not configured"));

        // Configured but enabled=false -> fail closed.
        let mut disabled_cfg = PriceRefreshConfig::default();
        disabled_cfg.enabled = false;
        supervisor.set_server_price_config(disabled_cfg);
        let err2 = supervisor
            .trigger_price_refresh_now(None)
            .await
            .expect_err("disabled server price refresh must fail closed");
        assert!(err2.contains("disabled or not configured"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn daemon_supervisor_rejects_concurrent_start_and_stops_cleanly() {
        let dir = temp_test_dir("supervisor");
        let orchestrator = Arc::new(PoolOrchestrator::new(dir.clone()));
        let supervisor = DaemonSupervisor::new(dir.clone(), orchestrator.clone());

        let mut cfg = base_daemon_config(dir.clone());
        cfg.round_interval_secs = 60;
        cfg.max_backoff_secs = 120;
        cfg.pool_args.loopback_api_base = Some("http://127.0.0.1:9".to_string());

        let started = supervisor
            .start_background(cfg.clone())
            .await
            .expect("first start_background should succeed");
        assert!(started.running);
        assert_eq!(started.mode, "loopback-daemon");
        assert!(supervisor.is_running());
        assert!(supervisor.is_running_loopback());

        // Live price refresh must be rejected while loopback daemon is active.
        let mut live_price_cfg = PriceRefreshConfig::default();
        live_price_cfg.enabled = true;
        let live_err = supervisor
            .trigger_price_refresh_now(Some(live_price_cfg))
            .await
            .expect_err("live price refresh must be rejected during loopback daemon");
        assert!(live_err.contains("loopback daemon"));

        // Concurrent start on the same supervisor must be rejected.
        let dup = supervisor.start_background(cfg.clone()).await;
        assert!(dup.is_err());

        // Buy-mode threshold hot update: bounded, mirrored into the public config view,
        // and picked up by sweeps through the shared override slot.
        assert!(supervisor.set_buy_mode_threshold_percent(100).is_err());
        assert!(supervisor.set_buy_mode_threshold_percent(-1).is_err());
        let repriced = supervisor
            .set_buy_mode_threshold_percent(10)
            .expect("hot update must succeed while daemon is running");
        assert_eq!(repriced.config["marketBatch"]["buyModeThresholdPercent"], 10);
        assert_eq!(repriced.config["marketReprice"]["buyModeThresholdPercent"], 10);
        assert_eq!(
            effective_buy_mode_threshold_percent(&supervisor.buy_mode_threshold_override, 5),
            10
        );
        assert_eq!(
            effective_buy_mode_threshold_percent(
                &AtomicI64::new(BUY_MODE_THRESHOLD_NO_OVERRIDE),
                5
            ),
            5
        );

        // Second supervisor pointing to the same data_dir must fail closed on daemon.lock.
        let other_orch = Arc::new(PoolOrchestrator::new(dir.clone()));
        let other_sup = DaemonSupervisor::new(dir.clone(), other_orch);
        let lock_err = other_sup.start_background(cfg.clone()).await;
        assert!(
            lock_err.is_err(),
            "second supervisor must fail closed while daemon.lock is held"
        );

        let stopped = supervisor.stop().await;
        assert!(!stopped.running);
        assert!(stopped.finished_at_ms.is_some());
        assert!(
            supervisor.set_buy_mode_threshold_percent(10).is_err(),
            "hot update must be rejected once the daemon has stopped"
        );
        assert!(!orchestrator.is_running());

        // Lock must be released after stop() and orchestrator completion.
        let lock_after = acquire_daemon_lock(&dir);
        assert!(
            lock_after.is_ok(),
            "daemon.lock must be released after supervisor.stop()"
        );
        drop(lock_after);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dynamic_threshold_config_validates_bounds_and_hysteresis_steps_cleanly() {
        let def = DynamicThresholdConfig::default();
        assert!(!def.enabled, "dynamic threshold must default to disabled (fail-closed)");
        assert_eq!(def.min_floor_minor, 6);
        assert_eq!(def.max_ceiling_minor, 12);
        assert_eq!(def.target_queue_low, 40);
        assert_eq!(def.target_queue_high, 120);
        assert_eq!(def.adjust_interval_secs, 1_800);
        assert_eq!(def.step_minor, 1);
        def.validate(false).unwrap();

        // Bounds validation
        let mut bad_floor = def.clone();
        bad_floor.min_floor_minor = 3;
        assert!(bad_floor.validate(false).is_err());

        let mut bad_ceil = def.clone();
        bad_ceil.max_ceiling_minor = 5;
        assert!(bad_ceil.validate(false).is_err());

        let mut bad_band = def.clone();
        bad_band.target_queue_high = 30;
        assert!(bad_band.validate(false).is_err());

        let mut bad_interval = def.clone();
        bad_interval.adjust_interval_secs = 60;
        assert!(bad_interval.validate(false).is_err());
        assert!(bad_interval.validate(true).is_ok());

        // Hysteresis behavior
        let mut cfg = def.clone();
        cfg.enabled = true;
        let t0 = 1_000_000i64;
        let t_soon = t0 + 600_000; // 10 min < 30 min cooldown
        let t_ready = t0 + 1_800_000; // 30 min

        // Cooldown holds steady even when queue is empty
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 8, 0, false, t0, t_soon),
            (8, false, "cooldown_active")
        );

        // Queue below low band -> steps down 1 cent at a time down to hard floor $0.06
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 8, 5, false, t0, t_ready),
            (7, true, "queue_below_low_step_down")
        );
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 7, 5, false, t0, t_ready),
            (6, true, "queue_below_low_step_down")
        );
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 6, 0, false, t0, t_ready),
            (6, false, "at_min_floor")
        );

        // Inside target band (40..=120) -> holds steady
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 7, 40, false, t0, t_ready),
            (7, false, "within_target_band")
        );
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 7, 120, false, t0, t_ready),
            (7, false, "within_target_band")
        );

        // Queue above high band -> steps up 1 cent at a time up to hard ceiling $0.12
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 11, 150, false, t0, t_ready),
            (12, true, "queue_above_high_step_up")
        );
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 12, 200, false, t0, t_ready),
            (12, false, "at_max_ceiling")
        );

        // Throttle guard: never step down while throttled, but still allow stepping up if overloaded
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 8, 5, true, t0, t_ready),
            (8, false, "throttled_hold")
        );
        assert_eq!(
            evaluate_dynamic_threshold_step(&cfg, 8, 150, true, t0, t_ready),
            (9, true, "queue_above_high_step_up")
        );
    }

    #[test]
    fn loopback_unauthenticated_proxy_port_requires_strict_ipv4_http_loopback() {
        let local_ip = ProxySpec::parse(Some("http://127.0.0.1:7890")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&local_ip), Some(7890));

        // Non-HTTP schemes (SOCKS5 / SOCKS5H / HTTPS) MUST be rejected
        let socks5_ip = ProxySpec::parse(Some("socks5://127.0.0.1:1080")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&socks5_ip), None);
        let socks5h_ip = ProxySpec::parse(Some("socks5h://127.0.0.1:1080")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&socks5h_ip), None);
        let socks5_host = ProxySpec::parse(Some("socks5://localhost:1080")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&socks5_host), None);
        let https_ip = ProxySpec::ProxyUrl {
            url: "https://127.0.0.1:8443".into(),
        };
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&https_ip), None);

        // IPv6 loopback and hostname localhost MUST be rejected (strict IPv4 127.0.0.1 only)
        let local_v6 = ProxySpec::parse(Some("http://[::1]:8080")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&local_v6), None);
        let local_host = ProxySpec::parse(Some("http://localhost:7890")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&local_host), None);

        // Remote proxy MUST NOT be returned as local_proxy_port
        let remote = ProxySpec::parse(Some("http://203.0.113.10:7890")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&remote), None);

        // Authenticated loopback proxy MUST NOT be returned as bare local_proxy_port
        let auth_local = ProxySpec::parse(Some("http://user:pass@127.0.0.1:7890")).unwrap();
        assert_eq!(extract_loopback_unauthenticated_proxy_port(&auth_local), None);
    }

    #[tokio::test]
    async fn pool_orchestrator_empty_price_snapshot_and_external_worker_managed_mode() {
        let dir = std::env::temp_dir().join(format!("pm_orch_ext_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let orch = PoolOrchestrator::new(dir.clone());

        let snap = orch.current_price_snapshot(1);
        assert!(snap.prices.is_empty());
        assert_eq!(snap.updated_at_ms, 0);

        orch.set_external_worker_managed(true);
        assert!(orch.is_external_worker_managed());
        let mut ext = PoolRunSnapshot::default();
        ext.running = true;
        ext.mode = "external-workers".into();
        orch.set_external_pool_snapshot(ext);

        let err = orch
            .start_background(base_pool_args(dir.clone()))
            .await
            .unwrap_err();
        assert!(
            err.contains("SteamHub hot-plug workers"),
            "unexpected error: {err}"
        );

        let after_stop = orch.stop().await;
        assert!(
            after_stop.running,
            "stop() must not falsely claim it stopped an external worker"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sales_sync_classifies_market_lock_contention_as_60s_short_deferral() {
        assert_eq!(
            classify_sales_sync_error(
                "another instance already holds market.lock (or lock unavailable): The process cannot access the file because it is being used by another process. (os error 32)"
            ),
            SalesSyncErrorDisposition::ShortDeferLockContention(60_000)
        );
        assert_eq!(
            classify_sales_sync_error("another instance already holds market.lock"),
            SalesSyncErrorDisposition::ShortDeferLockContention(60_000)
        );
        // Permission / path errors MUST NOT be masked as transient lock contention.
        assert_eq!(
            classify_sales_sync_error(
                "another instance already holds market.lock (or lock unavailable): Access is denied. (os error 5)"
            ),
            SalesSyncErrorDisposition::LongBackoff(3_600_000)
        );
        assert_eq!(
            classify_sales_sync_error("Steam CM connect failed: stage=connect result=0"),
            SalesSyncErrorDisposition::LongBackoff(3_600_000)
        );
        assert_eq!(
            classify_sales_sync_error("HTTP 429 Too Many Requests"),
            SalesSyncErrorDisposition::BreakLoop
        );
        assert_eq!(
            classify_sales_sync_error("CANCELLED_BY_SHUTDOWN"),
            SalesSyncErrorDisposition::BreakLoop
        );
    }

    static TEST_RESIDENT_HANDLES_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn report_account_transport_failure_blocks_ambiguous_result0_and_disabled_failover() {
        let _serial = TEST_RESIDENT_HANDLES_LOCK.lock().await;
        use a3_proxy::network_store::{
            AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
            ManagedProxyProtocol, ProxyCheckRecord,
        };
        let dir = std::env::temp_dir().join(format!(
            "pm_mig_guard_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(ProxyCheckRecord {
                at: 1,
                exit: exit.into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 10,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1,
        };
        let mut data = AccountNetworkData::default();
        data.failover.enabled = false;
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "76561198000000001".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000001".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 5,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                ResidentProxyNode {
                    proxy_id: Some("p-src".into()),
                    clash_fingerprint: "fp-src".into(),
                    label: "HK-1".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.1".into()),
                    region: Some("HK".into()),
                    latency_ms: Some(50),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-dst".into()),
                    clash_fingerprint: "fp-dst".into(),
                    label: "JP-1".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.2".into()),
                    region: Some("JP".into()),
                    latency_ms: Some(60),
                },
            ],
            std::collections::HashMap::new(),
        ));
        let _guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
            data_dir: dir.clone(),
            router: Some(router.clone()),
            broker: None,
            broker_steam_ids: Arc::new(HashSet::new()),
        });
        let orch = PoolOrchestrator::new(dir.clone());

        // 1. Ambiguous stage=connect result=0 repeated twice MUST NOT migrate even if failover enabled.
        data.failover.enabled = true;
        store.save(&data).unwrap();
        let ambig = "shared CM connect failed for 76561198000000001: broker remote failure stage=connect result=0 (Operation is not valid)";
        assert!(
            !orch
                .report_account_transport_failure("76561198000000001", "fp-src", ambig)
                .await
        );
        assert!(
            !orch
                .report_account_transport_failure("76561198000000001", "fp-src", ambig)
                .await
        );
        assert_eq!(
            store.load().unwrap().bindings["76561198000000001"].proxy_id.as_deref(),
            Some("p-src")
        );

        // 2. Real transport error with failover.enabled == false MUST NOT mutate binding.
        data.failover.enabled = false;
        store.save(&data).unwrap();
        assert!(
            !orch
                .report_account_transport_failure(
                    "76561198000000001",
                    "fp-src",
                    "proxy transport error: connection reset"
                )
                .await
        );
        assert_eq!(
            store.load().unwrap().bindings["76561198000000001"].proxy_id.as_deref(),
            Some("p-src")
        );

        // 3. Resolution helper returns real persisted revision (5).
        let (_, _, _, fp, rev) = orch
            .resolve_account_proxy_spec_with_fp_and_revision("76561198000000001")
            .expect("resolve with fp and revision");
        assert_eq!(fp.as_deref(), Some("fp-src"));
        assert_eq!(rev, 5);

        drop(_guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn outage_pause_while_probe_in_flight_aborts_commit_with_zero_migrations() {
        let _serial = TEST_RESIDENT_HANDLES_LOCK.lock().await;
        use a3_proxy::network_store::{
            AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
            ManagedProxyProtocol, ProxyCheckRecord,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!(
            "pm_outage_probe_race_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(ProxyCheckRecord {
                at: 1,
                exit: exit.into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 10,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1,
        };
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        data.proxies.push(mk_managed("p-a", "fp-a", "198.51.100.1"));
        data.proxies.push(mk_managed("p-b", "fp-b", "198.51.100.2"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.3"));
        data.bindings.insert(
            "76561198000000001".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000001".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-a".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        data.bindings.insert(
            "76561198000000002".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000002".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-b".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                ResidentProxyNode {
                    proxy_id: Some("p-a".into()),
                    clash_fingerprint: "fp-a".into(),
                    label: "HK-A".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.1".into()),
                    region: Some("HK".into()),
                    latency_ms: Some(40),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-b".into()),
                    clash_fingerprint: "fp-b".into(),
                    label: "SG-B".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.2".into()),
                    region: Some("SG".into()),
                    latency_ms: Some(50),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-dst".into()),
                    clash_fingerprint: "fp-dst".into(),
                    label: "JP-DST".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.3".into()),
                    region: Some("JP".into()),
                    latency_ms: Some(30),
                },
            ],
            HashMap::new(),
        ));
        let _guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
            data_dir: dir.clone(),
            router: Some(router.clone()),
            broker: None,
            broker_steam_ids: Arc::new(HashSet::new()),
        });

        // Deterministic loopback probe server: blocks `/backend` until released!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (probe_entered_tx, probe_entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_probe_tx, release_probe_rx) = tokio::sync::oneshot::channel::<()>();
        let probe_entered_slot = Arc::new(Mutex::new(Some(probe_entered_tx)));
        let release_probe_slot = Arc::new(Mutex::new(Some(release_probe_rx)));

        let srv = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let entered_slot = Arc::clone(&probe_entered_slot);
                let release_slot = Arc::clone(&release_probe_slot);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("GET /backend") {
                        if let Some(tx) = entered_slot.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        let rx_opt = release_slot.lock().unwrap().take();
                        if let Some(rx) = rx_opt {
                            let _ = rx.await;
                        }
                        let body = r#"{"ok":true}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else {
                        let body = r#"{"response":{"serverlist":[{"endpoint":"ext1-hkg1.steamserver.net:443","type":"websockets"}]}}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let endpoints = a3_proxy::probe::ProbeEndpoints {
            exit_url: format!("http://{addr}/exit"),
            steam_url: format!("http://{addr}/steam"),
            backend_url: format!("http://{addr}/backend"),
            allow_loopback: true,
            verify_steam_cm_ws: false,
            verify_community: false,
        };

        let orch = Arc::new(PoolOrchestrator::new(dir.clone()));
        let orch_a = Arc::clone(&orch);
        let ep_a = endpoints.clone();
        let task_a = tokio::spawn(async move {
            orch_a
                .report_account_transport_failure_with_endpoints(
                    "76561198000000001",
                    "fp-a",
                    "proxy transport error: connection reset",
                    &ep_a,
                )
                .await
        });

        // 1. Wait until probe A is deterministically blocked inside `/backend`.
        tokio::time::timeout(Duration::from_secs(5), probe_entered_rx)
            .await
            .expect("probe A must reach backend barrier")
            .unwrap();

        // 2. While probe A is in flight, exit B fails -> triggers multi-exit outage pause!
        let migrated_b = orch
            .report_account_transport_failure_with_endpoints(
                "76561198000000002",
                "fp-b",
                "proxy transport error: connection reset",
                &endpoints,
            )
            .await;
        assert!(!migrated_b, "exit B must be blocked by multi-exit outage guard");

        // 3. Release probe A -> probe succeeds, but commit MUST abort due to outage_guard_epoch!
        let _ = release_probe_tx.send(());
        let migrated_a = tokio::time::timeout(Duration::from_secs(5), task_a)
            .await
            .expect("task A must complete")
            .unwrap();
        assert!(!migrated_a, "probe A commit must abort after outage fired mid-probe");

        let final_net = store.load().unwrap();
        assert_eq!(
            final_net.bindings["76561198000000001"].proxy_id.as_deref(),
            Some("p-a"),
            "account A must have 0 migrations"
        );
        assert_eq!(
            final_net.bindings["76561198000000002"].proxy_id.as_deref(),
            Some("p-b"),
            "account B must have 0 migrations"
        );
        assert!(final_net.failover.history.is_empty());

        srv.abort();
        drop(_guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn candidate_retry_skips_exclusive_zero_load_node_and_migrates_to_available_exit() {
        let _serial = TEST_RESIDENT_HANDLES_LOCK.lock().await;
        use a3_proxy::network_store::{
            AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
            ManagedProxyProtocol, ProxyCheckRecord,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!(
            "pm_retry_excl_exit_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(ProxyCheckRecord {
                at: 1,
                exit: exit.into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 10,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1,
        };
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        // Two nodes share exit 198.51.100.2: p-excl-holder holds an exclusive account, p-excl-zero has node load 0!
        data.proxies.push(mk_managed("p-excl-holder", "fp-excl-holder", "198.51.100.2"));
        data.proxies.push(mk_managed("p-excl-zero", "fp-excl-zero", "198.51.100.2"));
        // p-ok is on 198.51.100.3 with 1 shared account already on it.
        data.proxies.push(mk_managed("p-ok", "fp-ok", "198.51.100.3"));
        data.bindings.insert(
            "76561198000000001".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000001".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 2,
                previous_proxy_id: None,
            },
        );
        data.bindings.insert(
            "76561198000000002".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000002".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-excl-holder".into()),
                allocation: "independent".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        data.bindings.insert(
            "76561198000000003".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000003".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-ok".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let mut assign = HashMap::new();
        assign.insert("m-76561198000000001".into(), "fp-src".into());
        assign.insert("m-76561198000000002".into(), "fp-excl-holder".into());
        assign.insert("m-76561198000000003".into(), "fp-ok".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                ResidentProxyNode {
                    proxy_id: Some("p-src".into()),
                    clash_fingerprint: "fp-src".into(),
                    label: "HK-SRC".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.1".into()),
                    region: Some("HK".into()),
                    latency_ms: Some(40),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-excl-zero".into()),
                    clash_fingerprint: "fp-excl-zero".into(),
                    label: "HK-EXCL-ZERO".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.2".into()),
                    region: Some("HK".into()),
                    latency_ms: Some(20),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-ok".into()),
                    clash_fingerprint: "fp-ok".into(),
                    label: "JP-OK".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.3".into()),
                    region: Some("JP".into()),
                    latency_ms: Some(50),
                },
            ],
            assign,
        ));
        let _guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
            data_dir: dir.clone(),
            router: Some(router.clone()),
            broker: None,
            broker_steam_ids: Arc::new(HashSet::new()),
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..6 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let body = r#"{"response":{"serverlist":[{"endpoint":"ext1-hkg1.steamserver.net:443","type":"websockets"}]}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let endpoints = a3_proxy::probe::ProbeEndpoints {
            exit_url: format!("http://{addr}/exit"),
            steam_url: format!("http://{addr}/steam"),
            backend_url: format!("http://{addr}/backend"),
            allow_loopback: true,
            verify_steam_cm_ws: false,
            verify_community: false,
        };

        let orch = PoolOrchestrator::new(dir.clone());
        let migrated = orch
            .report_account_transport_failure_with_endpoints(
                "76561198000000001",
                "fp-src",
                "proxy transport error: connection reset",
                &endpoints,
            )
            .await;
        assert!(migrated, "account must skip exclusive zero-load node and migrate to p-ok");
        assert_eq!(
            store.load().unwrap().bindings["76561198000000001"].proxy_id.as_deref(),
            Some("p-ok")
        );

        srv.abort();
        drop(_guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn repeated_remote_transport_connect_disconnect_migrates_on_second_streak_not_first() {
        let _serial = TEST_RESIDENT_HANDLES_LOCK.lock().await;
        use a3_proxy::network_store::{
            AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
            ManagedProxyProtocol, ProxyCheckRecord,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/tmp")
            .join(format!("pm_remote_disc_streak_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(ProxyCheckRecord {
                at: now_ms(),
                exit: exit.into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 40,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1,
        };
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "76561198000000099".into(),
            AccountNetworkBinding {
                steam_id: "76561198000000099".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let mut initial = HashMap::new();
        initial.insert("m-76561198000000099".into(), "fp-src".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                ResidentProxyNode {
                    proxy_id: Some("p-src".into()),
                    clash_fingerprint: "fp-src".into(),
                    label: "US-1".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.1".into()),
                    region: Some("US".into()),
                    latency_ms: Some(120),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-dst".into()),
                    clash_fingerprint: "fp-dst".into(),
                    label: "SG-1".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.2".into()),
                    region: Some("SG".into()),
                    latency_ms: Some(50),
                },
            ],
            initial,
        ));
        let _guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
            data_dir: dir.clone(),
            router: Some(router.clone()),
            broker: None,
            broker_steam_ids: Arc::new(HashSet::new()),
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..8 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let body = r#"{"response":{"serverlist":[{"endpoint":"ext1-hkg1.steamserver.net:443","type":"websockets"}]}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let endpoints = a3_proxy::probe::ProbeEndpoints {
            exit_url: format!("http://{addr}/exit"),
            steam_url: format!("http://{addr}/steam"),
            backend_url: format!("http://{addr}/backend"),
            allow_loopback: true,
            verify_steam_cm_ws: false,
            verify_community: false,
        };

        let orch = PoolOrchestrator::new(dir.clone());
        let user_disc = "shared CM connect failed for 76561198000000099: broker remote failure stage=connect result=0 (disconnected:user_initiated)";
        let remote_err = "shared CM connect failed for 76561198000000099: broker remote failure stage=connect result=0 (disconnected:remote_or_transport) endpoint=cmp1-fra1.steamserver.net:443";

        // User-initiated disconnect MUST NOT migrate or pollute streak for subsequent connect disconnects.
        assert!(
            !orch
                .report_account_transport_failure_with_endpoints(
                    "76561198000000099",
                    "fp-src",
                    user_disc,
                    &endpoints,
                )
                .await
        );

        // Attempt 1 (streak=1) MUST NOT migrate on a single transient CM disconnect.
        let m1 = orch
            .report_account_transport_failure_with_endpoints(
                "76561198000000099",
                "fp-src",
                remote_err,
                &endpoints,
            )
            .await;
        assert!(!m1, "1st remote_or_transport disconnect must stay in-place");
        assert_eq!(
            store.load().unwrap().bindings["76561198000000099"].proxy_id.as_deref(),
            Some("p-src")
        );

        // Attempt 2 (streak=2) MUST migrate off the dead node and persist new binding.
        let m2 = orch
            .report_account_transport_failure_with_endpoints(
                "76561198000000099",
                "fp-src",
                remote_err,
                &endpoints,
            )
            .await;
        assert!(m2, "2nd consecutive remote_or_transport disconnect must migrate");
        assert_eq!(
            store.load().unwrap().bindings["76561198000000099"].proxy_id.as_deref(),
            Some("p-dst")
        );

        srv.abort();
        drop(_guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn backend_http_transport_failure_migrates_on_second_hit_even_when_cm_stays_healthy() {
        let _serial = TEST_RESIDENT_HANDLES_LOCK.lock().await;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/tmp")
            .join(format!("a3-daemon-backend-failover-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        let store = a3_proxy::network_store::AccountNetworkStore::new(&dir);
        let mut data = a3_proxy::network_store::AccountNetworkData::default();
        data.failover.enabled = true;
        for (id, fp, label, ip, port) in [
            ("p-au", "fp-au", "AU-A01", "198.51.100.61", 29301),
            ("p-hk", "fp-hk", "HK-A01", "198.51.100.62", 29302),
        ] {
            data.proxies.push(a3_proxy::network_store::ManagedProxy {
                id: id.into(),
                label: label.into(),
                protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
                host: "127.0.0.1".into(),
                port,
                username: None,
                password: None,
                fixed_exit: true,
                source: "clash-local-import".into(),
                clash_fingerprint: Some(fp.into()),
                clash_group_id: None,
                clash_node_name: Some(label.into()),
                check: Some(a3_proxy::network_store::ProxyCheckRecord {
                    at: 1000,
                    exit: ip.into(),
                    steam_ok: true,
                    backend_ok: true,
                    latency_ms: 40,
                }),
                last_verification: None,
                quarantine: None,
                created_at: 1000,
            });
        }
        data.bindings.insert(
            "76561198000000105".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000105".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-au".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let mut assign = HashMap::new();
        assign.insert("m-76561198000000105".into(), "fp-au".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                ResidentProxyNode {
                    proxy_id: Some("p-au".into()),
                    clash_fingerprint: "fp-au".into(),
                    label: "AU-A01".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.61".into()),
                    region: Some("AU".into()),
                    latency_ms: Some(40),
                },
                ResidentProxyNode {
                    proxy_id: Some("p-hk".into()),
                    clash_fingerprint: "fp-hk".into(),
                    label: "HK-A01".into(),
                    proxy_spec: ProxySpec::Direct,
                    exit_ip: Some("198.51.100.62".into()),
                    region: Some("HK".into()),
                    latency_ms: Some(40),
                },
            ],
            assign,
        ));
        let _guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
            data_dir: dir.clone(),
            router: Some(router),
            broker: None,
            broker_steam_ids: Arc::new(HashSet::new()),
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let body = r#"{"response":{"serverlist":[{"endpoint":"ext1-hkg1.steamserver.net:443","type":"websockets"}]}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let endpoints = a3_proxy::probe::ProbeEndpoints {
            exit_url: format!("http://{addr}/exit"),
            steam_url: format!("http://{addr}/steam"),
            backend_url: format!("http://{addr}/backend"),
            allow_loopback: true,
            verify_steam_cm_ws: false,
            verify_community: false,
        };

        let orch = PoolOrchestrator::new(dir.clone());
        let http_err = "proxy transport error: HTTP request error: error sending request for url (https://api.dungekon.com/sync)";

        // 1st backend transport failure stays in-place (streak=1).
        assert!(
            !orch
                .report_account_backend_transport_failure_with_endpoints(
                    "76561198000000105",
                    "fp-au",
                    http_err,
                    &endpoints,
                )
                .await
        );
        // Simulate Steam CM reusing the existing connection on AU-A01 between worker retries:
        // this MUST NOT wipe out `backend_failure_streaks`!
        orch.record_account_transport_success("76561198000000105", "fp-au");

        // 2nd backend transport failure migrates cleanly off AU-A01 -> HK-A01.
        assert!(
            orch.report_account_backend_transport_failure_with_endpoints(
                "76561198000000105",
                "fp-au",
                http_err,
                &endpoints,
            )
            .await
        );
        assert_eq!(
            store.load().unwrap().bindings["76561198000000105"]
                .proxy_id
                .as_deref(),
            Some("p-hk")
        );

        srv.abort();
        drop(_guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn price_refresh_config_validates_primary_and_secondary_app_ids() {
        let mut cfg = PriceRefreshConfig::default();
        assert_eq!(cfg.primary_app_id, a3_market::A3_STEAM_APP_ID);
        assert!(cfg.validate(false).is_ok());

        cfg.primary_app_id = a3_market::BOS_STEAM_APP_ID;
        cfg.max_pages = 15;
        assert!(cfg.validate(false).is_ok());

        cfg.secondary_app_ids = vec![a3_market::A3_STEAM_APP_ID];
        assert!(cfg.validate(false).is_ok());

        cfg.secondary_app_ids = vec![730];
        assert!(cfg.validate(false).is_err());

        cfg.secondary_app_ids.clear();
        cfg.primary_app_id = 730;
        assert!(cfg.validate(false).is_err());
    }

    #[test]
    fn bos_price_snapshot_retains_thin_high_value_baselines_within_24h() {
        let dir = std::env::temp_dir().join(format!(
            "steamhub-bos-price-snap-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = platform_pool::pool_types::market_prices_db_path_for_app(
            &dir,
            a3_market::BOS_STEAM_APP_ID,
            false,
        );
        assert!(db_path.ends_with("market-prices-5367810.sqlite"));

        let now = now_ms();
        let two_hours_ago = now - 2 * 60 * 60 * 1_000;
        let two_days_ago = now - 48 * 60 * 60 * 1_000;
        let items_recent = vec![a3_market::MarketSearchItem {
            hash_name: "Transcendent Ornamental Ring".into(),
            currency_id: 1,
            lowest_minor: 1324,
            sell_listings: 1,
            canonical_keys: vec!["Transcendent Ornamental Ring".into()],
            tags: Vec::new(),
            sampled_at_ms: two_hours_ago,
        }];
        a3_market::record_scan_samples(&db_path, &items_recent, two_hours_ago, 72 * 3_600_000)
            .unwrap();
        let items_stale = vec![a3_market::MarketSearchItem {
            hash_name: "Ancient Stale Sword".into(),
            currency_id: 1,
            lowest_minor: 999,
            sell_listings: 1,
            canonical_keys: vec!["Ancient Stale Sword".into()],
            tags: Vec::new(),
            sampled_at_ms: two_days_ago,
        }];
        a3_market::record_scan_samples(&db_path, &items_stale, two_days_ago, 720 * 3_600_000)
            .unwrap();

        let orch = PoolOrchestrator::new(dir.clone());
        let snap = orch.current_price_snapshot_for_app(a3_market::BOS_STEAM_APP_ID, 1);
        assert_eq!(snap.prices.get("Transcendent Ornamental Ring"), Some(&1324));
        assert!(!snap.prices.contains_key("Ancient Stale Sword"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
