use crate::auth::{ct_eq_str, random_hex_256};
use a3_proxy::network_store::{
    AccountNetworkBinding, AccountNetworkStore, ACCOUNT_NETWORK_FILE,
};
use a3_proxy::{LocalProxyBridge, ProxySpec};
use a3_win::dpapi;
use a3_win::layout::{reject_redirected_path, reject_redirected_tree};
use sha2::{Digest, Sha256};
use axum::{
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::Utc;
use platform_broker::{BrokerDisconnectEvent, BrokerError, SharedSteamBroker};
use platform_gate::SteamCommunityGate;
use platform_ipc::{
    AssignedAccountInfo, PriceSnapshotResponse, ProxyLeaseResponse, WorkerIpcErrorKind,
    WorkerManifest, WorkerPingRequest, WorkerSummaryView,
};
use platform_market::WebPanelState;
use platform_pool::pool_types::{
    current_resident_shared_handles, AccountRuntimeStatus, PoolRunSnapshot,
};
use platform_pool::resident_proxy::{
    is_valid_cm_endpoint, record_cm_endpoint_connect_failure, record_cm_endpoint_success,
    resolve_cm_endpoint_candidates, ResidentProxyRouter,
};
use platform_win::{
    create_owner_only_file, restrict_path_to_current_user, set_plugin_runtime_parent_acl,
    set_worker_runtime_dir_acl, SandboxedProcess, INTEGRITY_SID_LOW,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

/// Strictly private in-core CM credentials; NEVER serialized to Web API or sent to workers.
#[derive(Clone)]
pub(crate) struct PrivateAccountCred {
    pub(crate) account: String,
    pub(crate) refresh_token: String,
    pub(crate) cm_endpoint: String,
    pub(crate) network_profile: Option<Value>,
    pub(crate) network_revision: i64,
}

/// Active CM session route metadata tracked per SteamID so ticket releases, bridge eviction,
/// and recovery always use the real persisted revision and route fingerprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ActiveCmRoute {
    pub(crate) network_revision: i64,
    pub(crate) clash_fp: Option<String>,
    pub(crate) upstream_url: Option<String>,
    pub(crate) cm_endpoint: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectAckDisposition {
    Accepted(i64),
    StaleBindingMigrated,
    DeadlineExceeded,
}

/// Durable Core-side ticket lease metadata surviving across Broker process EOF so owners can
/// cleanly confirm & drain pending releases after Broker restart while cross-owner releases
/// remain strictly rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TicketLeaseRecord {
    pub(crate) worker_id: String,
    pub(crate) broker_process_epoch: u64,
    pub(crate) network_revision: i64,
    pub(crate) released: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DpapiAccountsDoc {
    accounts: BTreeMap<String, DpapiAccountEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DpapiAccountEntry {
    account: String,
    steam_id: String,
    profile: String,
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    cm_endpoint: Option<String>,
}

#[derive(Clone)]
pub(crate) struct WorkerCap {
    pub(crate) token: String,
    pub(crate) game_code: String,
    pub(crate) app_id: u32,
    pub(crate) identity: String,
    pub(crate) market_app_id: Option<u32>,
    pub(crate) readonly_probe: bool,
}

pub(crate) struct ManagedPluginProcess {
    pub(crate) manifest: WorkerManifest,
    pub(crate) instance_id: String,
    pub(crate) pid: u32,
    pub(crate) started_at_ms: i64,
    pub(crate) started_at_mono: Instant,
    pub(crate) staged_exe: PathBuf,
    pub(crate) proc_handle: Option<SandboxedProcess>,
}

/// Lightweight per-instance liveness and bounded diagnostic record updated by
/// `/internal/workers/ping` (without touching `workers` or triggering panel snapshots)
/// and by `/internal/workers/heartbeat` (for legacy/probe compatibility).
#[derive(Clone, Debug)]
pub(crate) struct WorkerLivenessRecord {
    pub(crate) pid: u32,
    pub(crate) alive: bool,
    pub(crate) last_seen_mono: Instant,
    pub(crate) last_seen_wall_ms: i64,
    pub(crate) last_ping_mono: Option<Instant>,
    pub(crate) last_telemetry_mono: Option<Instant>,
    pub(crate) ping_count: u64,
    pub(crate) telemetry_count: u64,
    pub(crate) last_ping_seq: Option<u64>,
    pub(crate) last_ping_rtt_ms: Option<u64>,
    pub(crate) consecutive_ping_failures: u32,
    pub(crate) last_ping_error_kind: Option<WorkerIpcErrorKind>,
    pub(crate) last_telemetry_lock_wait_ms: Option<u64>,
    pub(crate) last_telemetry_rtt_ms: Option<u64>,
    pub(crate) last_telemetry_status: Option<u16>,
    pub(crate) consecutive_telemetry_failures: u32,
    pub(crate) last_telemetry_error_kind: Option<WorkerIpcErrorKind>,
}

impl WorkerLivenessRecord {
    pub(crate) fn new_registered(pid: u32, now_mono: Instant, now_wall_ms: i64) -> Self {
        Self {
            pid,
            alive: true,
            last_seen_mono: now_mono,
            last_seen_wall_ms: now_wall_ms,
            last_ping_mono: None,
            last_telemetry_mono: None,
            ping_count: 0,
            telemetry_count: 0,
            last_ping_seq: None,
            last_ping_rtt_ms: None,
            consecutive_ping_failures: 0,
            last_ping_error_kind: None,
            last_telemetry_lock_wait_ms: None,
            last_telemetry_rtt_ms: None,
            last_telemetry_status: None,
            consecutive_telemetry_failures: 0,
            last_telemetry_error_kind: None,
        }
    }

    pub(crate) fn record_ping(
        &mut self,
        req: &WorkerPingRequest,
        now_mono: Instant,
        now_wall_ms: i64,
    ) {
        self.pid = req.pid;
        if now_mono > self.last_seen_mono {
            self.last_seen_mono = now_mono;
        }
        if self.last_ping_mono.is_none_or(|prev| now_mono > prev) {
            self.last_ping_mono = Some(now_mono);
        }
        self.last_seen_wall_ms = self.last_seen_wall_ms.max(now_wall_ms);
        self.ping_count = self.ping_count.saturating_add(1);

        let is_newer_seq = match (self.last_ping_seq, req.seq) {
            (Some(prev), Some(cur)) => cur >= prev,
            _ => true,
        };
        if is_newer_seq {
            if let Some(seq) = req.seq {
                self.last_ping_seq = Some(seq);
            }
            if let Some(v) = req.last_ping_rtt_ms {
                self.last_ping_rtt_ms = Some(v);
            }
            if let Some(v) = req.consecutive_ping_failures {
                self.consecutive_ping_failures = v;
            }
            if let Some(v) = req.last_ping_error_kind {
                self.last_ping_error_kind = Some(v);
            }
            if let Some(v) = req.last_telemetry_lock_wait_ms {
                self.last_telemetry_lock_wait_ms = Some(v);
            }
            if let Some(v) = req.last_telemetry_rtt_ms {
                self.last_telemetry_rtt_ms = Some(v);
            }
            let has_telemetry_diag = req.last_telemetry_status.is_some()
                || req.last_telemetry_error_kind.is_some()
                || req.last_telemetry_rtt_ms.is_some()
                || req.consecutive_telemetry_failures.is_some();
            if has_telemetry_diag {
                // Overwrite unconditionally (including `None`) so transport failures such as
                // Connect/Timeout clear a previous HTTP 200 instead of pairing stale status with new error.
                self.last_telemetry_status = req.last_telemetry_status;
            }
            if let Some(v) = req.consecutive_telemetry_failures {
                self.consecutive_telemetry_failures = v;
            }
            if let Some(v) = req.last_telemetry_error_kind {
                self.last_telemetry_error_kind = Some(v);
            }
        }
    }

    pub(crate) fn record_telemetry(&mut self, pid: u32, now_mono: Instant, now_wall_ms: i64) {
        self.pid = pid;
        if now_mono > self.last_seen_mono {
            self.last_seen_mono = now_mono;
        }
        if self.last_telemetry_mono.is_none_or(|prev| now_mono > prev) {
            self.last_telemetry_mono = Some(now_mono);
        }
        self.last_seen_wall_ms = self.last_seen_wall_ms.max(now_wall_ms);
        self.telemetry_count = self.telemetry_count.saturating_add(1);
    }

    pub(crate) fn to_view(&self, now_mono: Instant) -> WorkerLivenessView {
        WorkerLivenessView {
            last_seen_age_ms: now_mono
                .saturating_duration_since(self.last_seen_mono)
                .as_millis() as u64,
            last_ping_age_ms: self
                .last_ping_mono
                .map(|t| now_mono.saturating_duration_since(t).as_millis() as u64),
            last_telemetry_age_ms: self
                .last_telemetry_mono
                .map(|t| now_mono.saturating_duration_since(t).as_millis() as u64),
            ping_count: self.ping_count,
            telemetry_count: self.telemetry_count,
            last_ping_rtt_ms: self.last_ping_rtt_ms,
            consecutive_ping_failures: self.consecutive_ping_failures,
            last_ping_error_kind: self.last_ping_error_kind,
            last_telemetry_lock_wait_ms: self.last_telemetry_lock_wait_ms,
            last_telemetry_rtt_ms: self.last_telemetry_rtt_ms,
            last_telemetry_status: self.last_telemetry_status,
            consecutive_telemetry_failures: self.consecutive_telemetry_failures,
            last_telemetry_error_kind: self.last_telemetry_error_kind,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WorkerLivenessView {
    pub(crate) last_seen_age_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_ping_age_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_telemetry_age_ms: Option<u64>,
    pub(crate) ping_count: u64,
    pub(crate) telemetry_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_ping_rtt_ms: Option<u64>,
    pub(crate) consecutive_ping_failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_ping_error_kind: Option<WorkerIpcErrorKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_telemetry_lock_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_telemetry_rtt_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_telemetry_status: Option<u16>,
    pub(crate) consecutive_telemetry_failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_telemetry_error_kind: Option<WorkerIpcErrorKind>,
}

pub(crate) struct TempFileGuard(pub(crate) Option<PathBuf>);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(ref p) = self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

#[derive(Clone)]
pub(crate) struct CachedManifestEntry {
    pub(crate) manifest_mtime: Option<SystemTime>,
    pub(crate) exe_mtime: Option<SystemTime>,
    pub(crate) exe_len: u64,
    pub(crate) result: Result<(WorkerManifest, PathBuf), (Option<WorkerManifest>, String)>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DiscoveredPluginView {
    pub(crate) game_code: String,
    pub(crate) display_name: String,
    pub(crate) app_id: u32,
    pub(crate) ticket_identity: String,
    pub(crate) market_app_id: Option<u32>,
    pub(crate) readonly_probe: bool,
    pub(crate) executable: String,
    pub(crate) sha256: String,
    pub(crate) sha256_short: String,
    pub(crate) verified: bool,
    pub(crate) verify_error: Option<String>,
    pub(crate) loaded: bool,
    pub(crate) alive: bool,
    pub(crate) pid: Option<u32>,
    pub(crate) instance_id: Option<String>,
    pub(crate) assigned_account_count: usize,
    pub(crate) running_account_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) liveness: Option<WorkerLivenessView>,
}

#[derive(Default)]
pub(crate) struct WorkerBridgePool {
    /// `upstream_url -> (bridge, set of steam_ids currently holding this upstream)`
    bridges: BTreeMap<String, (LocalProxyBridge, BTreeSet<String>)>,
    /// `steam_id -> currently leased upstream_url`
    account_upstream: BTreeMap<String, String>,
}

impl WorkerBridgePool {
    pub(crate) fn release_account(&mut self, steam_id: &str) {
        if let Some(old_url) = self.account_upstream.remove(steam_id) {
            let empty = if let Some((_, holders)) = self.bridges.get_mut(&old_url) {
                holders.remove(steam_id);
                holders.is_empty()
            } else {
                false
            };
            if empty {
                // Dropping `LocalProxyBridge` immediately shuts down its listener and invalidates
                // retired credentials so rotated leases cannot linger or evict live accounts.
                self.bridges.remove(&old_url);
            }
        }
    }

    pub(crate) async fn lease_for_account(
        &mut self,
        steam_id: &str,
        upstream_url: &str,
    ) -> Result<(u16, String, String), String> {
        if self.account_upstream.get(steam_id).map(String::as_str) != Some(upstream_url) {
            self.release_account(steam_id);
        }
        if !self.bridges.contains_key(upstream_url) {
            let spec = ProxySpec::ProxyUrl {
                url: upstream_url.to_string(),
            };
            let br = LocalProxyBridge::start_backend_only(&spec)
                .await
                .map_err(|e| format!("worker proxy bridge failed: {e}"))?;
            self.bridges
                .insert(upstream_url.to_string(), (br, BTreeSet::new()));
        }
        let (br, holders) = self
            .bridges
            .get_mut(upstream_url)
            .expect("bridge inserted above");
        holders.insert(steam_id.to_string());
        self.account_upstream
            .insert(steam_id.to_string(), upstream_url.to_string());
        let lp = br.local_proxy();
        Ok((br.port(), lp.username.clone(), lp.password.clone()))
    }

    pub(crate) fn retain_accounts(&mut self, active_steam_ids: &BTreeSet<String>) {
        let stale: Vec<String> = self
            .account_upstream
            .keys()
            .filter(|sid| !active_steam_ids.contains(*sid))
            .cloned()
            .collect();
        for sid in stale {
            self.release_account(&sid);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.account_upstream.clear();
        self.bridges.clear();
    }
}

pub(crate) struct CoreState {
    pub(crate) port: u16,
    pub(crate) ipc_port: u16,
    pub(crate) enable_live_session: bool,
    pub(crate) enable_live_gameplay: bool,
    pub(crate) enable_live_market: bool,
    pub(crate) allow_host_tun: bool,
    pub(crate) allow_free_license_claim: bool,
    pub(crate) synthetic_gate_mode: bool,
    pub(crate) price_currency: i64,
    pub(crate) control_token: String,
    pub(crate) public_dir_canon: PathBuf,
    pub(crate) plugins_dir: PathBuf,
    pub(crate) stage_dir: PathBuf,
    pub(crate) plugin_runtime_root: PathBuf,
    pub(crate) data_dir: Option<PathBuf>,
    pub(crate) lease_ttl_ms: u64,
    pub(crate) next_instance_seq: AtomicU64,
    pub(crate) broker: SharedSteamBroker,
    pub(crate) _bindings_guard: TempFileGuard,
    pub(crate) _admin_session_guard: TempFileGuard,
    pub(crate) gate: Arc<SteamCommunityGate>,
    pub(crate) panel: Option<Arc<WebPanelState>>,
    pub(crate) accounts: RwLock<Vec<AssignedAccountInfo>>,
    pub(crate) private_creds: RwLock<BTreeMap<String, PrivateAccountCred>>,
    pub(crate) plugin_subsets: RwLock<BTreeMap<String, BTreeSet<String>>>,
    pub(crate) subsets_io_lock: Mutex<()>,
    pub(crate) runtime_secrets_lock: Mutex<()>,
    pub(crate) cm_connect_locks: Mutex<BTreeMap<String, Arc<AsyncMutex<()>>>>,
    pub(crate) cm_bridges: AsyncMutex<BTreeMap<String, (String, LocalProxyBridge)>>,
    pub(crate) active_cm_routes: RwLock<BTreeMap<String, ActiveCmRoute>>,
    /// Core-side durable presence registry outside physical CM sessions:
    /// `steam_id -> ((worker_id, app_id) -> identity)`.
    pub(crate) desired_presence: RwLock<BTreeMap<String, BTreeMap<(String, u32), String>>>,
    /// Tracks owner, broker process epoch, and network revision for each issued ticket lease:
    /// `(steam_id, lease) -> TicketLeaseRecord`.
    pub(crate) ticket_revisions: Mutex<BTreeMap<(String, String), TicketLeaseRecord>>,
    pub(crate) worker_bridges: AsyncMutex<WorkerBridgePool>,
    pub(crate) worker_tokens: RwLock<BTreeMap<String, WorkerCap>>,
    pub(crate) workers: RwLock<BTreeMap<String, WorkerSummaryView>>,
    pub(crate) worker_liveness: RwLock<BTreeMap<String, WorkerLivenessRecord>>,
    /// Serializes `sync_workers_to_panel_snapshot` build+publish so releasing `workers` read lock
    /// before `set_external_pool_snapshot` can never publish an older `running=true` snapshot over
    /// a newer `running=false` unload/self-release snapshot. Never acquired while holding
    /// `managed_plugins`, `worker_tokens`, `workers`, or `worker_liveness`.
    pub(crate) panel_sync_lock: Mutex<()>,
    pub(crate) active_worker_code: RwLock<String>,
    pub(crate) managed_plugins: Mutex<BTreeMap<String, ManagedPluginProcess>>,
    pub(crate) plugin_locks: Mutex<BTreeMap<String, Arc<AsyncMutex<()>>>>,
    pub(crate) manifest_cache: Mutex<BTreeMap<PathBuf, CachedManifestEntry>>,
    pub(crate) price_snapshot: RwLock<Option<PriceSnapshotResponse>>,
    pub(crate) proxy_leases: RwLock<BTreeMap<String, ProxyLeaseResponse>>,
    pub(crate) dko_oracle: crate::dko_oracle::DkoSimOracle,
    pub(crate) dko_trade_orders: Mutex<Vec<platform_ipc::DkoTradeOrder>>,
    pub(crate) dko_runtime_dir: Mutex<Option<PathBuf>>,
    /// When set via `--standalone-game <code>`, locks the core to a single game:
    /// auto-loads it on startup and rejects hot-plug load/unload/restart/switch API calls.
    pub(crate) standalone_game: Option<String>,
}

impl CoreState {
    pub(crate) fn now_ms() -> i64 {
        Utc::now().timestamp_millis()
    }

    /// Drops any `worker_bridges` lease holders that are no longer assigned to any loaded plugin.
    pub(crate) async fn prune_unassigned_worker_bridges(&self) {
        let loaded_specs: Vec<(String, bool)> = {
            let managed = self.managed_plugins.lock().unwrap();
            managed
                .iter()
                .map(|(gc, mp)| (gc.clone(), mp.manifest.readonly_probe))
                .collect()
        };
        let mut active_sids = BTreeSet::new();
        for (gc, ro) in loaded_specs {
            for acc in self.accounts_for_plugin(&gc, ro) {
                active_sids.insert(acc.steam_id);
            }
        }
        self.worker_bridges.lock().await.retain_accounts(&active_sids);
    }

    pub(crate) fn plugin_lock_for(&self, game_code: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.plugin_locks.lock().unwrap();
        map.entry(game_code.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub(crate) fn seed_demo_accounts(count: usize) -> Vec<AssignedAccountInfo> {
        let exits = [
            ("198.51.100.11", "🇭🇰 香港A03 | IEPL"),
            ("198.51.100.22", "🇯🇵 Japan 02"),
            ("198.51.100.33", "🇸🇬 新加坡A01 | IEPL | x2"),
            ("198.51.100.44", "🇺🇸 United States 01"),
        ];
        (0..count.max(1))
            .map(|i| {
                let (ip, label) = exits[i % exits.len()];
                let sid = format!("76561198000000{:03}", i + 1);
                AssignedAccountInfo {
                    profile: format!("m-{sid}"),
                    steam_id: sid,
                    account: format!("plat_acct_{:02}", i + 1),
                    proxy_exit_ip: ip.to_string(),
                    proxy_label: label.to_string(),
                    local_proxy_port: 49100 + (i as u16 % exits.len() as u16),
                    enabled: true,
                }
            })
            .collect()
    }

    pub(crate) fn load_dpapi_pool_blocking(
        data_dir: &Path,
        only_steam_ids: Option<&BTreeSet<String>>,
        enable_live_session: bool,
        enable_pool_runtime: bool,
        allow_host_tun: bool,
    ) -> Result<(Vec<AssignedAccountInfo>, BTreeMap<String, PrivateAccountCred>), String> {
        if enable_live_session && !allow_host_tun && !enable_pool_runtime {
            return Err(
                "--enable-live-session requires either --enable-pool-runtime (resident proxy pool) or --allow-host-tun (fail-closed)"
                    .into(),
            );
        }
        let acct_path = data_dir.join("accounts.dpapi.json");
        if !acct_path.exists() {
            eprintln!(
                "[steam-core] {} not found; starting with 0 bound accounts (import via Admin UI)",
                acct_path.display()
            );
            return Ok((Vec::new(), BTreeMap::new()));
        }
        reject_redirected_path(&acct_path)
            .map_err(|e| format!("unsafe accounts path {}: {e}", acct_path.display()))?;
        restrict_path_to_current_user(&acct_path).map_err(|e| {
            format!(
                "failed to enforce owner-only ACL on {}: {e}",
                acct_path.display()
            )
        })?;
        let outer_raw = std::fs::read_to_string(&acct_path)
            .map_err(|e| format!("failed to read {}: {e}", acct_path.display()))?;
        let outer: Value = serde_json::from_str(&outer_raw)
            .map_err(|e| format!("invalid {}: {e}", acct_path.display()))?;
        let enc_b64 = outer
            .get("encrypted")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("missing 'encrypted' field in {}", acct_path.display()))?;
        let doc: DpapiAccountsDoc = dpapi::dpapi_unprotect_json(enc_b64)
            .map_err(|e| format!("failed to decrypt {}: {e}", acct_path.display()))?;

        // Fail-closed: if account-network.dpapi.json exists, ACL + decryption/parse MUST succeed.
        let net_file = data_dir.join(ACCOUNT_NETWORK_FILE);
        let net_opt = if net_file.exists() {
            reject_redirected_path(&net_file)
                .map_err(|e| format!("unsafe account-network path {}: {e}", net_file.display()))?;
            restrict_path_to_current_user(&net_file).map_err(|e| {
                format!(
                    "failed to enforce owner-only ACL on {}: {e}",
                    net_file.display()
                )
            })?;
            let loaded = AccountNetworkStore::new(data_dir)
                .load()
                .map_err(|e| format!("failed to load {}: {e}", net_file.display()))?;
            Some(loaded)
        } else {
            None
        };

        let mut assigned = Vec::new();
        let mut creds = BTreeMap::new();

        for (sid_key, entry) in doc.accounts {
            let sid = if entry.steam_id.is_empty() {
                sid_key
            } else {
                entry.steam_id
            };
            if entry.disabled {
                continue;
            }
            if let Some(filter) = only_steam_ids {
                if !filter.contains(&sid) {
                    continue;
                }
            }

            let binding_opt = net_opt.as_ref().and_then(|net| net.bindings.get(&sid));
            if binding_opt.is_some_and(|b| !b.enabled) {
                continue;
            }
            let proxy_opt = net_opt.as_ref().and_then(|net| {
                let pid = binding_opt?.proxy_id.as_deref()?;
                net.find_proxy(pid)
            });

            let (proxy_label, proxy_exit_ip, local_proxy_port) = if allow_host_tun {
                // Honest reporting: when running in explicit host-TUN mode, report actual routing.
                let label = proxy_opt
                    .map(|p| format!("宿主TUN(参考节点:{})", p.label))
                    .unwrap_or_else(|| "宿主机 TUN 固定出口".into());
                (label, "host-tun".to_string(), 0)
            } else {
                match proxy_opt {
                    Some(proxy) => (
                        proxy.label.clone(),
                        proxy.exit_ip().unwrap_or("direct").to_string(),
                        proxy.port,
                    ),
                    None => {
                        return Err(format!(
                            "account {sid} has no proxy binding in {} and --allow-host-tun is false (fail-closed)",
                            ACCOUNT_NETWORK_FILE
                        ));
                    }
                }
            };

            assigned.push(AssignedAccountInfo {
                profile: entry.profile,
                steam_id: sid.clone(),
                account: entry.account.clone(),
                proxy_exit_ip,
                proxy_label,
                local_proxy_port,
                enabled: true,
            });
            if let Some(rt) = entry.refresh_token.filter(|s| !s.is_empty()) {
                let ep = entry
                    .cm_endpoint
                    .as_deref()
                    .map(str::trim)
                    .map(str::to_ascii_lowercase)
                    .filter(|s| is_valid_cm_endpoint(s))
                    .unwrap_or_default();
                let persisted_rev = binding_opt.map(|b| b.revision).unwrap_or(0);
                creds.insert(
                    sid,
                    PrivateAccountCred {
                        account: entry.account,
                        refresh_token: rt,
                        cm_endpoint: ep,
                        network_profile: None,
                        network_revision: persisted_rev,
                    },
                );
            }
        }
        assigned.sort_by(|a, b| a.steam_id.cmp(&b.steam_id));
        Ok((assigned, creds))
    }

    /// Fail-closed subset loader: if `plugin-subsets.json` exists and fails read/parse, abort startup
    /// rather than silently widening worker account scope!
    pub(crate) fn load_persisted_subsets(
        data_dir: &Path,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, String> {
        let p = data_dir.join("plugin-subsets.json");
        match std::fs::symlink_metadata(&p) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
            Err(e) => return Err(format!("failed to stat {}: {e}", p.display())),
            Ok(_) => {}
        }
        reject_redirected_path(&p)
            .map_err(|e| format!("unsafe plugin-subsets path {}: {e}", p.display()))?;
        restrict_path_to_current_user(&p)
            .map_err(|e| format!("failed to enforce ACL on {}: {e}", p.display()))?;
        let raw = std::fs::read_to_string(&p)
            .map_err(|e| format!("failed to read {}: {e}", p.display()))?;
        serde_json::from_str(&raw).map_err(|e| format!("invalid {}: {e}", p.display()))
    }

    /// Atomically serializes `read -> modify -> persist -> memory publish` of `plugin-subsets.json`
    /// under the single global `subsets_io_lock` so concurrent updates across different games can
    /// NEVER overwrite each other on disk or diverge between disk and memory.
    pub(crate) fn update_and_persist_plugin_subset_blocking(
        &self,
        game_code: String,
        new_set: BTreeSet<String>,
    ) -> Result<(), String> {
        let _io_guard = self.subsets_io_lock.lock().unwrap();
        let mut candidate_map = self.plugin_subsets.read().unwrap().clone();
        candidate_map.insert(game_code, new_set);

        if let Some(ref data_dir) = self.data_dir {
            let path = data_dir.join("plugin-subsets.json");
            if path.exists() {
                reject_redirected_path(&path)
                    .map_err(|e| format!("unsafe plugin-subsets path {}: {e}", path.display()))?;
            }
            let suffix = random_hex_256();
            let tmp = data_dir.join(format!(
                "plugin-subsets-{}-{}.tmp",
                std::process::id(),
                &suffix[..12]
            ));
            let bytes = serde_json::to_vec_pretty(&candidate_map).map_err(|e| e.to_string())?;
            create_owner_only_file(&tmp, &bytes).map_err(|e| e.to_string())?;
            // Verify/enforce owner-only ACL on the staged temp file BEFORE replacing the target
            // so ZERO fallible operations exist between atomic rename and in-memory publish.
            if let Err(e) = restrict_path_to_current_user(&tmp) {
                let _ = std::fs::remove_file(&tmp);
                return Err(e.to_string());
            }
            std::fs::rename(&tmp, &path).map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                e.to_string()
            })?;
        }

        *self.plugin_subsets.write().unwrap() = candidate_map;
        Ok(())
    }

    pub(crate) fn verify_control(&self, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
        let got = headers
            .get("x-control-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !ct_eq_str(got, &self.control_token) {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({ "ok": false, "error": "INVALID_OR_MISSING_CONTROL_TOKEN" })),
            ));
        }
        Ok(())
    }

    pub(crate) fn verify_worker_cap(
        &self,
        headers: &HeaderMap,
        worker_id: &str,
    ) -> Result<WorkerCap, (StatusCode, Json<Value>)> {
        let got = headers
            .get("x-hub-worker-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let map = self.worker_tokens.read().unwrap();
        let Some(cap) = map.get(worker_id) else {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "UNKNOWN_WORKER_ID" })),
            ));
        };
        if !ct_eq_str(got, &cap.token) {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "INVALID_WORKER_TOKEN" })),
            ));
        }
        Ok(cap.clone())
    }

    pub(crate) fn is_worker_still_authorized(&self, worker_id: &str, steam_id: &str) -> bool {
        let Some(cap) = self.worker_tokens.read().unwrap().get(worker_id).cloned() else {
            return false;
        };
        self.accounts_for_plugin(&cap.game_code, cap.readonly_probe)
            .iter()
            .any(|a| a.steam_id == steam_id)
    }

    pub(crate) fn is_worker_marked_dead(&self, worker_id: &str) -> bool {
        self.workers
            .read()
            .unwrap()
            .get(worker_id)
            .is_some_and(|w| !w.alive)
    }

    pub(crate) fn record_desired_presence(
        &self,
        worker_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
    ) {
        let mut map = self.desired_presence.write().unwrap();
        map.entry(steam_id.to_string())
            .or_default()
            .insert((worker_id.to_string(), app_id), identity.to_string());
    }

    pub(crate) fn remove_desired_presence_for_worker(&self, worker_id: &str) {
        let mut map = self.desired_presence.write().unwrap();
        map.retain(|_, leases| {
            leases.retain(|(wid, _), _| wid != worker_id);
            !leases.is_empty()
        });
        let mut trevs = self.ticket_revisions.lock().unwrap();
        trevs.retain(|_, rec| rec.worker_id != worker_id);
    }

    pub(crate) fn has_desired_presence(&self, worker_id: &str, steam_id: &str, app_id: u32) -> bool {
        self.desired_presence
            .read()
            .unwrap()
            .get(steam_id)
            .is_some_and(|leases| leases.contains_key(&(worker_id.to_string(), app_id)))
    }

    pub(crate) fn remove_desired_presence_for_worker_account(
        &self,
        worker_id: &str,
        steam_id: &str,
        app_id: u32,
    ) {
        let mut map = self.desired_presence.write().unwrap();
        if let Some(leases) = map.get_mut(steam_id) {
            leases.remove(&(worker_id.to_string(), app_id));
            if leases.is_empty() {
                map.remove(steam_id);
            }
        }
    }

    pub(crate) fn active_network_revision(&self, steam_id: &str) -> i64 {
        if let Some(route) = self.active_cm_routes.read().unwrap().get(steam_id) {
            return route.network_revision;
        }
        self.private_creds
            .read()
            .unwrap()
            .get(steam_id)
            .map(|c| c.network_revision)
            .unwrap_or(0)
    }

    pub(crate) fn record_ticket_revision(
        &self,
        worker_id: &str,
        steam_id: &str,
        lease: &str,
        broker_process_epoch: u64,
        revision: i64,
    ) {
        const MAX_TRACKED_TICKET_RECORDS: usize = 16_384;
        let mut map = self.ticket_revisions.lock().unwrap();
        if map.len() >= MAX_TRACKED_TICKET_RECORDS {
            map.retain(|_, rec| !rec.released);
        }
        map.insert(
            (steam_id.to_string(), lease.to_string()),
            TicketLeaseRecord {
                worker_id: worker_id.to_string(),
                broker_process_epoch,
                network_revision: revision,
                released: false,
            },
        );
    }

    pub(crate) fn lookup_ticket_record(
        &self,
        steam_id: &str,
        lease: &str,
    ) -> Option<TicketLeaseRecord> {
        self.ticket_revisions
            .lock()
            .unwrap()
            .get(&(steam_id.to_string(), lease.to_string()))
            .cloned()
    }

    pub(crate) fn mark_ticket_released(&self, worker_id: &str, steam_id: &str, lease: &str) {
        let mut map = self.ticket_revisions.lock().unwrap();
        if let Some(rec) = map.get_mut(&(steam_id.to_string(), lease.to_string())) {
            if rec.worker_id == worker_id {
                rec.released = true;
            }
        }
    }

    pub(crate) fn authorize_worker_account(
        &self,
        headers: &HeaderMap,
        worker_id: &str,
        steam_id: &str,
    ) -> Result<(WorkerCap, AssignedAccountInfo), (StatusCode, Json<Value>)> {
        let cap = self.verify_worker_cap(headers, worker_id)?;
        let allowed = self.accounts_for_plugin(&cap.game_code, cap.readonly_probe);
        let Some(acc) = allowed.into_iter().find(|a| a.steam_id == steam_id) else {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "ACCOUNT_OUT_OF_SCOPE" })),
            ));
        };
        Ok((cap, acc))
    }

    /// Pure in-memory account subset selection (ZERO disk / DPAPI I/O; safe on Tokio async threads).
    pub(crate) fn accounts_for_plugin(
        &self,
        game_code: &str,
        readonly_probe: bool,
    ) -> Vec<AssignedAccountInfo> {
        let all = self.accounts.read().unwrap().clone();
        if let Some(subset) = self.plugin_subsets.read().unwrap().get(game_code) {
            all.into_iter()
                .filter(|a| a.enabled && subset.contains(&a.steam_id))
                .collect()
        } else if readonly_probe {
            all.into_iter().filter(|a| a.enabled).take(4).collect()
        } else {
            all.into_iter().filter(|a| a.enabled).collect()
        }
    }

    /// Resolves a secret-suffixed isolated runtime directory outside `<data_dir>` so sibling
    /// plugins cannot enumerate or guess each other's gameplay ledger path, and `<data_dir>`
    /// path is never disclosed to sandboxed workers.
    fn resolve_or_create_plugin_runtime_dir_blocking(
        &self,
        plugin_runtime_root: &Path,
        data_dir: &Path,
        game_code: &str,
    ) -> Result<PathBuf, String> {
        // P1-1 fail-closed upgrade guard: never silently abandon a populated legacy runtime ledger.
        let legacy_dir = data_dir.join("plugin-runtime").join(game_code);
        if legacy_dir.is_dir() {
            let has_entries = std::fs::read_dir(&legacy_dir)
                .map(|mut rd| rd.next().is_some())
                .unwrap_or(true);
            if has_entries {
                return Err(format!(
                    "legacy plugin runtime dir {} is non-empty; migrate or archive it before launching isolated runtime dir (fail-closed)",
                    legacy_dir.display()
                ));
            }
        }

        // P1-2: serialize map updates & atomically replace via temp file (never remove before write).
        let secret = {
            let _guard = self.runtime_secrets_lock.lock().unwrap();
            let map_path = data_dir.join("plugin-runtime-secrets.json");
            let mut secret_map: BTreeMap<String, String> = if map_path.exists() {
                reject_redirected_path(&map_path)
                    .map_err(|e| format!("redirected plugin-runtime-secrets.json: {e}"))?;
                restrict_path_to_current_user(&map_path)
                    .map_err(|e| format!("enforce ACL on plugin-runtime-secrets.json: {e}"))?;
                let raw = std::fs::read_to_string(&map_path)
                    .map_err(|e| format!("read plugin-runtime-secrets.json failed: {e}"))?;
                serde_json::from_str(&raw)
                    .map_err(|e| format!("parse plugin-runtime-secrets.json failed: {e}"))?
            } else {
                BTreeMap::new()
            };

            if let Some(existing) = secret_map.get(game_code) {
                if existing.len() != 64 || !existing.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(format!("corrupted runtime secret for plugin '{game_code}'"));
                }
                existing.clone()
            } else {
                let fresh = random_hex_256();
                secret_map.insert(game_code.to_string(), fresh.clone());
                let bytes = serde_json::to_vec_pretty(&secret_map)
                    .map_err(|e| format!("serialize plugin-runtime-secrets.json failed: {e}"))?;
                let tmp_path = data_dir.join(format!(
                    "plugin-runtime-secrets.json.tmp-{}-{}",
                    std::process::id(),
                    &random_hex_256()[..12]
                ));
                create_owner_only_file(&tmp_path, &bytes)
                    .map_err(|e| format!("write temp plugin-runtime-secrets.json failed: {e}"))?;
                if let Err(e) = std::fs::rename(&tmp_path, &map_path) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(format!("atomic replace plugin-runtime-secrets.json failed: {e}"));
                }
                restrict_path_to_current_user(&map_path)
                    .map_err(|e| format!("enforce ACL on plugin-runtime-secrets.json: {e}"))?;
                fresh
            }
        };

        std::fs::create_dir_all(plugin_runtime_root)
            .map_err(|e| format!("create plugin_runtime_root failed: {e}"))?;
        reject_redirected_path(plugin_runtime_root)
            .map_err(|e| format!("redirected plugin_runtime_root: {e}"))?;
        set_plugin_runtime_parent_acl(plugin_runtime_root)
            .map_err(|e| format!("set plugin_runtime_root ACL failed: {e}"))?;

        let rt_dir = plugin_runtime_root.join(format!("{game_code}-{secret}"));
        std::fs::create_dir_all(&rt_dir)
            .map_err(|e| format!("create worker runtime dir failed: {e}"))?;
        reject_redirected_tree(&rt_dir)
            .map_err(|e| format!("redirected worker runtime tree: {e}"))?;
        set_worker_runtime_dir_acl(&rt_dir)
            .map_err(|e| format!("set worker runtime dir ACL failed: {e}"))?;
        Ok(rt_dir)
    }

    pub(crate) fn build_broker_proxy_profile(
        steam_id: &str,
        revision: i64,
        local_proxy: &a3_proxy::AccountLocalProxy,
        clash_fp: Option<&str>,
    ) -> Value {
        let mut seed_hasher = Sha256::new();
        seed_hasher.update(b"steamhub-machine-seed-v1:");
        seed_hasher.update(steam_id.as_bytes());
        let machine_seed = hex::encode(seed_hasher.finalize());

        let mut pid_hasher = Sha256::new();
        pid_hasher.update(b"steamhub-profile-id-v1:");
        pid_hasher.update(steam_id.as_bytes());
        let mut b = [0u8; 16];
        b.copy_from_slice(&pid_hasher.finalize()[..16]);
        b[6] = (b[6] & 0x0f) | 0x40;
        b[8] = (b[8] & 0x3f) | 0x80;
        let profile_id = format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
        );
        let device_name = format!("SH-{}", &machine_seed[..12]);
        let mut profile = json!({
            "steamId": steam_id,
            "profileId": profile_id,
            "revision": revision.max(1),
            "steamDeviceName": device_name,
            "machineSeed": machine_seed,
            "mode": "proxy",
            "proxy": local_proxy,
        });
        if let Some(fp) = clash_fp.filter(|s| !s.is_empty()) {
            profile["clashFingerprint"] = json!(fp);
        }
        profile
    }

    /// Reconciles `queued` items in `hub-market-queue.sqlite` against per-account
    /// `ledger.sqlite` readback so items already listed/sold/archived by `marketBatch`
    /// transition out of `queued` cleanly (O(1) no-op when queue has 0 pending items).
    pub(crate) fn reconcile_hub_market_queue_from_ledgers(&self) -> usize {
        let Some(ref panel) = self.panel else {
            return 0;
        };
        let queued = self.gate.list_queued_items();
        if queued.is_empty() {
            return 0;
        }
        let mut by_steam_id: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        for item in queued {
            by_steam_id
                .entry(item.steam_id)
                .or_default()
                .push((item.key, item.asset_id));
        }
        let mut updates: Vec<(String, platform_gate::MarketItemState, Option<String>, String)> =
            Vec::new();
        let orch = panel.orchestrator();
        for (steam_id, pairs) in by_steam_id {
            let asset_ids: Vec<String> = pairs.iter().map(|(_, a)| a.clone()).collect();
            let Ok(statuses) = orch.lookup_exported_asset_statuses_batch(&steam_id, &asset_ids)
            else {
                continue;
            };
            if statuses.is_empty() {
                continue;
            }
            let status_map: BTreeMap<String, (String, Option<String>)> = statuses
                .into_iter()
                .map(|(aid, st, hash)| (aid, (st, hash)))
                .collect();
            for (key, asset_id) in pairs {
                let Some((listing_status, hash_opt)) = status_map.get(&asset_id) else {
                    continue;
                };
                let target_state = match listing_status.as_str() {
                    "verified_active" | "verified_sold" => {
                        Some(platform_gate::MarketItemState::Listed)
                    }
                    "unresolved_expired" | "cancelled" | "reconciled_absent" | "export_failed" => {
                        Some(platform_gate::MarketItemState::CancelledUnlisted)
                    }
                    _ => None,
                };
                if let Some(target) = target_state {
                    updates.push((
                        key,
                        target,
                        hash_opt.clone(),
                        format!("reconciled_from_account_ledger:{listing_status}"),
                    ));
                }
            }
        }
        if updates.is_empty() {
            return 0;
        }
        self.gate
            .sync_queued_items_from_ledger(&updates, Self::now_ms())
            .unwrap_or(0)
    }

    /// Projects live sandbox worker heartbeats into `WebPanelState`'s `PoolRunSnapshot`
    /// so the native TBH/A3 monitor table, 4 KPI cards, inspector, and `/api/state-stream`
    /// render real-time sandboxed game worker status with zero drift.
    pub(crate) fn sync_workers_to_panel_snapshot(&self) {
        let Some(ref panel) = self.panel else {
            return;
        };
        let _sync_guard = self.panel_sync_lock.lock().unwrap();
        let all_accounts = self.accounts.read().unwrap().clone();
        let active_code = self.active_worker_code.read().unwrap().clone();
        // Enforce strict lock ordering (`managed_plugins` never acquired while holding `workers`):
        // snapshot `game_code -> started_at_ms` first, drop `managed_plugins`, then read `workers`.
        let plugin_started_at: BTreeMap<String, i64> = self
            .managed_plugins
            .lock()
            .unwrap()
            .iter()
            .map(|(k, mp)| (k.clone(), mp.started_at_ms))
            .collect();
        let workers = self.workers.read().unwrap();

        let target_worker = workers
            .values()
            .find(|w| w.alive && !active_code.is_empty() && w.game_code == active_code)
            .or_else(|| workers.values().find(|w| w.alive && !w.readonly_probe))
            .or_else(|| workers.values().find(|w| w.alive));

        let started_at_ms = target_worker
            .and_then(|w| plugin_started_at.get(&w.game_code).copied());

        let now = Self::now_ms();
        let mut acct_map: BTreeMap<String, AccountRuntimeStatus> = BTreeMap::new();
        let mut completed = 0usize;
        let mut blocked = 0usize;
        let mut failed = 0usize;
        let running = target_worker.is_some();

        for acc in &all_accounts {
            let report = target_worker.and_then(|w| w.accounts.get(&acc.steam_id));
            let (state_str, blocked_reason, error_msg, cycles, clash_label) = match report {
                Some(r) => {
                    let st = if r.blocked_reason.is_some() {
                        blocked += 1;
                        "blocked".to_string()
                    } else if r.last_error.is_some() || r.status == "error" {
                        failed += 1;
                        "failed".to_string()
                    } else if r.status == "running" {
                        if r.cycle_count > 0 {
                            completed += 1;
                        }
                        "running".to_string()
                    } else {
                        r.status.clone()
                    };
                    (
                        st,
                        r.blocked_reason.clone(),
                        r.last_error.clone(),
                        r.cycle_count.min(u32::MAX as u64) as u32,
                        r.proxy_label
                            .clone()
                            .filter(|s| !s.is_empty())
                            .or_else(|| (!acc.proxy_label.is_empty()).then_some(acc.proxy_label.clone())),
                    )
                }
                None => (
                    if acc.enabled { "idle".into() } else { "disabled".into() },
                    None,
                    None,
                    0,
                    (!acc.proxy_label.is_empty()).then_some(acc.proxy_label.clone()),
                ),
            };
            acct_map.insert(
                acc.profile.clone(),
                AccountRuntimeStatus {
                    profile: acc.profile.clone(),
                    steam_id: Some(acc.steam_id.clone()),
                    state: state_str,
                    proxy_route: (!acc.proxy_exit_ip.is_empty()).then_some(acc.proxy_exit_ip.clone()),
                    clash_node_label: clash_label,
                    logout_status: None,
                    blocked_reason,
                    disconnect_reason: None,
                    engine: None,
                    session_cycles_completed: cycles,
                    error: error_msg,
                    updated_at_ms: now,
                },
            );
        }
        // Release `workers` read lock BEFORE publishing to external panel snapshot write lock.
        drop(workers);

        let snap = PoolRunSnapshot {
            batch_id: 1,
            running,
            mode: if self.enable_live_gameplay {
                "live-gameplay".into()
            } else if self.enable_live_session {
                "live-session".into()
            } else {
                "synthetic".into()
            },
            started_at_ms: if running { started_at_ms.or(Some(now)) } else { None },
            finished_at_ms: if running { None } else { Some(now) },
            mihomo_groups: 0,
            shared_broker_active: self.enable_live_session,
            total_accounts: all_accounts.len(),
            completed_accounts: completed,
            blocked_accounts: blocked,
            failed_accounts: failed,
            accounts: acct_map,
        };
        panel.daemon().set_external_pool_snapshot(snap);
    }

    pub(crate) fn cm_connect_lock_for(&self, steam_id: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.cm_connect_locks.lock().unwrap();
        map.entry(steam_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    /// Serializes subset revocation (`release_game`) with `recover_account_presence` and
    /// `internal_acquire_presence` under `cm_connect_lock_for(steam_id)`.
    pub(crate) async fn revoke_worker_account_presence(
        &self,
        worker_id: &str,
        steam_id: &str,
        app_id: u32,
    ) -> Result<Vec<u32>, BrokerError> {
        self.remove_desired_presence_for_worker_account(worker_id, steam_id, app_id);
        let acct_lock = self.cm_connect_lock_for(steam_id);
        let _acct_guard = acct_lock.lock().await;
        self.remove_desired_presence_for_worker_account(worker_id, steam_id, app_id);
        let rev = self.active_network_revision(steam_id);
        self.broker
            .release_game(worker_id, steam_id, app_id, rev)
            .await
    }

    fn is_pre_auth_cm_connect_error(err: &BrokerError) -> bool {
        match err {
            BrokerError::RemoteFailure {
                stage,
                result,
                name,
                ..
            } => {
                if *result == 84
                    || name.to_ascii_lowercase().contains("ratelimit")
                    || name.to_ascii_lowercase().contains("rate limit")
                {
                    return false;
                }
                stage.eq_ignore_ascii_case("connect")
            }
            _ => false,
        }
    }

    pub(crate) async fn ensure_live_cm_connected(self: &Arc<Self>, steam_id: &str) -> Result<i64, String> {
        self.ensure_live_cm_connected_with_deadline(
            steam_id,
            Instant::now() + Duration::from_secs(42),
        )
        .await
    }

    pub(crate) async fn ensure_live_cm_connected_with_deadline(
        self: &Arc<Self>,
        steam_id: &str,
        op_deadline: Instant,
    ) -> Result<i64, String> {
        // Serialize concurrent CM connects per account (e.g. A3 + tbh-probe + recovery supervisor)
        // under the caller's absolute deadline so lock waits cannot push total latency past Worker HTTP timeout.
        let remaining = op_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!(
                "shared CM connect failed for {steam_id}: broker io error: operation deadline exceeded before account lock"
            ));
        }
        let acct_lock = self.cm_connect_lock_for(steam_id);
        let _acct_guard = tokio::time::timeout(remaining, acct_lock.lock())
            .await
            .map_err(|_| {
                format!(
                    "shared CM connect failed for {steam_id}: broker io error: operation deadline exceeded waiting for account lock"
                )
            })?;
        self.ensure_live_cm_connected_locked_with_deadline(steam_id, op_deadline)
            .await
    }

    pub(crate) async fn ensure_live_cm_connected_locked(
        self: &Arc<Self>,
        steam_id: &str,
    ) -> Result<i64, String> {
        self.ensure_live_cm_connected_locked_with_deadline(
            steam_id,
            Instant::now() + Duration::from_secs(42),
        )
        .await
    }

    pub(crate) async fn ensure_live_cm_connected_locked_with_deadline(
        self: &Arc<Self>,
        steam_id: &str,
        op_deadline: Instant,
    ) -> Result<i64, String> {
        const MAX_CM_CANDIDATES: usize = 2;

        if !self.enable_live_session {
            return Ok(self.active_network_revision(steam_id));
        }

        if op_deadline.saturating_duration_since(Instant::now()) < Duration::from_secs(1) {
            return Err(format!(
                "shared CM connect failed for {steam_id}: broker io error: broker request connect operation deadline exceeded"
            ));
        }

        'binding_retry: for binding_attempt in 0..2 {
            let cred = self
                .private_creds
                .read()
                .unwrap()
                .get(steam_id)
                .cloned()
                .ok_or_else(|| format!("missing DPAPI refreshToken for {steam_id}"))?;
            let mut network_profile = cred.network_profile.clone();
            let mut effective_revision = cred.network_revision;
            let mut staged_new_bridge: Option<(String, LocalProxyBridge)> = None;
            let mut attempted_clash_fp: Option<String> = None;
            let mut resolved_upstream_url: Option<String> = None;
            let mut cm_proxy_spec = ProxySpec::Direct;
            let mut proxy_url_changed = false;

            if network_profile.is_none() {
                if let Some(ref panel) = self.panel {
                    if op_deadline.saturating_duration_since(Instant::now()).is_zero() {
                        return Err(format!(
                            "shared CM connect failed for {steam_id}: broker io error: broker request connect operation deadline exceeded"
                        ));
                    }
                    let panel_clone = Arc::clone(panel);
                    let sid = steam_id.to_string();
                    let resolved = tokio::time::timeout_at(
                        tokio::time::Instant::from_std(op_deadline),
                        tokio::task::spawn_blocking(move || {
                            panel_clone
                                .daemon()
                                .resolve_account_proxy_spec_with_fp_and_revision(&sid)
                        }),
                    )
                    .await
                    .map_err(|_| {
                        format!(
                            "shared CM connect failed for {steam_id}: broker io error: broker request connect operation deadline exceeded during route resolution"
                        )
                    })?;
                    if let Ok(Some((spec, _label, _exit_ip, clash_fp, persisted_rev))) = resolved {
                        attempted_clash_fp = clash_fp;
                        cm_proxy_spec = spec.clone();
                        if let ProxySpec::ProxyUrl { ref url } = spec {
                            let rev = persisted_rev.max(1);
                            resolved_upstream_url = Some(url.clone());
                            let (existing_local_proxy, had_different_url) = {
                                let bridges = self.cm_bridges.lock().await;
                                match bridges.get(steam_id) {
                                    Some((u, br)) if u == url => (Some(br.local_proxy()), false),
                                    Some(_) => (None, true),
                                    None => (None, false),
                                }
                            };
                            proxy_url_changed = had_different_url;
                            let local_proxy = if let Some(lp) = existing_local_proxy {
                                lp
                            } else {
                                let bridge_rem = op_deadline.saturating_duration_since(Instant::now());
                                if bridge_rem < Duration::from_secs(1) {
                                    return Err(format!(
                                        "shared CM connect failed for {steam_id}: broker io error: broker request connect operation deadline exceeded"
                                    ));
                                }
                                let bridge = tokio::time::timeout(bridge_rem, LocalProxyBridge::start(&spec))
                                    .await
                                    .map_err(|_| {
                                        format!(
                                            "shared CM connect failed for {steam_id}: broker io error: broker request connect operation deadline exceeded"
                                        )
                                    })?
                                    .map_err(|e| format!("start CM proxy bridge for {steam_id}: {e}"))?;
                                let lp = bridge.local_proxy();
                                staged_new_bridge = Some((url.clone(), bridge));
                                lp
                            };
                            network_profile = Some(Self::build_broker_proxy_profile(
                                steam_id,
                                rev,
                                &local_proxy,
                                attempted_clash_fp.as_deref(),
                            ));
                            effective_revision = rev;
                        }
                    }
                }
            }
            if network_profile.is_none() && !self.allow_host_tun {
                return Err(format!(
                    "refusing live CM connect for {steam_id}: no active resident/validated proxy profile and --allow-host-tun is false"
                ));
            }
            if attempted_clash_fp.is_none() {
                attempted_clash_fp = network_profile
                    .as_ref()
                    .and_then(|v| v.get("clashFingerprint"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }

            // Preserve a healthy connected CM endpoint when (account, revision, proxyFingerprint,
            // localProxyUri, networkMode) and active bridge match, instead of re-ranking and killing it.
            let active_matching_ep = if !proxy_url_changed && staged_new_bridge.is_none() {
                self.broker
                    .connected_endpoint_matching_route(
                        steam_id,
                        &cred.account,
                        network_profile.as_ref(),
                        attempted_clash_fp.as_deref(),
                    )
                    .filter(|ep| is_valid_cm_endpoint(ep))
            } else {
                None
            };

            let mut failed_connect_endpoints: Vec<String> = Vec::new();
            let mut last_err: Option<BrokerError> = None;

            if let Some(ref active_ep) = active_matching_ep {
                let remaining = op_deadline.saturating_duration_since(Instant::now());
                if remaining < Duration::from_secs(1) {
                    last_err = Some(BrokerError::Io(
                        "broker request connect operation deadline exceeded".into(),
                    ));
                } else {
                    let attempt_timeout = remaining.min(Duration::from_secs(20));
                    let started = Instant::now();
                    match self
                        .broker
                        .connect_live_with_route_deadline(
                            steam_id,
                            &cred.account,
                            &cred.refresh_token,
                            active_ep,
                            network_profile.clone(),
                            attempted_clash_fp.as_deref(),
                            attempt_timeout,
                        )
                        .await
                    {
                        Ok((gen_id, reused)) => {
                            match self
                                .finalize_connect_success(
                                    steam_id,
                                    &gen_id,
                                    reused,
                                    active_ep,
                                    started,
                                    effective_revision,
                                    attempted_clash_fp.as_deref(),
                                    resolved_upstream_url.as_deref(),
                                    proxy_url_changed,
                                    &mut staged_new_bridge,
                                    &failed_connect_endpoints,
                                    op_deadline,
                                )
                                .await
                            {
                                ConnectAckDisposition::Accepted(active_rev) => return Ok(active_rev),
                                ConnectAckDisposition::StaleBindingMigrated => {
                                    if binding_attempt == 0
                                        && op_deadline.saturating_duration_since(Instant::now())
                                            >= Duration::from_secs(2)
                                    {
                                        continue 'binding_retry;
                                    }
                                    return Err(format!(
                                        "shared CM connect aborted for {steam_id}: proxy binding migrated mid-connect"
                                    ));
                                }
                                ConnectAckDisposition::DeadlineExceeded => {
                                    return Err(format!(
                                        "shared CM connect aborted for {steam_id}: binding validation exceeded IPC deadline"
                                    ));
                                }
                            }
                        }
                        Err(e) => {
                            if Self::is_pre_auth_cm_connect_error(&e) {
                                failed_connect_endpoints.push(active_ep.clone());
                                last_err = Some(e);
                            } else {
                                last_err = Some(e);
                            }
                        }
                    }
                }
            }

            // Only rank/rotate CM candidates when disconnected, binding/route changed, or active endpoint
            // just failed a pre-auth connect race.
            let should_try_candidates = active_matching_ep.is_none()
                || last_err
                    .as_ref()
                    .is_some_and(Self::is_pre_auth_cm_connect_error);

            if should_try_candidates {
                let dir_rem = op_deadline.saturating_duration_since(Instant::now());
                if dir_rem < Duration::from_secs(3) {
                    last_err = Some(BrokerError::Io(
                        "broker request connect operation deadline exceeded".into(),
                    ));
                } else {
                    let preferred_ep =
                        (!cred.cm_endpoint.is_empty()).then_some(cred.cm_endpoint.as_str());
                    let allow_dir_fetch =
                        matches!(cm_proxy_spec, ProxySpec::ProxyUrl { .. }) || self.allow_host_tun;
                    let candidates = match tokio::time::timeout(
                        dir_rem,
                        resolve_cm_endpoint_candidates(
                            &cm_proxy_spec,
                            preferred_ep,
                            MAX_CM_CANDIDATES + failed_connect_endpoints.len(),
                            allow_dir_fetch,
                        ),
                    )
                    .await
                    {
                        Ok(raw_candidates) => raw_candidates
                            .into_iter()
                            .filter(|ep| !failed_connect_endpoints.contains(ep))
                            .take(MAX_CM_CANDIDATES)
                            .collect::<Vec<String>>(),
                        Err(_) => {
                            last_err = Some(BrokerError::Io(
                                "broker request connect operation deadline exceeded".into(),
                            ));
                            Vec::new()
                        }
                    };

                    for (idx, endpoint) in candidates.iter().enumerate() {
                        let remaining = op_deadline.saturating_duration_since(Instant::now());
                        if remaining < Duration::from_secs(3) {
                            last_err = Some(BrokerError::Io(
                                "broker request connect operation deadline exceeded".into(),
                            ));
                            break;
                        }
                        let has_more = idx + 1 < candidates.len();
                        let attempt_timeout = if has_more {
                            remaining.min(Duration::from_secs(20))
                        } else {
                            remaining.min(Duration::from_secs(22))
                        };
                        let started = Instant::now();
                        match self
                            .broker
                            .connect_live_with_route_deadline(
                                steam_id,
                                &cred.account,
                                &cred.refresh_token,
                                endpoint,
                                network_profile.clone(),
                                attempted_clash_fp.as_deref(),
                                attempt_timeout,
                            )
                            .await
                        {
                            Ok((gen_id, reused)) => {
                                match self
                                    .finalize_connect_success(
                                        steam_id,
                                        &gen_id,
                                        reused,
                                        endpoint,
                                        started,
                                        effective_revision,
                                        attempted_clash_fp.as_deref(),
                                        resolved_upstream_url.as_deref(),
                                        proxy_url_changed,
                                        &mut staged_new_bridge,
                                        &failed_connect_endpoints,
                                        op_deadline,
                                    )
                                    .await
                                {
                                    ConnectAckDisposition::Accepted(active_rev) => {
                                        return Ok(active_rev);
                                    }
                                    ConnectAckDisposition::StaleBindingMigrated => {
                                        if binding_attempt == 0
                                            && op_deadline.saturating_duration_since(Instant::now())
                                                >= Duration::from_secs(2)
                                        {
                                            continue 'binding_retry;
                                        }
                                        return Err(format!(
                                            "shared CM connect aborted for {steam_id}: proxy binding migrated mid-connect"
                                        ));
                                    }
                                    ConnectAckDisposition::DeadlineExceeded => {
                                        return Err(format!(
                                            "shared CM connect aborted for {steam_id}: binding validation exceeded IPC deadline"
                                        ));
                                    }
                                }
                            }
                            Err(e) => {
                                let can_rotate = Self::is_pre_auth_cm_connect_error(&e)
                                    && idx + 1 < candidates.len();
                                if can_rotate {
                                    failed_connect_endpoints.push(endpoint.clone());
                                    eprintln!(
                                        "[steam-core-cm] pre-auth connect failed for {steam_id} on {endpoint} ({e}); rotating to next CM candidate on same proxy"
                                    );
                                    last_err = Some(e);
                                    continue;
                                }
                                last_err = Some(e);
                                break;
                            }
                        }
                    }
                }
            }

            drop(staged_new_bridge);
            let err_detail = last_err
                .as_ref()
                .map(|e| e.to_string())
                .unwrap_or_else(|| "no valid Steam CM endpoints available".to_string());
            // Only suppress proxy failover reporting for genuine local Broker EOF/pipe/stdin
            // faults; dead-proxy connect timeouts (`operation deadline exceeded` / RPC timeout
            // while Broker is still alive) MUST be reported so the proxy router can failover.
            let is_local_broker_io = matches!(last_err, Some(BrokerError::Disconnected))
                || platform_pool::resident_proxy::ResidentProxyRouter::is_local_broker_ipc_error(
                    &err_detail,
                );
            let err_str = format!("shared CM connect failed for {steam_id}: {err_detail}");
            if !is_local_broker_io {
                if let (Some(ref panel), Some(fp)) = (&self.panel, attempted_clash_fp.as_deref()) {
                    // Never synchronously await live failover probes (up to 2x12s) while holding the
                    // per-account lock inside IPC_ACQUIRE_DEADLINE; dispatch deduplicated background
                    // accounting & migration so the IPC handler always returns within budget.
                    self.spawn_transport_failure_report(
                        Arc::clone(panel),
                        steam_id.to_string(),
                        fp.to_string(),
                        err_str.clone(),
                    );
                }
            }
            return Err(err_str);
        }

        Err(format!(
            "shared CM connect aborted for {steam_id}: proxy binding migrated mid-connect"
        ))
    }

    pub(crate) async fn finalize_connect_success(
        &self,
        steam_id: &str,
        gen_id: &str,
        reused: bool,
        endpoint: &str,
        started: Instant,
        effective_revision: i64,
        attempted_clash_fp: Option<&str>,
        resolved_upstream_url: Option<&str>,
        proxy_url_changed: bool,
        staged_new_bridge: &mut Option<(String, LocalProxyBridge)>,
        failed_connect_endpoints: &[String],
        op_deadline: Instant,
    ) -> ConnectAckDisposition {
        if reused {
            // Reused live CM sessions are NEVER killed by post-connect metadata checks; simply
            // record node health when the route did not change.
            if !proxy_url_changed {
                if let (Some(ref panel), Some(fp)) = (&self.panel, attempted_clash_fp) {
                    panel.daemon().record_account_transport_success(steam_id, fp);
                }
            }
        } else if let (Some(ref panel), Some(fp)) = (&self.panel, attempted_clash_fp) {
            let validation = tokio::time::timeout_at(
                tokio::time::Instant::from_std(op_deadline),
                panel.daemon().record_account_connect_success(
                    steam_id,
                    fp,
                    Some(effective_revision),
                ),
            )
            .await;
            let accepted = match validation {
                Ok(Ok(ok)) => ok,
                Ok(Err(_)) => false,
                Err(_elapsed) => {
                    drop(staged_new_bridge.take());
                    return ConnectAckDisposition::DeadlineExceeded;
                }
            };
            if !accepted {
                // Binding migrated away to a strictly newer revision while this fresh connect was
                // in flight: drop staged bridge, clear stale route, and issue a single bounded
                // best-effort `disconnect_generation` (never an infinite reconciler loop).
                drop(staged_new_bridge.take());
                if let Some(old_url) = resolved_upstream_url {
                    let mut bridges = self.cm_bridges.lock().await;
                    if bridges.get(steam_id).is_some_and(|(u, _)| u == old_url) {
                        bridges.remove(steam_id);
                    }
                }
                {
                    let mut routes = self.active_cm_routes.write().unwrap();
                    if routes
                        .get(steam_id)
                        .is_some_and(|r| r.clash_fp.as_deref() == Some(fp))
                    {
                        routes.remove(steam_id);
                    }
                }
                if !gen_id.is_empty() {
                    let broker = self.broker.clone();
                    let sid = steam_id.to_string();
                    let gid = gen_id.to_string();
                    tokio::spawn(async move {
                        let _ = broker
                            .disconnect_generation(&sid, &gid, Duration::from_secs(5))
                            .await;
                    });
                }
                panel.daemon().invalidate_network_cache();
                return ConnectAckDisposition::StaleBindingMigrated;
            }
        }

        if reused {
            drop(staged_new_bridge.take());
            if proxy_url_changed {
                // Evict stale bridge when proxy URL rotated so old exit cannot persist.
                self.cm_bridges.lock().await.remove(steam_id);
                return ConnectAckDisposition::Accepted(self.active_network_revision(steam_id));
            }
        } else {
            if let Some(new_entry) = staged_new_bridge.take() {
                let old_bridge = self
                    .cm_bridges
                    .lock()
                    .await
                    .insert(steam_id.to_string(), new_entry);
                drop(old_bridge);
            }
            let ts = Self::now_ms();
            // Only penalize earlier failed CMs once this same proxy succeeded on a peer CM.
            for bad_ep in failed_connect_endpoints {
                record_cm_endpoint_connect_failure(bad_ep, ts);
            }
            record_cm_endpoint_success(endpoint, started.elapsed().as_millis() as u64);
        }

        // Publish active revision + route metadata for ticket release & diagnostics.
        self.active_cm_routes.write().unwrap().insert(
            steam_id.to_string(),
            ActiveCmRoute {
                network_revision: effective_revision,
                clash_fp: attempted_clash_fp.map(str::to_string),
                upstream_url: resolved_upstream_url.map(str::to_string),
                cm_endpoint: Some(endpoint.to_string()),
            },
        );
        if let Some(c) = self.private_creds.write().unwrap().get_mut(steam_id) {
            c.network_revision = effective_revision;
        }
        ConnectAckDisposition::Accepted(effective_revision)
    }

    pub(crate) fn spawn_transport_failure_report(
        self: &Arc<Self>,
        panel: Arc<WebPanelState>,
        steam_id: String,
        fp: String,
        err_str: String,
    ) {
        let _ = self.spawn_transport_failure_report_inner(panel, steam_id, fp, err_str, None);
    }

    #[cfg(test)]
    pub(crate) fn spawn_transport_failure_report_with_endpoints(
        self: &Arc<Self>,
        panel: Arc<WebPanelState>,
        steam_id: String,
        fp: String,
        err_str: String,
        probe_endpoints: a3_proxy::probe::ProbeEndpoints,
    ) -> Option<tokio::task::JoinHandle<bool>> {
        self.spawn_transport_failure_report_inner(
            panel,
            steam_id,
            fp,
            err_str,
            Some(probe_endpoints),
        )
    }

    fn spawn_transport_failure_report_inner(
        self: &Arc<Self>,
        panel: Arc<WebPanelState>,
        steam_id: String,
        fp: String,
        err_str: String,
        probe_endpoints: Option<a3_proxy::probe::ProbeEndpoints>,
    ) -> Option<tokio::task::JoinHandle<bool>> {
        static IN_FLIGHT: OnceLock<Mutex<HashSet<(usize, String)>>> = OnceLock::new();
        let set = IN_FLIGHT.get_or_init(|| Mutex::new(HashSet::new()));
        // Key by `(panel_ptr, steam_id)` while `panel` Arc is held by the task -> ABA-free per-account dedup.
        let key = (Arc::as_ptr(&panel) as usize, steam_id.clone());
        {
            let mut guard = set.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.insert(key.clone()) {
                return None;
            }
        }
        // Capture per-account connect_success_gen BEFORE spawning while caller still holds `acct_lock`
        // so any subsequent healthy reconnect on the original exit invalidates this stale failure report.
        let expected_success_gen = panel.daemon().account_connect_success_gen(&steam_id);
        struct InFlightGuard {
            set: &'static Mutex<HashSet<(usize, String)>>,
            key: (usize, String),
        }
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                if let Ok(mut guard) = self.set.lock() {
                    guard.remove(&self.key);
                }
            }
        }
        let weak_state = Arc::downgrade(self);
        Some(tokio::spawn(async move {
            let _in_flight = InFlightGuard { set, key };
            let migrated = if let Some(ref ep) = probe_endpoints {
                panel
                    .daemon()
                    .report_account_transport_failure_with_endpoints_and_gen(
                        &steam_id,
                        &fp,
                        &err_str,
                        ep,
                        Some(expected_success_gen),
                    )
                    .await
            } else {
                panel
                    .daemon()
                    .report_account_transport_failure_with_expected_gen(
                        &steam_id,
                        &fp,
                        &err_str,
                        Some(expected_success_gen),
                    )
                    .await
            };
            if migrated {
                if let Some(state) = weak_state.upgrade() {
                    let acct_lock = state.cm_connect_lock_for(&steam_id);
                    let _acct_guard = acct_lock.lock().await;
                    let gen_unchanged = panel.daemon().account_connect_success_gen(&steam_id)
                        == expected_success_gen;
                    let still_old_route = state
                        .active_cm_routes
                        .read()
                        .unwrap()
                        .get(&steam_id)
                        .is_none_or(|r| r.clash_fp.as_deref() == Some(fp.as_str()));
                    if gen_unchanged && still_old_route {
                        state.cm_bridges.lock().await.remove(&steam_id);
                        state.active_cm_routes.write().unwrap().remove(&steam_id);
                        state.worker_bridges.lock().await.release_account(&steam_id);
                    }
                }
            }
            migrated
        }))
    }

    /// Schedules a deduplicated background backend-HTTP transport failure report (from a game
    /// worker such as `worker-a3`) against `fp`. Returns `true` when scheduled, `false` when a
    /// report for `(panel, steam_id)` is already in flight.
    pub(crate) fn spawn_backend_transport_failure_report(
        self: &Arc<Self>,
        panel: Arc<WebPanelState>,
        steam_id: String,
        fp: String,
        err_str: String,
    ) -> bool {
        static IN_FLIGHT: OnceLock<Mutex<HashSet<(usize, String)>>> = OnceLock::new();
        let set = IN_FLIGHT.get_or_init(|| Mutex::new(HashSet::new()));
        let key = (Arc::as_ptr(&panel) as usize, steam_id.clone());
        {
            let mut guard = set.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.insert(key.clone()) {
                return false;
            }
        }
        struct InFlightGuard {
            set: &'static Mutex<HashSet<(usize, String)>>,
            key: (usize, String),
        }
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                if let Ok(mut guard) = self.set.lock() {
                    guard.remove(&self.key);
                }
            }
        }
        let weak_state = Arc::downgrade(self);
        tokio::spawn(async move {
            let _in_flight = InFlightGuard { set, key };
            let migrated = panel
                .daemon()
                .report_account_backend_transport_failure(&steam_id, &fp, &err_str)
                .await;
            if migrated {
                if let Some(state) = weak_state.upgrade() {
                    let acct_lock = state.cm_connect_lock_for(&steam_id);
                    let _acct_guard = acct_lock.lock().await;
                    let still_old_route = state
                        .active_cm_routes
                        .read()
                        .unwrap()
                        .get(&steam_id)
                        .is_none_or(|r| r.clash_fp.as_deref() == Some(fp.as_str()));
                    if still_old_route {
                        state.cm_bridges.lock().await.remove(&steam_id);
                        state.active_cm_routes.write().unwrap().remove(&steam_id);
                    }
                    state.worker_bridges.lock().await.release_account(&steam_id);
                }
            }
        });
        true
    }

    /// Re-establishes CM + desired game presence leases for a single account under its per-account
    /// lock WITHOUT triggering Traymon JWT re-login. Cleanly callable from both periodic mirror
    /// scans and disconnect event listeners.
    pub(crate) async fn recover_account_presence(
        self: &Arc<Self>,
        steam_id: &str,
    ) -> Result<usize, String> {
        let acct_lock = self.cm_connect_lock_for(steam_id);
        let _acct_guard = acct_lock.lock().await;

        let desired_list: Vec<(String, u32, String)> = {
            let mut map = self.desired_presence.write().unwrap();
            let Some(leases) = map.get_mut(steam_id) else {
                return Ok(0);
            };
            leases.retain(|(wid, _), _| {
                self.is_worker_still_authorized(wid, steam_id) && !self.is_worker_marked_dead(wid)
            });
            let out: Vec<(String, u32, String)> = leases
                .iter()
                .map(|((wid, app_id), identity)| (wid.clone(), *app_id, identity.clone()))
                .collect();
            if leases.is_empty() {
                map.remove(steam_id);
            }
            out
        };

        if desired_list.is_empty() {
            return Ok(0);
        }

        let rev = self.ensure_live_cm_connected_locked(steam_id).await?;
        let mut reapplied = 0usize;
        for (worker_id, app_id, identity) in desired_list {
            // Re-verify authorization AND desired_presence membership right before acquire_game.
            if !self.is_worker_still_authorized(&worker_id, steam_id)
                || self.is_worker_marked_dead(&worker_id)
                || !self.has_desired_presence(&worker_id, steam_id, app_id)
            {
                self.remove_desired_presence_for_worker_account(&worker_id, steam_id, app_id);
                continue;
            }
            self.broker
                .acquire_game(&worker_id, steam_id, app_id, &identity, rev)
                .await
                .map_err(|e| format!("recover acquire_game({worker_id}, {steam_id}, {app_id}): {e}"))?;
            // Post-ACK re-verification: if subset revocation or worker unload happened mid-flight
            // while `acquire_game` was in transit, immediately compensate with `release_game`.
            if !self.is_worker_still_authorized(&worker_id, steam_id)
                || self.is_worker_marked_dead(&worker_id)
                || !self.has_desired_presence(&worker_id, steam_id, app_id)
            {
                let _ = self
                    .broker
                    .release_game(&worker_id, steam_id, app_id, rev)
                    .await;
                self.remove_desired_presence_for_worker_account(&worker_id, steam_id, app_id);
                continue;
            }
            reapplied += 1;
        }
        Ok(reapplied)
    }

    /// Handles a broker disconnect event immediately (without waiting for the 5s sweep)
    /// when the event matches the current session generation (or no connected newer generation
    /// exists) and the account still has active authorized `desired_presence`.
    /// Returns `Some(JoinHandle)` when a bounded recovery task was scheduled.
    pub(crate) fn schedule_disconnect_recovery(
        self: &Arc<Self>,
        ev: &BrokerDisconnectEvent,
        sem: &Arc<Semaphore>,
        backoff: &Arc<Mutex<BTreeMap<String, (u32, i64)>>>,
        in_flight: &Arc<Mutex<BTreeSet<String>>>,
    ) -> Option<tokio::task::JoinHandle<usize>> {
        let sid = ev.steam_id.trim();
        if sid.is_empty() {
            return None;
        }
        let has_desired = {
            let mut map = self.desired_presence.write().unwrap();
            if let Some(leases) = map.get_mut(sid) {
                leases.retain(|(wid, _), _| {
                    self.is_worker_still_authorized(wid, sid) && !self.is_worker_marked_dead(wid)
                });
                if leases.is_empty() {
                    map.remove(sid);
                    false
                } else {
                    true
                }
            } else {
                false
            }
        };
        if !has_desired {
            return None;
        }

        // Ignore stale disconnect events for a superseded generation when a newer session is already connected.
        if let Some(sess) = self
            .broker
            .snapshot_sessions()
            .into_iter()
            .find(|s| s.steam_id == sid)
        {
            if sess.connected {
                if !ev.session_generation.is_empty()
                    && !sess.session_generation.is_empty()
                    && sess.session_generation != ev.session_generation
                {
                    return None;
                }
                let all_apps_active = {
                    let map = self.desired_presence.read().unwrap();
                    map.get(sid).is_none_or(|leases| {
                        leases
                            .keys()
                            .all(|(_, app_id)| sess.active_app_ids.contains(app_id))
                    })
                };
                if all_apps_active {
                    return None;
                }
            }
        }

        let now = Self::now_ms();
        let in_backoff = backoff
            .lock()
            .unwrap()
            .get(sid)
            .is_some_and(|(_, next_at)| now < *next_at);
        if in_backoff {
            return None;
        }

        let sid_owned = sid.to_string();
        if !in_flight.lock().unwrap().insert(sid_owned.clone()) {
            return None;
        }

        let state = Arc::clone(self);
        let sem_ref = Arc::clone(sem);
        let backoff_ref = Arc::clone(backoff);
        let in_flight_ref = Arc::clone(in_flight);
        let reason = ev.reason.clone();
        let gen_id = ev.session_generation.clone();
        Some(tokio::spawn(async move {
            struct InFlightGuard {
                set: Arc<Mutex<BTreeSet<String>>>,
                sid: String,
            }
            impl Drop for InFlightGuard {
                fn drop(&mut self) {
                    if let Ok(mut guard) = self.set.lock() {
                        guard.remove(&self.sid);
                    }
                }
            }
            let _in_flight_guard = InFlightGuard {
                set: in_flight_ref,
                sid: sid_owned.clone(),
            };
            let Ok(_permit) = sem_ref.acquire_owned().await else {
                return 0;
            };
            match state.recover_account_presence(&sid_owned).await {
                Ok(reapplied) => {
                    backoff_ref.lock().unwrap().remove(&sid_owned);
                    if reapplied > 0 {
                        eprintln!(
                            "[presence-recovery:event] restored CM presence for {sid_owned} ({reapplied} app lease(s), closedGen={gen_id}, reason={reason})"
                        );
                    }
                    reapplied
                }
                Err(err) => {
                    let ts = CoreState::now_ms();
                    let mut bo = backoff_ref.lock().unwrap();
                    let streak = bo
                        .get(&sid_owned)
                        .map(|(n, _)| *n)
                        .unwrap_or(0)
                        .saturating_add(1);
                    let delay_ms = compute_presence_recovery_delay_ms(&err, streak);
                    bo.insert(sid_owned.clone(), (streak, ts.saturating_add(delay_ms)));
                    eprintln!(
                        "[presence-recovery:event] failed for {sid_owned} (attempt={streak}, next_retry_ms={delay_ms}, closedGen={gen_id}): {err}"
                    );
                    0
                }
            }
        }))
    }

    /// Scans `desired_presence` against `broker.snapshot_sessions()` and recovers any account whose
    /// physical CM session is disconnected, missing, or missing an active desired AppId, bounded
    /// by `sem` (<= 6 concurrent recoveries) and per-account exponential jittered backoff.
    #[cfg(test)]
    pub(crate) async fn recover_disconnected_presence_once(
        self: &Arc<Self>,
        sem: &Arc<Semaphore>,
        backoff: &Arc<Mutex<BTreeMap<String, (u32, i64)>>>,
    ) -> usize {
        let in_flight = Arc::new(Mutex::new(BTreeSet::new()));
        self.recover_disconnected_presence_with_dedup(sem, backoff, &in_flight)
            .await
    }

    pub(crate) async fn recover_disconnected_presence_with_dedup(
        self: &Arc<Self>,
        sem: &Arc<Semaphore>,
        backoff: &Arc<Mutex<BTreeMap<String, (u32, i64)>>>,
        in_flight: &Arc<Mutex<BTreeSet<String>>>,
    ) -> usize {
        let now = Self::now_ms();
        let desired_snapshot: Vec<(String, Vec<(String, u32)>)> = {
            let mut map = self.desired_presence.write().unwrap();
            let mut out = Vec::new();
            let sids: Vec<String> = map.keys().cloned().collect();
            for sid in sids {
                if let Some(leases) = map.get_mut(&sid) {
                    leases.retain(|(wid, _), _| {
                        self.is_worker_still_authorized(wid, &sid) && !self.is_worker_marked_dead(wid)
                    });
                    if leases.is_empty() {
                        map.remove(&sid);
                    } else {
                        out.push((sid, leases.keys().cloned().collect()));
                    }
                }
            }
            out
        };
        if desired_snapshot.is_empty() {
            return 0;
        }

        let sessions: HashMap<String, _> = self
            .broker
            .snapshot_sessions()
            .into_iter()
            .map(|s| (s.steam_id.clone(), s))
            .collect();

        let mut to_recover = Vec::new();
        for (sid, leases) in desired_snapshot {
            let needs_recovery = match sessions.get(&sid) {
                None => true,
                Some(sess) if !sess.connected => true,
                Some(sess) => leases
                    .iter()
                    .any(|(_, app_id)| !sess.active_app_ids.contains(app_id)),
            };
            if !needs_recovery {
                backoff.lock().unwrap().remove(&sid);
                continue;
            }
            let in_backoff = backoff
                .lock()
                .unwrap()
                .get(&sid)
                .is_some_and(|(_, next_at)| now < *next_at);
            if !in_backoff {
                to_recover.push(sid);
            }
        }

        if to_recover.is_empty() {
            return 0;
        }

        let mut handles = Vec::with_capacity(to_recover.len());
        for sid in to_recover {
            if !in_flight.lock().unwrap().insert(sid.clone()) {
                continue;
            }
            let Ok(permit) = Arc::clone(sem).acquire_owned().await else {
                in_flight.lock().unwrap().remove(&sid);
                break;
            };
            let state = Arc::clone(self);
            let backoff_ref = Arc::clone(backoff);
            let in_flight_ref = Arc::clone(in_flight);
            handles.push(tokio::spawn(async move {
                struct InFlightGuard {
                    set: Arc<Mutex<BTreeSet<String>>>,
                    sid: String,
                }
                impl Drop for InFlightGuard {
                    fn drop(&mut self) {
                        if let Ok(mut guard) = self.set.lock() {
                            guard.remove(&self.sid);
                        }
                    }
                }
                let _in_flight_guard = InFlightGuard {
                    set: in_flight_ref,
                    sid: sid.clone(),
                };
                let _permit = permit;
                match state.recover_account_presence(&sid).await {
                    Ok(reapplied) => {
                        backoff_ref.lock().unwrap().remove(&sid);
                        if reapplied > 0 {
                            eprintln!(
                                "[presence-recovery] restored CM presence for {sid} ({reapplied} app lease(s))"
                            );
                        }
                        reapplied
                    }
                    Err(err) => {
                        let ts = CoreState::now_ms();
                        let mut bo = backoff_ref.lock().unwrap();
                        let streak = bo.get(&sid).map(|(n, _)| *n).unwrap_or(0).saturating_add(1);
                        let delay_ms = compute_presence_recovery_delay_ms(&err, streak);
                        bo.insert(sid.clone(), (streak, ts.saturating_add(delay_ms)));
                        eprintln!(
                            "[presence-recovery] failed for {sid} (attempt={streak}, next_retry_ms={delay_ms}): {err}"
                        );
                        0
                    }
                }
            }));
        }

        let mut restored = 0usize;
        for h in handles {
            if let Ok(n) = h.await {
                restored += n;
            }
        }
        restored
    }

    pub(crate) fn discover_manifests_blocking(
        &self,
    ) -> Vec<(
        PathBuf,
        Result<(WorkerManifest, PathBuf), (Option<WorkerManifest>, String)>,
    )> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.plugins_dir) else {
            return out;
        };
        let mut dirs: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                std::fs::symlink_metadata(p)
                    .map(|m| m.is_dir() && !m.file_type().is_symlink())
                    .unwrap_or(false)
            })
            .collect();
        dirs.sort();

        let mut seen_game_codes: BTreeMap<String, PathBuf> = BTreeMap::new();
        let mut cache = self.manifest_cache.lock().unwrap();

        for dir in dirs {
            if let Err(e) = reject_redirected_path(&dir) {
                out.push((dir, Err((None, format!("redirected plugin dir: {e}")))));
                continue;
            }
            let mpath = dir.join("worker.manifest.json");
            if !mpath.is_file() {
                continue;
            }
            if let Err(e) = reject_redirected_path(&mpath) {
                out.push((dir, Err((None, format!("redirected manifest: {e}")))));
                continue;
            }
            let manifest_mtime = std::fs::symlink_metadata(&mpath)
                .ok()
                .and_then(|m| m.modified().ok());

            if let Some(cached) = cache.get(&dir) {
                if cached.manifest_mtime == manifest_mtime {
                    let exe_meta_matches = match &cached.result {
                        Ok((_, exe_p)) => std::fs::symlink_metadata(exe_p).ok().is_some_and(|em| {
                            em.len() == cached.exe_len && em.modified().ok() == cached.exe_mtime
                        }),
                        Err(_) => false,
                    };
                    if exe_meta_matches {
                        let res = cached.result.clone();
                        if let Ok((ref m, _)) = res {
                            if seen_game_codes.contains_key(&m.game_code) {
                                out.push((
                                    dir,
                                    Err((
                                        Some(m.clone()),
                                        format!("duplicate gameCode '{}'", m.game_code),
                                    )),
                                ));
                                continue;
                            }
                            seen_game_codes.insert(m.game_code.clone(), dir.clone());
                        }
                        out.push((dir, res));
                        continue;
                    }
                }
            }

            let parsed = std::fs::read_to_string(&mpath)
                .map_err(|e| e.to_string())
                .and_then(|s| serde_json::from_str::<WorkerManifest>(&s).map_err(|e| e.to_string()));

            let res = match parsed {
                Ok(manifest) => {
                    if seen_game_codes.contains_key(&manifest.game_code) {
                        Err((
                            Some(manifest.clone()),
                            format!("duplicate gameCode '{}'", manifest.game_code),
                        ))
                    } else {
                        seen_game_codes.insert(manifest.game_code.clone(), dir.clone());
                        match manifest.verify_binary_in_root(&self.plugins_dir, &dir) {
                            Ok(exe_path) => Ok((manifest, exe_path)),
                            Err(err) => Err((Some(manifest), err.to_string())),
                        }
                    }
                }
                Err(err) => Err((None, err)),
            };

            let (exe_mtime, exe_len) = match &res {
                Ok((_, exe_p)) => std::fs::symlink_metadata(exe_p)
                    .ok()
                    .map(|m| (m.modified().ok(), m.len()))
                    .unwrap_or((None, 0)),
                Err(_) => (None, 0),
            };
            cache.insert(
                dir.clone(),
                CachedManifestEntry {
                    manifest_mtime,
                    exe_mtime,
                    exe_len,
                    result: res.clone(),
                },
            );
            out.push((dir, res));
        }
        out
    }

    pub(crate) async fn list_plugin_views(self: &Arc<Self>) -> Vec<DiscoveredPluginView> {
        let state_bg = Arc::clone(self);
        let discovered =
            tokio::task::spawn_blocking(move || state_bg.discover_manifests_blocking())
                .await
                .unwrap_or_default();
        let managed = self.managed_plugins.lock().unwrap();
        let workers = self.workers.read().unwrap();
        let liveness = self.worker_liveness.read().unwrap();
        let now_mono = Instant::now();
        let mut views = Vec::new();
        for (dir, res) in discovered {
            let folder_name = dir
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("unknown")
                .to_string();
            match res {
                Ok((m, _)) => {
                    let mproc = managed.get(&m.game_code);
                    let wview = mproc
                        .and_then(|mp| workers.get(&mp.instance_id))
                        .or_else(|| {
                            workers
                                .values()
                                .find(|w| w.game_code == m.game_code && w.alive)
                        });
                    let lview = mproc
                        .and_then(|mp| liveness.get(&mp.instance_id))
                        .or_else(|| wview.and_then(|w| liveness.get(&w.worker_id)))
                        .map(|lv| lv.to_view(now_mono));
                    let assigned = self
                        .accounts_for_plugin(&m.game_code, m.readonly_probe)
                        .len();
                    views.push(DiscoveredPluginView {
                        game_code: m.game_code.clone(),
                        display_name: m.display_name.clone(),
                        app_id: m.app_id,
                        ticket_identity: m.ticket_identity.clone(),
                        market_app_id: m.market_app_id,
                        readonly_probe: m.readonly_probe,
                        executable: m.executable.clone(),
                        sha256: m.sha256.clone(),
                        sha256_short: m.sha256.chars().take(12).collect(),
                        verified: true,
                        verify_error: None,
                        loaded: mproc.is_some(),
                        alive: wview.is_some_and(|w| w.alive),
                        pid: mproc.map(|p| p.pid).or_else(|| wview.map(|w| w.pid)),
                        instance_id: mproc.map(|p| p.instance_id.clone()),
                        assigned_account_count: assigned,
                        running_account_count: wview.map(|w| w.running_count).unwrap_or(0),
                        liveness: lview,
                    });
                }
                Err((m_opt, err)) => {
                    if let Some(m) = m_opt {
                        views.push(DiscoveredPluginView {
                            game_code: m.game_code,
                            display_name: m.display_name,
                            app_id: m.app_id,
                            ticket_identity: m.ticket_identity,
                            market_app_id: m.market_app_id,
                            readonly_probe: m.readonly_probe,
                            executable: m.executable,
                            sha256: m.sha256.clone(),
                            sha256_short: m.sha256.chars().take(12).collect(),
                            verified: false,
                            verify_error: Some(err),
                            loaded: false,
                            alive: false,
                            pid: None,
                            instance_id: None,
                            assigned_account_count: 0,
                            running_account_count: 0,
                            liveness: None,
                        });
                    } else {
                        views.push(DiscoveredPluginView {
                            game_code: folder_name,
                            display_name: "无效清单".into(),
                            app_id: 0,
                            ticket_identity: String::new(),
                            market_app_id: None,
                            readonly_probe: true,
                            executable: String::new(),
                            sha256: String::new(),
                            sha256_short: String::new(),
                            verified: false,
                            verify_error: Some(err),
                            loaded: false,
                            alive: false,
                            pid: None,
                            instance_id: None,
                            assigned_account_count: 0,
                            running_account_count: 0,
                            liveness: None,
                        });
                    }
                }
            }
        }
        views
    }

    pub(crate) async fn hot_load_plugin_locked(
        self: &Arc<Self>,
        game_code: &str,
        expected_sha256: Option<&str>,
    ) -> Result<Value, String> {
        if self.managed_plugins.lock().unwrap().contains_key(game_code) {
            return Err(format!("plugin '{game_code}' is already loaded"));
        }

        let seq = self.next_instance_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let instance_id = format!("worker-{game_code}-g{seq}");

        let state_bg = Arc::clone(self);
        let gc = game_code.to_string();
        let iid = instance_id.clone();
        let exp_sha = expected_sha256.map(|s| s.trim().to_ascii_lowercase());
        let (manifest, staged_exe) = tokio::task::spawn_blocking(move || {
            let discovered = state_bg.discover_manifests_blocking();
            let mut matched = Vec::new();
            for (dir, res) in discovered {
                match res {
                    Ok((m, _)) if m.game_code == gc => matched.push((dir, Ok(m))),
                    Err((Some(m), err)) if m.game_code == gc => matched.push((dir, Err(err))),
                    _ => {}
                }
            }
            if matched.is_empty() {
                return Err(format!("plugin '{gc}' manifest not found"));
            }
            if matched.len() > 1 {
                return Err(format!("duplicate manifest found for gameCode '{gc}'"));
            }
            let (plugin_dir, res) = matched.remove(0);
            let manifest = res?;
            if let Some(ref want) = exp_sha {
                if !want.is_empty() && manifest.sha256.to_ascii_lowercase() != *want {
                    return Err(format!(
                        "manifest sha256 mismatch against approved digest: expected={want}, actual={}",
                        manifest.sha256
                    ));
                }
            }
            let staged = manifest
                .verify_and_stage_binary(
                    &state_bg.plugins_dir,
                    &plugin_dir,
                    &state_bg.stage_dir,
                    &iid,
                )
                .map_err(|e| format!("verify/stage failed: {e}"))?;
            Ok::<(WorkerManifest, PathBuf), String>((manifest, staged))
        })
        .await
        .map_err(|e| format!("manifest verification task failed: {e}"))??;

        let mut registered_broker = false;
        let mut registered_market = false;
        let mut registered_token = false;

        let launch_res: Result<SandboxedProcess, String> = async {
            self.broker
                .register_game(&instance_id, manifest.app_id, &manifest.ticket_identity)
                .await
                .map_err(|e| format!("broker register_game failed: {e}"))?;
            registered_broker = true;

            if !manifest.readonly_probe {
                if let Some(mapp) = manifest.market_app_id {
                    self.gate.register_market_app(&instance_id, mapp);
                    registered_market = true;
                }
            }

            let ipc_token = format!("wkt-{}", random_hex_256());
            self.worker_tokens.write().unwrap().insert(
                instance_id.clone(),
                WorkerCap {
                    token: ipc_token.clone(),
                    game_code: manifest.game_code.clone(),
                    app_id: manifest.app_id,
                    identity: manifest.ticket_identity.clone(),
                    market_app_id: if manifest.readonly_probe {
                        None
                    } else {
                        manifest.market_app_id
                    },
                    readonly_probe: manifest.readonly_probe,
                },
            );
            registered_token = true;

            let ipc_url = format!("http://127.0.0.1:{}", self.ipc_port);
            let mut args = vec![
                "--core-url".to_string(),
                ipc_url,
                "--worker-id".to_string(),
                instance_id.clone(),
            ];
            let mut env_vars = vec![("STEAM_HUB_WORKER_TOKEN".to_string(), ipc_token)];
            if self.enable_live_session {
                args.push("--enable-live-session".to_string());
                if self.allow_host_tun && !manifest.readonly_probe {
                    args.push("--allow-host-tun".to_string());
                }
                if self.enable_live_gameplay && !manifest.readonly_probe {
                    args.push("--enable-live-gameplay".to_string());
                    if manifest.app_id == platform_ipc::APP_ID_A3 {
                        let reconcile_secs = self
                            .panel
                            .as_ref()
                            .and_then(|p| {
                                p.daemon()
                                    .snapshot()
                                    .config
                                    .pointer("/pool/reconcileIntervalSecs")
                                    .and_then(|v| v.as_u64())
                            })
                            .unwrap_or(30)
                            .clamp(30, 300);
                        args.push("--reconcile-interval-secs".to_string());
                        args.push(reconcile_secs.to_string());
                    } else if manifest.app_id == platform_ipc::APP_ID_BOS {
                        if let Some(ref bos_rt) = manifest.bos_runtime {
                            if bos_rt.allow_register {
                                args.push("--allow-register".to_string());
                            }
                            // Fail-Closed: live export requires BOTH manifest opt-in AND core `--enable-live-market`.
                            if bos_rt.enable_live_export && self.enable_live_market {
                                args.push("--enable-live-export".to_string());
                            }
                            if let Some(min_val) = bos_rt.min_export_value_minor {
                                args.push("--min-export-value-minor".to_string());
                                args.push(min_val.to_string());
                            }
                            if let Some(cur) = bos_rt.market_currency {
                                args.push("--market-currency".to_string());
                                args.push(cur.to_string());
                            }
                        }
                    } else if manifest.app_id == platform_ipc::APP_ID_DKO {
                        if let Some(ref dko_rt) = manifest.dko_runtime {
                            if dko_rt.allow_char_create {
                                args.push("--allow-char-create".to_string());
                            }
                            if let Some(ref cls) = dko_rt.default_class {
                                args.push("--default-class".to_string());
                                args.push(cls.clone());
                            }
                            // Fail-Closed: live export requires BOTH manifest opt-in AND core `--enable-live-market`.
                            if dko_rt.enable_live_export && self.enable_live_market {
                                args.push("--enable-live-export".to_string());
                            }
                            // Independent manual Trading House flag (never enables auto-listing or Steam export).
                            if dko_rt.enable_manual_trade_house && self.enable_live_gameplay {
                                args.push("--enable-manual-trade-house".to_string());
                            }
                            if let Some(min_val) = dko_rt.min_export_value_minor {
                                args.push("--min-export-value-minor".to_string());
                                args.push(min_val.to_string());
                            }
                            if let Some(cur) = dko_rt.market_currency {
                                args.push("--market-currency".to_string());
                                args.push(cur.to_string());
                            }
                        }
                    }
                    if let Some(ref dd) = self.data_dir {
                        let state_bg = Arc::clone(self);
                        let root_dir = self.plugin_runtime_root.clone();
                        let dd_clone = dd.clone();
                        let gc_clone = manifest.game_code.clone();
                        let rt_dir = tokio::task::spawn_blocking(move || {
                            state_bg.resolve_or_create_plugin_runtime_dir_blocking(
                                &root_dir,
                                &dd_clone,
                                &gc_clone,
                            )
                        })
                        .await
                        .map_err(|e| format!("worker runtime dir task failed: {e}"))??;
                        // Pass secret-suffixed runtime directory via process env (never process CLI args).
                        if let Some(ref panel) = self.panel {
                            panel.register_worker_runtime_dir(rt_dir.clone());
                        }
                        if manifest.game_code == "dko" {
                            *self.dko_runtime_dir.lock().unwrap() = Some(rt_dir.clone());
                        }
                        env_vars.push((
                            "STEAM_HUB_WORKER_DATA_DIR".to_string(),
                            rt_dir.to_string_lossy().into_owned(),
                        ));
                    }
                }
            } else if self.synthetic_gate_mode && !manifest.readonly_probe {
                args.push("--synthetic-demo-market".to_string());
            }
            let staged_clone = staged_exe.clone();
            // All plugins run at Low-IL (`S-1-16-4096`): Untrusted-IL (`S-1-16-0`) breaks Windows
            // CNG/bcrypt.dll (`0xC0000142 STATUS_DLL_INIT_FAILED`) for TLS/WebSocket probe plugins,
            // while Low-IL + CreateRestrictedToken + Medium NWNR `<data_dir>` + no writable runtime
            // dir for readonly probes enforces the full host isolation boundary.
            let integrity_sid = INTEGRITY_SID_LOW;
            tokio::task::spawn_blocking(move || {
                SandboxedProcess::spawn_in_job_with_integrity(
                    &staged_clone,
                    &args,
                    &env_vars,
                    true,
                    true,
                    integrity_sid,
                )
                .map_err(|e| format!("spawn sandboxed plugin failed: {e}"))
            })
            .await
            .map_err(|e| format!("spawn task panicked: {e}"))?
        }
        .await;

        let proc_handle = match launch_res {
            Ok(p) => p,
            Err(err) => {
                let mut rollback_errs = Vec::new();
                if registered_token {
                    self.worker_tokens.write().unwrap().remove(&instance_id);
                }
                if registered_market {
                    if let Some(mapp) = manifest.market_app_id {
                        self.gate.unregister_market_app(&instance_id, mapp);
                    }
                }
                if registered_broker {
                    if let Err(e) = self.broker.unregister_game(&instance_id, manifest.app_id).await
                    {
                        rollback_errs.push(format!("rollback unregister_game failed: {e}"));
                    }
                }
                let _ = std::fs::remove_file(&staged_exe);
                if rollback_errs.is_empty() {
                    return Err(err);
                }
                return Err(format!("{err}; {}", rollback_errs.join("; ")));
            }
        };

        let pid = proc_handle.pid();
        let now = Self::now_ms();
        let now_mono = Instant::now();
        self.managed_plugins.lock().unwrap().insert(
            manifest.game_code.clone(),
            ManagedPluginProcess {
                manifest: manifest.clone(),
                instance_id: instance_id.clone(),
                pid,
                started_at_ms: now,
                started_at_mono: now_mono,
                staged_exe,
                proc_handle: Some(proc_handle),
            },
        );
        {
            let mut active = self.active_worker_code.write().unwrap();
            if active.is_empty() {
                *active = manifest.game_code.clone();
            }
        }

        Ok(json!({
            "ok": true,
            "action": "hot_load",
            "gameCode": manifest.game_code,
            "workerId": instance_id,
            "appId": manifest.app_id,
            "pid": pid,
            "readonlyProbe": manifest.readonly_probe,
            "liveSessionEnabled": self.enable_live_session,
        }))
    }

    pub(crate) async fn hot_unload_plugin_locked(
        self: &Arc<Self>,
        game_code: &str,
        keep_broker_reg: bool,
    ) -> Result<Value, String> {
        let (instance_id, app_id, mapp_opt, staged_exe, proc_opt) = {
            let mut map = self.managed_plugins.lock().unwrap();
            let Some(mp) = map.get_mut(game_code) else {
                return Ok(json!({
                    "ok": true,
                    "action": if keep_broker_reg { "hot_stop_for_restart" } else { "hot_unload" },
                    "gameCode": game_code,
                    "alreadyUnloaded": true,
                    "affectedAccounts": 0,
                    "releasedTickets": 0,
                }));
            };
            (
                mp.instance_id.clone(),
                mp.manifest.app_id,
                mp.manifest.market_app_id,
                mp.staged_exe.clone(),
                mp.proc_handle.take(),
            )
        };
        if game_code == "dko" && !keep_broker_reg {
            self.dko_oracle.shutdown().await;
        }

        // 1. Revoke IPC token & drop durable desired presence FIRST so worker can immediately make
        //    ZERO new /internal/* calls and recovery supervisor will NOT resurrect its presence.
        self.worker_tokens.write().unwrap().remove(&instance_id);
        if let Some(lv) = self.worker_liveness.write().unwrap().get_mut(&instance_id) {
            lv.alive = false;
        }
        self.remove_desired_presence_for_worker(&instance_id);

        // 2. Terminate Job Object & verify ActiveProcesses == 0; retain managed_plugins record on error!
        if let Some(proc_handle) = proc_opt {
            let term_res = tokio::task::spawn_blocking(move || {
                let res = proc_handle.terminate_and_wait(3000);
                (res, proc_handle)
            })
            .await
            .map_err(|e| format!("terminate task panicked: {e}"))?;
            if let Err(e) = term_res.0 {
                if let Some(mp) = self.managed_plugins.lock().unwrap().get_mut(game_code) {
                    mp.proc_handle = Some(term_res.1);
                }
                return Err(format!("plugin '{game_code}' job termination failed: {e}"));
            }
        }

        // 3. Authoritatively release ALL broker presence/ticket leases (serialized + clientId revoked).
        let rel = self
            .broker
            .release_client(&instance_id)
            .await
            .map_err(|e| format!("release_client failed (retry unload to finish cleanup): {e}"))?;

        // 4. Clean up market registration & broker game allowlist (keep managed_plugins on failure!).
        if !keep_broker_reg {
            if let Some(mapp) = mapp_opt {
                self.gate.unregister_market_app(&instance_id, mapp);
            }
            if app_id > 0 {
                self.broker
                    .unregister_game(&instance_id, app_id)
                    .await
                    .map_err(|e| format!("unregister_game failed (retry unload): {e}"))?;
            }
        }

        // 5. ONLY remove managed_plugins entry after full teardown succeeded!
        self.managed_plugins.lock().unwrap().remove(game_code);
        if let Some(w) = self.workers.write().unwrap().get_mut(&instance_id) {
            w.alive = false;
            w.running_count = 0;
        }
        self.worker_liveness.write().unwrap().remove(&instance_id);
        let _ = std::fs::remove_file(&staged_exe);
        self.sync_workers_to_panel_snapshot();
        self.prune_unassigned_worker_bridges().await;

        Ok(json!({
            "ok": true,
            "action": if keep_broker_reg { "hot_stop_for_restart" } else { "hot_unload" },
            "gameCode": game_code,
            "workerId": instance_id,
            "affectedAccounts": rel.affected_accounts,
            "releasedTickets": rel.released_tickets,
        }))
    }

    pub(crate) async fn unload_all_plugins(self: &Arc<Self>) {
        let codes: Vec<String> = self
            .managed_plugins
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        for gc in codes {
            let lock = self.plugin_lock_for(&gc);
            let _guard = lock.lock().await;
            let _ = self.hot_unload_plugin_locked(&gc, false).await;
        }
    }

    /// Atomically updates persisted `account-network.dpapi.json` bindings for explicit accounts,
    /// syncs the in-memory resident Mihomo router, tears down stale bridges/CM sessions, and
    /// immediately reconnects affected accounts over their new exits.
    pub(crate) async fn hot_rebind_account_proxies(
        self: &Arc<Self>,
        bindings: Vec<AccountProxyBindInput>,
    ) -> Result<Value, String> {
        if bindings.is_empty() {
            return Err("bindings must be non-empty".to_string());
        }
        let panel = self
            .panel
            .as_ref()
            .cloned()
            .ok_or_else(|| "panel data-dir runtime is not enabled".to_string())?;
        let root = self
            .data_dir
            .clone()
            .ok_or_else(|| "data_dir is not configured".to_string())?;
        let panel_bg = Arc::clone(&panel);

        let applied: Vec<(String, String, String)> = tokio::task::spawn_blocking(move || -> Result<Vec<(String, String, String)>, String> {
            let handles = current_resident_shared_handles(&root);
            let router = handles.as_ref().and_then(|h| h.router.clone());
            let _ext_guard = router.as_ref().map(|r| r.begin_external_binding_sync());

            let store = AccountNetworkStore::new(&root);
            let mut router_updates: Vec<(String, String)> = Vec::new();
            let mut ui_updates: Vec<(String, String, String)> = Vec::new();

            let res: Result<(), String> = store
                .update(|data| {
                    for item in &bindings {
                        let sid = item.steam_id.trim();
                        if sid.is_empty() || !sid.chars().all(|c| c.is_ascii_digit()) {
                            return (Err(format!("invalid steamId: {sid}")), false);
                        }
                        let mode = item.mode.trim().to_ascii_lowercase();
                        if mode != "proxy" && mode != "direct" {
                            return (Err(format!("invalid mode for {sid}: {mode}")), false);
                        }
                        let alloc = if item.allocation.trim().eq_ignore_ascii_case("independent") {
                            "independent".to_string()
                        } else {
                            "shared".to_string()
                        };
                        let pid = item.proxy_id.trim().to_string();
                        let (new_proxy_id, label, exit_ip, clash_fp) =
                            if item.enabled && mode == "proxy" {
                                let Some(proxy) = data.find_proxy(&pid) else {
                                    return (
                                        Err(format!("unknown proxyId '{pid}' for {sid}")),
                                        false,
                                    );
                                };
                                let exit = proxy
                                    .exit_ip()
                                    .unwrap_or("resident")
                                    .to_string();
                                (
                                    Some(pid.clone()),
                                    proxy.label.clone(),
                                    exit,
                                    proxy.clash_fingerprint.clone(),
                                )
                            } else {
                                (None, mode.clone(), String::new(), None)
                            };

                        let prev_entry = data.bindings.get(sid).cloned();
                        let next_rev = prev_entry.as_ref().map(|b| b.revision).unwrap_or(0) + 1;
                        let prev_pid = prev_entry.and_then(|b| b.proxy_id);
                        data.bindings.insert(
                            sid.to_string(),
                            AccountNetworkBinding {
                                steam_id: sid.to_string(),
                                mode,
                                proxy_id: new_proxy_id,
                                allocation: alloc,
                                enabled: item.enabled,
                                revision: next_rev,
                                previous_proxy_id: prev_pid,
                            },
                        );
                        if let Some(fp) = clash_fp {
                            router_updates.push((format!("m-{sid}"), fp));
                        }
                        ui_updates.push((sid.to_string(), label, exit_ip));
                    }
                    (Ok(()), true)
                })
                .map_err(|e| format!("failed to persist account-network bindings: {e}"))?;
            res?;

            if let Some(r) = router {
                for (profile, fp) in &router_updates {
                    r.activate_saved_binding(profile, fp);
                }
            }
            panel_bg.daemon().invalidate_network_cache();
            Ok(ui_updates)
        })
        .await
        .map_err(|e| format!("rebind task join failed: {e}"))??;

        let mut results = Vec::with_capacity(applied.len());
        for (sid, label, exit_ip) in applied {
            {
                let mut accs = self.accounts.write().unwrap();
                if let Some(a) = accs.iter_mut().find(|a| a.steam_id == sid) {
                    if !label.is_empty() {
                        a.proxy_label = label.clone();
                    }
                    if !exit_ip.is_empty() {
                        a.proxy_exit_ip = exit_ip.clone();
                    }
                }
            }
            self.proxy_leases.write().unwrap().remove(&sid);
            self.worker_bridges.lock().await.release_account(&sid);
            self.cm_bridges.lock().await.remove(&sid);
            self.active_cm_routes.write().unwrap().remove(&sid);

            let old_gen = self
                .broker
                .snapshot_sessions()
                .into_iter()
                .find(|s| s.steam_id == sid && s.connected)
                .map(|s| s.session_generation);
            if let Some(gen_id) = old_gen {
                let _ = self
                    .broker
                    .disconnect_generation(&sid, &gen_id, std::time::Duration::from_secs(5))
                    .await;
            }
            let rec_res = self.recover_account_presence(&sid).await;
            let (reconnected, recovery_err) = match rec_res {
                Ok(n) => (n > 0, None),
                Err(e) => (false, Some(e)),
            };
            results.push(json!({
                "steamId": sid,
                "proxyLabel": label,
                "exitIp": exit_ip,
                "reconnected": reconnected,
                "recoveryError": recovery_err,
            }));
        }
        self.sync_workers_to_panel_snapshot();

        let count = results.len();
        Ok(json!({
            "ok": true,
            "updatedCount": count,
            "results": results,
            "binding": {
                "updated": count,
                "message": format!("已保存并热切换 {count} 个账号代理绑定。")
            }
        }))
    }
}

/// Computes per-account CM presence recovery backoff.
///
/// Steam `EResult 84` (`RateLimitExceeded`) uses a long 15m -> 30m backoff so repeated short
/// retries do not continuously extend Steam's logon rate-limit window on the same exit IP.
pub(crate) fn compute_presence_recovery_delay_ms(err: &str, streak: u32) -> i64 {
    if ResidentProxyRouter::is_rate_limit_error(err) {
        let base_ms: i64 = if streak <= 1 {
            15 * 60 * 1_000
        } else {
            30 * 60 * 1_000
        };
        let jitter_ms = rand::thread_rng().gen_range(0..=(base_ms / 10).max(1));
        return base_ms.saturating_add(jitter_ms);
    }
    let base_ms = (5_000i64 << streak.min(5)).min(180_000);
    let jitter_ms = rand::thread_rng().gen_range(0..=(base_ms / 4).max(1));
    base_ms.saturating_add(jitter_ms)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountProxyBindInput {
    pub steam_id: String,
    #[serde(default = "default_bind_enabled")]
    pub enabled: bool,
    #[serde(default = "default_bind_mode")]
    pub mode: String,
    #[serde(default)]
    pub proxy_id: String,
    #[serde(default = "default_bind_allocation")]
    pub allocation: String,
}

fn default_bind_enabled() -> bool {
    true
}

fn default_bind_mode() -> String {
    "proxy".to_string()
}

fn default_bind_allocation() -> String {
    "shared".to_string()
}
