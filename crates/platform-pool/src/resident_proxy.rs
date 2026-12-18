//! Resident-mode dynamic proxy health tracking, uniform least-loaded migration, and DPAPI persistence.
//!
//! Designed for roundless continuous operation (`max_cycles == 0`):
//! - Tracks explicit transport failures from distinct profiles in a sliding window.
//! - When an account encounters a transport/proxy/CM failure on its current node, it immediately
//!   migrates to the least-loaded healthy alternative node (preferring same region when load is
//!   within +1 of the global minimum, and rotating evenly to prevent herding).
//! - When `NODE_QUARANTINE_THRESHOLD` distinct profiles observe transport failures (and at least
//!   `MIN_UNQUARANTINED_NODES` healthy nodes remain), the node is quarantined in memory for
//!   `NODE_QUARANTINE_DURATION_MS`. Node-wide durable health comes from the existing probes.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use a3_proxy::clash::ManagedMihomoPool;
use a3_proxy::network_store::{
    AccountNetworkData, AccountNetworkStore, FailoverAssignment, FailoverHistoryEntry,
    ManagedProxy, DISCONNECT_WINDOW_MS,
};
use a3_proxy::ProxySpec;

/// Sliding window for counting node-level transport/CM failures (10 minutes).
pub const NODE_FAILURE_WINDOW_MS: i64 = DISCONNECT_WINDOW_MS;
/// Failures within `NODE_FAILURE_WINDOW_MS` before marking a node quarantined.
pub const NODE_QUARANTINE_THRESHOLD: usize = 2;
/// Consecutive transport failure reports from the sole active profile on a 1-account node
/// before quarantining that node (prevents single-account nodes from escaping quarantine forever).
pub const SINGLE_PROFILE_NODE_QUARANTINE_THRESHOLD: u32 = 3;
/// How long a quarantined node stays excluded from new migrations (30 minutes).
pub const NODE_QUARANTINE_DURATION_MS: i64 = 30 * 60 * 1000;
/// Never quarantine further nodes if fewer than this many healthy nodes would remain.
pub const MIN_UNQUARANTINED_NODES: usize = 3;
/// Minimum interval between persisted migrations for the same account (2 minutes).
pub const ACCOUNT_MIGRATION_COOLDOWN_MS: i64 = 120 * 1000;
/// Window for counting repeated migrations per account to suppress fast-retry ping-pong.
pub const ACCOUNT_MIGRATION_BURST_WINDOW_MS: i64 = 10 * 60 * 1000;
/// Suppress 5s fast-reconnect once an account has migrated this many times within the burst window.
pub const ACCOUNT_MIGRATION_BURST_LIMIT: usize = 3;
/// Sliding window for detecting multi-exit transport failure storms (60s).
pub const MULTI_EXIT_OUTAGE_WINDOW_MS: i64 = 60 * 1000;
/// Minimum distinct exit IPs failing within `MULTI_EXIT_OUTAGE_WINDOW_MS` that pause pool-wide
/// migrations (scales up with pool exit count up to `MULTI_EXIT_OUTAGE_EXIT_THRESHOLD_MAX`).
pub const MULTI_EXIT_OUTAGE_EXIT_THRESHOLD: usize = 2;
/// Upper cap for adaptive multi-exit outage threshold in large proxy pools.
pub const MULTI_EXIT_OUTAGE_EXIT_THRESHOLD_MAX: usize = 6;
/// Duration to pause pool-wide automatic migrations after a multi-exit outage is detected (3 minutes).
pub const MULTI_EXIT_OUTAGE_PAUSE_MS: i64 = 3 * 60 * 1000;

#[derive(Debug, Clone)]
pub struct ResidentProxyNode {
    pub proxy_id: Option<String>,
    pub clash_fingerprint: String,
    pub label: String,
    pub proxy_spec: ProxySpec,
    pub exit_ip: Option<String>,
    pub region: Option<String>,
    pub latency_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct MigratedProxyRoute {
    pub from_proxy_id: Option<String>,
    pub from_fp: String,
    pub from_label: String,
    pub to_proxy_id: Option<String>,
    pub to_fp: String,
    pub to_label: String,
    pub to_spec: ProxySpec,
    pub to_exit_ip: Option<String>,
    pub expected_source_revision: Option<i64>,
    pub expected_connect_success_gen: Option<u64>,
    pub verified_target_exit: Option<String>,
    pub outage_guard_epoch: Option<u64>,
    pub demote_allocation_to_shared: bool,
    pub node_quarantined: bool,
    pub node_failure_count: usize,
    pub suppress_fast_retry: bool,
    pub reason: String,
    pub group: Option<Arc<ResidentClashGroup>>,
}

pub struct ResidentClashGroup {
    pool: Arc<ManagedMihomoPool>,
    id: String,
}

impl std::fmt::Debug for ResidentClashGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResidentClashGroup")
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for ResidentClashGroup {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let pool = self.pool.clone();
            let group_id = self.id.clone();
            runtime.spawn_blocking(move || pool.stop_group(&group_id));
        } else {
            self.pool.stop_group(&self.id);
        }
    }
}

struct ResidentClashSource {
    pool: Arc<ManagedMihomoPool>,
    config: Option<PathBuf>,
    allow_insecure_tls: bool,
    max_accounts_per_exit: Option<usize>,
    active_groups: tokio::sync::Mutex<Vec<Arc<ResidentClashGroup>>>,
}

#[derive(Debug)]
struct NodeRuntimeEntry {
    node: ResidentProxyNode,
    group: Option<Weak<ResidentClashGroup>>,
    active_profiles: BTreeSet<String>,
    /// Profiles with an in-flight async target probe reserving capacity on this node.
    /// Automatically released by `MigrationReservation::drop` on probe failure or cancellation.
    reserved_profiles: BTreeSet<String>,
    /// Per-profile `(last_failure_ms, repeat_count)` within `NODE_FAILURE_WINDOW_MS`.
    recent_failures_by_profile: HashMap<String, (i64, u32)>,
    quarantined_until_ms: Option<i64>,
    /// Timestamp when the node was most recently quarantined in memory; used by
    /// `sync_health_from_store` so stale disk probes cannot clear a newer quarantine.
    quarantined_at_ms: Option<i64>,
    /// Set once a quarantine expires; keeps the node excluded from blind unquarantine until
    /// `proxy_heal` or a live probe confirms it is healthy again.
    pending_reprobe: bool,
    last_success_at_ms: Option<i64>,
}

#[derive(Debug)]
struct RouterState {
    nodes: BTreeMap<String, NodeRuntimeEntry>,
    profile_to_fp: HashMap<String, String>,
    account_cooldown_until_ms: HashMap<String, i64>,
    account_recent_migrations: HashMap<String, Vec<i64>>,
    /// Monotonic per-account (keyed by canonical `steam_id`) counter incremented under
    /// `commit_lock` whenever a CM connection succeeds, so stale background failure reports
    /// racing a healthy reconnect abort cleanly before touching disk or tearing down bridges.
    connect_success_gen: HashMap<String, u64>,
    /// Tracks `(clash_fingerprint, binding_revision)` atomically updated under `commit_lock`
    /// whenever `persist_migration_to_store_internal` commits a binding change for `steam_id`.
    committed_bindings: HashMap<String, (String, i64)>,
    /// Non-zero while an external store writer (e.g. `run_proxy_self_heal`) is mutating
    /// `AccountNetworkStore` and before `sync_bindings_from_store` completes; forces
    /// `record_account_connect_success` to re-verify against the authoritative disk store.
    external_binding_sync_in_flight: usize,
    /// Sticky dirty flag set whenever an external binding mutation starts and cleared ONLY after
    /// `sync_bindings_from_store` succeeds with no newer external mutation started. If post-heal
    /// snapshot loading fails, this stays `true` so stale cached bindings never fast-pass.
    external_bindings_dirty: bool,
    external_binding_sync_seq: u64,
    recent_exit_failures: HashMap<String, i64>,
    migration_paused_until_ms: Option<i64>,
    outage_guard_epoch: u64,
    rr_cursor: u64,
}

/// Thread-safe runtime router shared by all workers in a resident pool.
/// Lock ordering invariant: `persist_lock` (async) -> `commit_lock` (async) -> `state` (sync).
pub struct ResidentProxyRouter {
    data_dir: PathBuf,
    state: Arc<Mutex<RouterState>>,
    /// Async lock serializing multi-exit outage pause registration & candidate reservation
    /// against the final outage-guard check + `AccountNetworkStore::update` atomic save +
    /// in-memory publication without blocking Tokio worker threads.
    commit_lock: Arc<tokio::sync::Mutex<()>>,
    persist_lock: tokio::sync::Mutex<()>,
    source: Option<ResidentClashSource>,
    #[cfg(test)]
    test_before_atomic_save_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
}

/// RAII guard marking an external binding store update (e.g. `run_proxy_self_heal`) in flight so
/// `record_account_connect_success` re-verifies against the authoritative disk store until
/// `sync_bindings_from_store` completes (even if a stale pre-heal ACK arrives first, or if the
/// post-heal snapshot read fails and this guard drops without `mark_synced`).
pub struct ExternalBindingSyncGuard {
    state: Arc<Mutex<RouterState>>,
    started_seq: u64,
    synced: bool,
}

impl ExternalBindingSyncGuard {
    /// Marks the external binding snapshot as successfully synchronized into router memory,
    /// clearing `external_bindings_dirty` unless a newer external mutation started concurrently.
    pub fn mark_synced(mut self) {
        self.synced = true;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.external_binding_sync_seq == self.started_seq {
            st.external_bindings_dirty = false;
        }
    }
}

impl Drop for ExternalBindingSyncGuard {
    fn drop(&mut self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.external_binding_sync_in_flight =
            st.external_binding_sync_in_flight.saturating_sub(1);
        // Intentionally preserve `external_bindings_dirty = true` when `!self.synced`
        // (e.g. post-heal `store.load()` failed) so stale cached bindings never fast-pass.
    }
}

/// Cancellation-safe RAII reservation for an in-flight migration target probe.
/// Keeps `profile_to_fp`, `active_profiles`, and account cooldown untouched until
/// `persist_and_commit` atomically persists to disk; dropping this guard (including when an
/// async probe future is cancelled) automatically releases the capacity reservation.
pub struct MigrationReservation {
    router: Arc<ResidentProxyRouter>,
    profile: String,
    route: MigratedProxyRoute,
    active: bool,
}

impl MigrationReservation {
    pub fn route(&self) -> &MigratedProxyRoute {
        &self.route
    }

    pub fn route_mut(&mut self) -> &mut MigratedProxyRoute {
        &mut self.route
    }

    pub async fn persist_and_commit(
        mut self,
        steam_id: &str,
        now_ms: i64,
    ) -> std::result::Result<MigratedProxyRoute, String> {
        self.router
            .persist_migration_to_store_internal(
                steam_id,
                &self.route,
                now_ms,
                Some(&self.profile),
            )
            .await?;
        self.active = false;
        Ok(self.route.clone())
    }
}

impl Drop for MigrationReservation {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut st = self.router.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(node) = st.nodes.get_mut(&self.route.to_fp) {
            node.reserved_profiles.remove(&self.profile);
        }
    }
}

pub fn extract_region_prefix(label: &str) -> Option<String> {
    let trimmed = label.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    for (needle, code) in [
        ("香港", "HK"),
        ("日本", "JP"),
        ("新加坡", "SG"),
        ("台湾", "TW"),
        ("臺灣", "TW"),
        ("韩国", "KR"),
        ("韓國", "KR"),
        ("美国", "US"),
        ("美國", "US"),
        ("英国", "UK"),
        ("德国", "DE"),
    ] {
        if trimmed.contains(needle) {
            return Some(code.to_string());
        }
    }
    for code in ["HK", "JP", "SG", "TW", "KR", "US", "UK", "DE"] {
        if upper.contains(code) {
            return Some(code.to_string());
        }
    }
    None
}

fn saved_clash_proxy<'a>(
    net: &'a AccountNetworkData,
    steam_id: &str,
    required: bool,
) -> Result<Option<&'a ManagedProxy>, String> {
    let Some(binding) = net.binding_for_steam(steam_id) else {
        return if required {
            Err("resident reconnect binding was removed".into())
        } else {
            Ok(None)
        };
    };
    if net.failover.interrupted || !binding.enabled || binding.mode != "proxy" {
        return Err("resident reconnect has no eligible saved Clash binding".into());
    }
    binding
        .proxy_id
        .as_deref()
        .and_then(|id| net.find_proxy(id))
        .filter(|p| {
            p.source.starts_with("clash")
                && p.clash_fingerprint
                    .as_deref()
                    .is_some_and(|fp| !fp.is_empty())
                && p.is_healthy_for_failover()
                && !net.is_public_proxy(p)
        })
        .map(Some)
        .ok_or_else(|| "resident reconnect has no eligible saved Clash route".into())
}

/// Select only an existing resident listener, within the configured exit capacity.
fn recover_unusable_binding(
    data: &mut AccountNetworkData,
    steam_id: &str,
    resident_fingerprints: &HashSet<String>,
    max_accounts_per_exit: usize,
    now_ms: i64,
) -> bool {
    if data.failover.interrupted {
        return false;
    }
    let Some(binding) = data
        .binding_for_steam(steam_id)
        .filter(|b| b.enabled && b.mode == "proxy")
    else {
        return false;
    };
    let Some(from) = binding
        .proxy_id
        .as_deref()
        .and_then(|id| data.find_proxy(id))
    else {
        return false;
    };
    if !from.source.starts_with("clash")
        || from.is_healthy_for_failover()
        || data.is_public_proxy(from)
    {
        return false;
    }
    let mut loads = HashMap::<&str, (usize, bool)>::new();
    for binding in data
        .bindings
        .values()
        .filter(|b| b.enabled && b.mode == "proxy")
    {
        if let Some(exit) = binding
            .proxy_id
            .as_deref()
            .and_then(|id| data.find_proxy(id))
            .and_then(ManagedProxy::exit_ip)
        {
            let (load, exclusive) = loads.entry(exit).or_default();
            *load += 1;
            *exclusive |= binding.allocation == "independent";
        }
    }
    let independent = binding.allocation == "independent";
    let chosen = data
        .proxies
        .iter()
        .filter(|proxy| {
            proxy.source.starts_with("clash")
                && proxy.is_healthy_for_failover()
                && !data.is_public_proxy(proxy)
                && proxy
                    .clash_fingerprint
                    .as_ref()
                    .is_some_and(|fp| resident_fingerprints.contains(fp))
        })
        .filter_map(|proxy| {
            let exit = proxy.exit_ip()?;
            let (load, exclusive) = loads.get(exit).copied().unwrap_or_default();
            (Some(exit) != from.exit_ip()
                && load < max_accounts_per_exit
                && !exclusive
                && (!independent || load == 0))
                .then_some((load, &proxy.id))
        })
        .min()
        .map(|(_, id)| id.clone());
    let Some(chosen) = chosen else { return false };
    let from_id = from.id.clone();
    let binding = data
        .bindings
        .get_mut(steam_id)
        .expect("binding selected above");
    binding.previous_proxy_id = binding.proxy_id.replace(chosen.clone());
    binding.revision = binding.revision.saturating_add(1);
    data.push_failover_history(FailoverHistoryEntry {
        at: now_ms,
        from: from_id.clone(),
        to: Some(chosen.clone()),
        assignments: vec![FailoverAssignment {
            steam_id: steam_id.into(),
            from: from_id,
            to: chosen,
        }],
        status: "switched".into(),
        resumed: true,
        reason: "resident reconnect recovered one ineligible Clash binding".into(),
    });
    true
}

impl ResidentProxyRouter {
    pub fn new(
        data_dir: PathBuf,
        nodes: Vec<ResidentProxyNode>,
        initial_profile_to_fp: HashMap<String, String>,
    ) -> Self {
        let mut map: BTreeMap<String, NodeRuntimeEntry> = BTreeMap::new();
        for mut n in nodes {
            if n.region.is_none() {
                n.region = extract_region_prefix(&n.label);
            }
            map.insert(
                n.clash_fingerprint.clone(),
                NodeRuntimeEntry {
                    node: n,
                    group: None,
                    active_profiles: BTreeSet::new(),
                    reserved_profiles: BTreeSet::new(),
                    recent_failures_by_profile: HashMap::new(),
                    quarantined_until_ms: None,
                    quarantined_at_ms: None,
                    pending_reprobe: false,
                    last_success_at_ms: None,
                },
            );
        }
        let mut valid_assignments = HashMap::new();
        for (profile, fp) in initial_profile_to_fp {
            if let Some(entry) = map.get_mut(&fp) {
                entry.active_profiles.insert(profile.clone());
                valid_assignments.insert(profile, fp);
            }
        }
        Self {
            data_dir,
            state: Arc::new(Mutex::new(RouterState {
                nodes: map,
                profile_to_fp: valid_assignments,
                account_cooldown_until_ms: HashMap::new(),
                account_recent_migrations: HashMap::new(),
                connect_success_gen: HashMap::new(),
                committed_bindings: HashMap::new(),
                external_binding_sync_in_flight: 0,
                external_bindings_dirty: false,
                external_binding_sync_seq: 0,
                recent_exit_failures: HashMap::new(),
                migration_paused_until_ms: None,
                outage_guard_epoch: 0,
                rr_cursor: 0,
            })),
            commit_lock: Arc::new(tokio::sync::Mutex::new(())),
            persist_lock: tokio::sync::Mutex::new(()),
            source: None,
            #[cfg(test)]
            test_before_atomic_save_hook: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_clash_source(
        mut self,
        pool: Arc<ManagedMihomoPool>,
        config: Option<PathBuf>,
        allow_insecure_tls: bool,
        max_accounts_per_exit: Option<usize>,
    ) -> Self {
        self.source = Some(ResidentClashSource {
            pool,
            config,
            allow_insecure_tls,
            max_accounts_per_exit,
            active_groups: tokio::sync::Mutex::new(Vec::new()),
        });
        self
    }

    pub async fn follow_saved_binding(
        &self,
        steam_id: &str,
        current_fp: &str,
        requires_saved_clash: bool,
    ) -> Result<Option<(ResidentProxyNode, Option<Arc<ResidentClashGroup>>)>, String> {
        let Some(source) = &self.source else {
            return Ok(None);
        };
        let data_dir = self.data_dir.clone();
        let steam_id = steam_id.to_string();
        let current_fp = current_fp.to_string();
        let retry_routes = source.max_accounts_per_exit.map(|cap| {
            let now = crate::pool_types::now_ms();
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let fps: HashSet<_> = state
                .nodes
                .iter()
                .filter(|(_, node)| {
                    node.node.proxy_id.is_some()
                        && !node.pending_reprobe
                        && node.quarantined_until_ms.is_none_or(|until| now >= until)
                        && node
                            .group
                            .as_ref()
                            .is_none_or(|group| group.strong_count() > 0)
                })
                .map(|(fp, _)| fp.clone())
                .collect();
            (cap, fps)
        });
        let Some((desired, ready)) = tokio::task::spawn_blocking(move || {
            let store = AccountNetworkStore::new(&data_dir);
            let mut net = store.load().map_err(|e| e.to_string())?;
            if let (Err(_), Some((cap, routes))) = (
                saved_clash_proxy(&net, &steam_id, requires_saved_clash),
                retry_routes,
            ) {
                store
                    .update(|fresh| {
                        let changed = recover_unusable_binding(
                            fresh,
                            &steam_id,
                            &routes,
                            cap,
                            crate::pool_types::now_ms(),
                        );
                        ((), changed)
                    })
                    .map_err(|err| err.to_string())?;
                net = store.load().map_err(|e| e.to_string())?;
            }
            let Some(proxy) = saved_clash_proxy(&net, &steam_id, requires_saved_clash)? else {
                return Ok(None);
            };
            let fp = proxy.clash_fingerprint.as_deref().unwrap_or_default();
            if fp == current_fp {
                return Ok(None);
            }
            let ready: HashMap<_, _> = net
                .proxies
                .iter()
                .filter(|p| {
                    p.source.starts_with("clash")
                        && p.is_healthy_for_failover()
                        && !net.is_public_proxy(p)
                })
                .filter_map(|p| {
                    p.clash_fingerprint.as_ref().map(|fp| {
                        (
                            fp.clone(),
                            (
                                p.id.clone(),
                                p.exit_ip().map(str::to_string),
                                p.check.as_ref().map(|c| c.latency_ms),
                            ),
                        )
                    })
                })
                .collect();
            Ok::<_, String>(Some((fp.to_string(), ready)))
        })
        .await
        .map_err(|e| e.to_string())??
        else {
            return Ok(None);
        };

        let mut pinned = source.active_groups.lock().await;
        let lookup = || {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let route = state.nodes.get(&desired)?;
            match &route.group {
                Some(group) => Some((route.node.clone(), Some(group.upgrade()?))),
                None => Some((route.node.clone(), None)),
            }
        };
        if let Some(found) = lookup() {
            return Ok(Some(found));
        }
        let live_fps: HashSet<String> = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state
                .nodes
                .iter()
                .filter(|(_, e)| {
                    e.group.is_none() || e.group.as_ref().is_some_and(|g| g.strong_count() > 0)
                })
                .map(|(fp, _)| fp.clone())
                .collect()
        };
        let config = source.config.clone();
        let insecure = source.allow_insecure_tls;
        let required = desired.clone();
        let (exe, nodes, ready) = tokio::task::spawn_blocking(move || {
            let (exe, _, doc) =
                crate::pool_types::load_clash_nodes_from_source(config.as_deref(), insecure)?;
            let exe = exe.ok_or_else(|| "resident reconnect cannot locate Mihomo".to_string())?;
            let mut seen = HashSet::new();
            let mut nodes: Vec<_> = doc
                .nodes
                .into_iter()
                .filter(|n| {
                    n.supported
                        && ready.contains_key(&n.fingerprint)
                        && !live_fps.contains(&n.fingerprint)
                        && seen.insert(n.fingerprint.clone())
                })
                .collect();
            nodes.sort_by_key(|n| n.fingerprint != required);
            if !nodes.first().is_some_and(|n| n.fingerprint == required) {
                return Err(
                    "saved verified Clash fingerprint is missing from the current subscription"
                        .into(),
                );
            }
            nodes.truncate(ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES);
            Ok::<_, String>((exe, nodes, ready))
        })
        .await
        .map_err(|e| e.to_string())??;
        let snapshot = source
            .pool
            .spawn_ephemeral_pool_group(&exe, &nodes)
            .await
            .map_err(|e| e.to_string())?;
        let group = Arc::new(ResidentClashGroup {
            pool: source.pool.clone(),
            id: snapshot.group_id,
        });
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for info in snapshot.nodes {
                if state.nodes.get(&info.fingerprint).is_some_and(|n| {
                    n.group.is_none() || n.group.as_ref().is_some_and(|g| g.strong_count() > 0)
                }) {
                    continue;
                }
                let (id, ip, lat) = &ready[&info.fingerprint];
                let url = format!(
                    "http://{}:{}@127.0.0.1:{}/",
                    info.username, info.password, info.port
                );
                let spec = ProxySpec::parse(Some(&url))
                    .map_err(|_| "resident Clash listener configuration is invalid".to_string())?;
                let node = ResidentProxyNode {
                    proxy_id: Some(id.clone()),
                    clash_fingerprint: info.fingerprint,
                    region: extract_region_prefix(&info.label),
                    label: info.label,
                    proxy_spec: spec,
                    exit_ip: ip.clone(),
                    latency_ms: *lat,
                };
                if let Some(entry) = state.nodes.get_mut(node.clash_fingerprint.as_str()) {
                    entry.node = node;
                    entry.group = Some(Arc::downgrade(&group));
                } else {
                    state.nodes.insert(
                        node.clash_fingerprint.clone(),
                        NodeRuntimeEntry {
                            node,
                            group: Some(Arc::downgrade(&group)),
                            active_profiles: BTreeSet::new(),
                            reserved_profiles: BTreeSet::new(),
                            recent_failures_by_profile: HashMap::new(),
                            quarantined_until_ms: None,
                            quarantined_at_ms: None,
                            pending_reprobe: false,
                            last_success_at_ms: None,
                        },
                    );
                }
            }
            state
                .nodes
                .retain(|_, entry| entry.group.as_ref().is_none_or(|g| g.strong_count() > 0));
        }
        pinned.push(group);
        lookup()
            .map(Some)
            .ok_or_else(|| "saved Clash listener did not start".to_string())
    }

    /// Ensures every Clash fingerprint in `required_fps` (for example newly probed nodes assigned
    /// by `run_proxy_self_heal`) has a live resident Mihomo listener in `self.state.nodes`.
    /// Existing startup-group AND live supplemental-group nodes are NEVER replaced or stopped, so
    /// established CM / LocalProxyBridge TCP connections are never disrupted; only missing nodes
    /// are appended in one or more supplemental `ManagedMihomoPool` groups (chunked by
    /// `MAX_PERSISTENT_GROUP_NODES`), and every required fingerprint is verified live before `Ok`.
    pub async fn ensure_bound_clash_nodes_ready(
        &self,
        ready_meta: &HashMap<String, (String, Option<String>, Option<u64>, i64)>,
        required_fps: &HashSet<String>,
    ) -> Result<usize, String> {
        let Some(source) = &self.source else {
            return Ok(0);
        };
        let mut pinned = source.active_groups.lock().await;
        let mut alive_group_ids = HashSet::new();
        let mut kept_groups = Vec::with_capacity(pinned.len());
        for g in pinned.drain(..) {
            // Check child process exit only (never stop a live forwarding group on a transient
            // controller HTTP timeout).
            if source.pool.is_group_process_running(&g.id) {
                alive_group_ids.insert(g.id.clone());
                kept_groups.push(g);
            }
        }
        *pinned = kept_groups;

        // Reclaim idle supplemental groups whose nodes are no longer in `required_fps` and hold
        // zero active/reserved profiles, while keeping every group still serving any bound or active node.
        {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut in_use_group_ids = HashSet::new();
            for (fp, entry) in &state.nodes {
                if let Some(arc) = entry.group.as_ref().and_then(|g| g.upgrade()) {
                    if alive_group_ids.contains(&arc.id)
                        && (required_fps.contains(fp)
                            || !entry.active_profiles.is_empty()
                            || !entry.reserved_profiles.is_empty())
                    {
                        in_use_group_ids.insert(arc.id.clone());
                    }
                }
            }
            pinned.retain(|g| in_use_group_ids.contains(&g.id));
            alive_group_ids.retain(|id| in_use_group_ids.contains(id));
        }

        let (missing_fps, live_fps, unready_required) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            // Preserve per-fingerprint occupancy and quarantine state when a supplemental group
            // exits; only clear its dead weak group handle so the entry can be remounted in place.
            for entry in state.nodes.values_mut() {
                if let Some(ref g) = entry.group {
                    let still_alive = g
                        .upgrade()
                        .is_some_and(|arc| alive_group_ids.contains(&arc.id));
                    if !still_alive {
                        entry.group = Some(Weak::new());
                    }
                }
            }
            let mut live_fps = HashSet::new();
            for (fp, entry) in &state.nodes {
                let is_live = entry.group.is_none()
                    || entry
                        .group
                        .as_ref()
                        .and_then(|g| g.upgrade())
                        .is_some_and(|arc| alive_group_ids.contains(&arc.id));
                if is_live {
                    live_fps.insert(fp.clone());
                }
            }
            let mut missing_fps = HashSet::new();
            let mut unready_required = 0usize;
            for fp in required_fps {
                if live_fps.contains(fp) {
                    continue;
                }
                if ready_meta.contains_key(fp) {
                    missing_fps.insert(fp.clone());
                } else {
                    unready_required += 1;
                }
            }
            (missing_fps, live_fps, unready_required)
        };
        if missing_fps.is_empty() {
            if unready_required > 0 {
                return Err(format!(
                    "supplemental Clash mount skipped {unready_required} bound fingerprint(s) not marked healthy/ready"
                ));
            }
            return Ok(0);
        }

        let config = source.config.clone();
        let insecure = source.allow_insecure_tls;
        let ready_keys: HashSet<String> = ready_meta.keys().cloned().collect();
        let missing_clone = missing_fps.clone();
        let (exe, missing_nodes, extra_nodes) = tokio::task::spawn_blocking(move || {
            let (exe, _, doc) =
                crate::pool_types::load_clash_nodes_from_source(config.as_deref(), insecure)?;
            let exe = exe.ok_or_else(|| "resident proxy-heal cannot locate Mihomo".to_string())?;
            let mut seen = HashSet::new();
            let mut missing_nodes = Vec::new();
            let mut extra_nodes = Vec::new();
            for n in doc.nodes {
                if !n.supported
                    || !ready_keys.contains(&n.fingerprint)
                    || live_fps.contains(&n.fingerprint)
                    || !seen.insert(n.fingerprint.clone())
                {
                    continue;
                }
                if missing_clone.contains(&n.fingerprint) {
                    missing_nodes.push(n);
                } else {
                    extra_nodes.push(n);
                }
            }
            Ok::<_, String>((exe, missing_nodes, extra_nodes))
        })
        .await
        .map_err(|e| e.to_string())??;

        let mut batches: Vec<Vec<_>> = Vec::new();
        let cap = ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES.max(1);
        for chunk in missing_nodes.chunks(cap) {
            batches.push(chunk.to_vec());
        }
        if let Some(last) = batches.last_mut() {
            let spare = cap.saturating_sub(last.len());
            if spare > 0 {
                last.extend(extra_nodes.into_iter().take(spare));
            }
        }

        let mut mounted = 0usize;
        for batch in batches {
            if batch.is_empty() {
                continue;
            }
            let snapshot = source
                .pool
                .spawn_ephemeral_pool_group(&exe, &batch)
                .await
                .map_err(|e| e.to_string())?;
            let group = Arc::new(ResidentClashGroup {
                pool: source.pool.clone(),
                id: snapshot.group_id,
            });
            {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                for info in snapshot.nodes {
                    if state.nodes.get(&info.fingerprint).is_some_and(|n| {
                        n.group.is_none()
                            || n.group.as_ref().is_some_and(|g| g.strong_count() > 0)
                    }) {
                        continue;
                    }
                    let Some((id, ip, lat, _)) = ready_meta.get(&info.fingerprint) else {
                        continue;
                    };
                    let url = format!(
                        "http://{}:{}@127.0.0.1:{}/",
                        info.username, info.password, info.port
                    );
                    let spec = ProxySpec::parse(Some(&url)).map_err(|_| {
                        "resident Clash listener configuration is invalid".to_string()
                    })?;
                    let node = ResidentProxyNode {
                        proxy_id: Some(id.clone()),
                        clash_fingerprint: info.fingerprint,
                        region: extract_region_prefix(&info.label),
                        label: info.label,
                        proxy_spec: spec,
                        exit_ip: ip.clone(),
                        latency_ms: *lat,
                    };
                    if let Some(entry) = state.nodes.get_mut(node.clash_fingerprint.as_str()) {
                        entry.node = node;
                        entry.group = Some(Arc::downgrade(&group));
                    } else {
                        state.nodes.insert(
                            node.clash_fingerprint.clone(),
                            NodeRuntimeEntry {
                                node,
                                group: Some(Arc::downgrade(&group)),
                                active_profiles: BTreeSet::new(),
                                reserved_profiles: BTreeSet::new(),
                                recent_failures_by_profile: HashMap::new(),
                                quarantined_until_ms: None,
                                quarantined_at_ms: None,
                                pending_reprobe: false,
                                last_success_at_ms: None,
                            },
                        );
                    }
                    mounted += 1;
                }
            }
            pinned.push(group);
        }

        // Verify every required missing fingerprint is now live and resolvable.
        let unresolved: usize = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            missing_fps
                .iter()
                .filter(|fp| {
                    !state.nodes.get(fp.as_str()).is_some_and(|n| {
                        n.group.is_none()
                            || n.group.as_ref().is_some_and(|g| g.strong_count() > 0)
                    })
                })
                .count()
        };
        if unresolved > 0 || unready_required > 0 {
            return Err(format!(
                "supplemental Clash mount left {unresolved} missing and {unready_required} unready bound fingerprint(s)"
            ));
        }
        Ok(mounted)
    }

    pub async fn confirm_dial_route(
        &self,
        steam_id: &str,
        current_fp: &str,
        requires_saved_clash: bool,
    ) -> Result<(), String> {
        let data_dir = self.data_dir.clone();
        let steam_id = steam_id.to_string();
        let current_fp = current_fp.to_string();
        tokio::task::spawn_blocking(move || {
            let net = AccountNetworkStore::new(&data_dir)
                .load()
                .map_err(|e| e.to_string())?;
            let proxy = saved_clash_proxy(&net, &steam_id, requires_saved_clash)?;
            if proxy.is_some_and(|p| p.clash_fingerprint.as_deref() != Some(current_fp.as_str())) {
                return Err("resident reconnect binding changed before authentication".into());
            }
            Ok(())
        })
        .await
        .map_err(|e| e.to_string())?
    }

    pub fn activate_saved_binding(&self, profile: &str, fp: &str) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(previous) = state
            .profile_to_fp
            .insert(profile.to_string(), fp.to_string())
        {
            if let Some(node) = state.nodes.get_mut(&previous) {
                node.active_profiles.remove(profile);
            }
        }
        if let Some(node) = state.nodes.get_mut(fp) {
            node.active_profiles.insert(profile.to_string());
        }
    }

    pub fn candidate_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .nodes
            .len()
    }

    /// Returns `true` when `err` indicates Steam rate limiting (EResult 84 / HTTP 429).
    /// Rate-limited accounts MUST back off in place instead of migrating across exits.
    pub fn is_rate_limit_error(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        lower.contains("ratelimitexceeded")
            || lower.contains("rate limit exceeded")
            || lower.contains("eresult 84")
            || lower.contains("result=84")
    }

    /// Returns `true` when `err` indicates an account/credential rejection from Steam
    /// (expired/revoked refresh token, wrong password, disabled/denied account).
    pub fn is_credential_or_account_denial(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        lower.contains("account_disabled")
            || lower.contains("accountdisabled")
            || lower.contains("missing steam credentials")
            || lower.contains("invalid password")
            || lower.contains("invalidpassword")
            || lower.contains("accessdenied")
            || lower.contains("accountlogondenied")
            || lower.contains("stage logon: result=5")
            || lower.contains("stage logon: result=15")
            || lower.contains("stage logon: result=63")
            || lower.contains("stage logon: result=65")
            || lower.contains("stage logon: result=87")
            || lower.contains("stage authenticate: result=5")
            || lower.contains("stage authenticate: result=15")
            || lower.contains("stage=logon result=5")
            || lower.contains("stage=logon result=15")
            || lower.contains("stage=logon result=63")
            || lower.contains("stage=logon result=65")
            || lower.contains("stage=logon result=87")
            || lower.contains("stage=authenticate result=5")
            || lower.contains("stage=authenticate result=15")
    }

    /// Returns `true` when `err` originates from local SteamBroker process/pipe faults rather
    /// than a remote proxy or upstream network timeout.
    pub fn is_local_broker_ipc_error(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        lower.contains("broker disconnected")
            || lower.contains("broker stdin")
            || lower.contains("broker stdout")
            || lower.contains("broker channel")
            || lower.contains("timed out on stdin")
            || lower.contains("timed out before stdin")
            || lower.contains("steambroker ready")
            || lower.contains("steambroker exited")
            || lower.contains("pending lock poisoned")
    }

    /// Classifies whether a worker error indicates a proxy/network/CM transport fault
    /// suitable for automatic node migration (as opposed to account credentials, rate limits, or terminal blocks).
    pub fn is_transport_error(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        if lower.contains("unresolved_write_intent")
            || Self::is_local_broker_ipc_error(err)
            || Self::is_rate_limit_error(err)
            || Self::is_credential_or_account_denial(err)
        {
            return false;
        }
        // Any explicit non-zero Steam logon/authenticate EResult or local validation error is NOT a proxy fault.
        if (lower.contains("stage logon: result=") && !lower.contains("stage logon: result=0"))
            || (lower.contains("stage=logon result=") && !lower.contains("stage=logon result=0"))
            || (lower.contains("stage authenticate: result=")
                && !lower.contains("stage authenticate: result=0"))
            || (lower.contains("stage=authenticate result=")
                && !lower.contains("stage=authenticate result=0"))
            || lower.contains("stage=validate")
            || lower.contains("stage=input")
            || lower.contains("stage=overload")
        {
            return false;
        }
        lower.contains("proxy transport error")
            || lower.contains("http request error")
            || lower.contains("http_connect_error")
            || lower.contains("error sending request")
            || lower.contains("error decoding response body")
            || lower.contains("steam cm connect failed")
            || lower.contains("stage connect")
            || lower.contains("stage=connect")
            || lower.contains("stage logon: result=0")
            || lower.contains("stage=logon result=0")
            || lower.contains("timed out")
            || lower.contains("timeout")
            || lower.contains("connection reset")
            || lower.contains("connection refused")
            || lower.contains("unexpected eof")
            || lower.contains("broken pipe")
            || lower.contains("hyper::error")
            || lower.contains("tls")
            || lower.contains("dns")
            || lower.contains("mihomo")
            || lower.contains("clash")
    }

    /// Returns `true` when SteamBroker reports a remote/transport disconnect or timeout during
    /// CM connect or logon (`stage=connect result=0` or `stage=logon result=0` with TIMEOUT /
    /// disconnected:remote_or_transport / socket / tls / ws / http errors).
    pub fn is_cm_connect_remote_transport_disconnect(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        if Self::is_local_broker_ipc_error(err)
            || Self::is_rate_limit_error(err)
            || Self::is_credential_or_account_denial(err)
            || lower.contains("disconnected:user_initiated")
        {
            return false;
        }
        let is_connect_or_logon = lower.contains("stage=connect")
            || lower.contains("stage connect")
            || lower.contains("stage=logon")
            || lower.contains("stage logon");
        if !is_connect_or_logon {
            return false;
        }
        lower.contains("disconnected:remote_or_transport")
            || lower.contains("timeout")
            || lower.contains("timed out")
            || lower.contains("socketexception")
            || lower.contains("httprequestexception")
            || lower.contains("websocketexception")
            || lower.contains("tls")
            || lower.contains("connection reset")
            || lower.contains("connection refused")
    }

    /// Returns `true` ONLY for truly opaque/user-initiated `result=0` failures that carry zero
    /// transport/timeout signal (e.g. `disconnected:user_initiated` or opaque local teardown).
    /// Dead/blackholed Clash nodes manifesting as `stage=connect/logon result=0 (TIMEOUT)` or
    /// `disconnected:remote_or_transport` are allowed through to the `streak >= 2` failover gate.
    pub fn is_ambiguous_cm_zero_result(err: &str) -> bool {
        if Self::is_cm_connect_remote_transport_disconnect(err) {
            return false;
        }
        let lower = err.to_ascii_lowercase();
        lower.contains("stage connect: result=0")
            || lower.contains("stage=connect result=0")
            || lower.contains("stage logon: result=0")
            || lower.contains("stage=logon result=0")
    }

    pub fn should_migrate_on_retry(err: &str, backoff_secs: u64) -> bool {
        if !Self::is_transport_error(err) || Self::is_ambiguous_cm_zero_result(err) {
            return false;
        }
        if Self::is_cm_connect_remote_transport_disconnect(err) {
            // Require repeated multi-CM connect failures (streak >= 2 in daemon) before migrating
            // so one-shot transient CM drops recover in-place without churning bindings.
            return backoff_secs > 0;
        }
        true
    }

    fn effective_multi_exit_outage_threshold(st: &RouterState) -> usize {
        let distinct_exits: HashSet<String> = st
            .nodes
            .iter()
            .filter(|(_, e)| {
                e.group.is_none() || e.group.as_ref().is_some_and(|g| g.strong_count() > 0)
            })
            .map(|(fp, e)| {
                e.node
                    .exit_ip
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| format!("fp:{fp}"))
            })
            .collect();
        // Require a genuine wide-scale outage (~1/3 of distinct exits, min 2, max 15 -> 15 on our
        // 67-node pool) rather than tripping a 3-minute global freeze on 6 nodes.
        (distinct_exits.len() / 3).clamp(2, 15)
    }

    fn record_exit_transport_failure_locked(st: &mut RouterState, fp: &str, now_ms: i64) -> bool {
        st.recent_exit_failures
            .retain(|_, ts| now_ms.saturating_sub(*ts) <= MULTI_EXIT_OUTAGE_WINDOW_MS);
        let exit_key = st
            .nodes
            .get(fp)
            .and_then(|e| e.node.exit_ip.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("fp:{fp}"));
        st.recent_exit_failures.insert(exit_key, now_ms);

        if let Some(until) = st.migration_paused_until_ms {
            if now_ms < until {
                // Keep the active fixed pause window without rolling-extending it forever
                // while still maintaining the 60s sliding window of recent exit failures.
                return true;
            }
            st.migration_paused_until_ms = None;
        }
        let threshold = Self::effective_multi_exit_outage_threshold(st);
        if st.recent_exit_failures.len() >= threshold {
            st.migration_paused_until_ms = Some(now_ms.saturating_add(MULTI_EXIT_OUTAGE_PAUSE_MS));
            st.outage_guard_epoch = st.outage_guard_epoch.saturating_add(1);
            return true;
        }
        false
    }

    /// Records a transport failure for the exit IP behind `fp` and returns `true` when
    /// pool-wide migrations are paused due to >= 2 distinct exits failing within 60s.
    pub async fn record_exit_transport_failure(&self, fp: &str, now_ms: i64) -> bool {
        let _commit = self.commit_lock.lock().await;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::record_exit_transport_failure_locked(&mut st, fp, now_ms)
    }

    pub fn profile_fingerprint(&self, profile: &str) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .profile_to_fp
            .get(profile)
            .cloned()
    }

    /// Returns `(active_profiles_count, reserved_profiles_count)` for a node fingerprint.
    pub fn node_occupancy(&self, fp: &str) -> (usize, usize) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .nodes
            .get(fp)
            .map_or((0, 0), |e| {
                (e.active_profiles.len(), e.reserved_profiles.len())
            })
    }

    /// Returns the monotonic outage guard epoch (incremented every time a multi-exit outage pause
    /// is triggered or extended) so in-flight probe commits abort if an outage fired mid-probe.
    pub fn outage_guard_epoch(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .outage_guard_epoch
    }

    /// Returns `true` when pool-wide automatic migrations are paused by the Multi-Exit Outage Guard.
    pub fn is_migration_paused(&self, now_ms: i64) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.migration_paused_until_ms
            .is_some_and(|until| now_ms < until)
    }

    fn is_node_transport_evidence(err: &str) -> bool {
        let lower = err.to_ascii_lowercase();
        if Self::is_local_broker_ipc_error(err)
            || Self::is_rate_limit_error(err)
            || Self::is_credential_or_account_denial(err)
        {
            return false;
        }
        lower.contains("proxy transport error")
            || lower.contains("http request error")
            || lower.contains("http_connect_error")
            || lower.contains("error decoding response body")
            || lower.contains("connection refused")
            || lower.contains("connection reset")
            || lower.contains("unexpected eof")
            || lower.contains("broken pipe")
            || lower.contains("timed out")
            || lower.contains("timeout")
            || lower.contains("tls")
            || lower.contains("dns")
            || Self::is_cm_connect_remote_transport_disconnect(err)
    }

    pub fn record_node_success(&self, fp: &str, now_ms: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::record_node_success_locked(&mut st, fp, now_ms);
    }

    fn record_node_success_locked(st: &mut RouterState, fp: &str, now_ms: i64) {
        if let Some(entry) = st.nodes.get_mut(fp) {
            entry.last_success_at_ms = Some(now_ms);
            entry.recent_failures_by_profile.clear();
            if entry.quarantined_until_ms.is_none() && !entry.pending_reprobe {
                entry.pending_reprobe = false;
            }
        }
    }

    /// Returns the monotonic per-account connect success generation (default `0`).
    pub fn account_connect_success_gen(&self, steam_id: &str) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .connect_success_gen
            .get(steam_id)
            .copied()
            .unwrap_or(0)
    }

    /// Marks an external `AccountNetworkStore` binding mutation (e.g. `run_proxy_self_heal`) as
    /// in flight; call `guard.mark_synced()` ONLY after `sync_bindings_from_store` succeeds.
    pub fn begin_external_binding_sync(&self) -> ExternalBindingSyncGuard {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.external_binding_sync_in_flight = st.external_binding_sync_in_flight.saturating_add(1);
        st.external_binding_sync_seq = st.external_binding_sync_seq.saturating_add(1);
        st.external_bindings_dirty = true;
        let started_seq = st.external_binding_sync_seq;
        ExternalBindingSyncGuard {
            state: Arc::clone(&self.state),
            started_seq,
            synced: false,
        }
    }

    /// Synchronizes externally persisted account bindings (e.g. after `run_proxy_self_heal`) into
    /// `committed_bindings` and in-memory occupancy under `commit_lock`, preventing stale
    /// `committed_bindings` revisions from rejecting healthy post-heal connect ACKs.
    pub async fn sync_bindings_from_store(
        &self,
        bindings: &HashMap<String, (String, i64)>,
    ) {
        let _commit = self.commit_lock.lock().await;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for (steam_id, (fp, rev)) in bindings {
            let norm_rev = (*rev).max(1);
            let should_update = st
                .committed_bindings
                .get(steam_id)
                .is_none_or(|(_, cur_rev)| norm_rev >= (*cur_rev).max(1));
            if should_update {
                Self::apply_authoritative_binding_locked(&mut st, steam_id, fp, norm_rev);
            }
        }
        if st.external_binding_sync_in_flight == 0 {
            st.external_bindings_dirty = false;
        }
    }

    #[doc(hidden)]
    pub async fn lock_commit_for_test(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.commit_lock).lock_owned().await
    }

    fn apply_authoritative_binding_locked(
        st: &mut RouterState,
        steam_id: &str,
        auth_fp: &str,
        auth_rev: i64,
    ) {
        let fp = auth_fp.trim();
        let rev = auth_rev.max(1);
        if !fp.is_empty() {
            st.committed_bindings
                .insert(steam_id.to_string(), (fp.to_string(), rev));
            let m_key = format!("m-{steam_id}");
            for key in [steam_id.to_string(), m_key] {
                if let Some(old_fp) = st.profile_to_fp.get(&key).cloned() {
                    if old_fp != fp {
                        st.profile_to_fp.insert(key.clone(), fp.to_string());
                        if let Some(old_entry) = st.nodes.get_mut(&old_fp) {
                            old_entry.active_profiles.remove(&key);
                        }
                        if let Some(new_entry) = st.nodes.get_mut(fp) {
                            new_entry.active_profiles.insert(key);
                        }
                    }
                }
            }
        }
    }

    /// Pure in-memory O(1) connect success recorder: checks against in-memory `committed_bindings`
    /// without blocking on `commit_lock` or running DPAPI `AccountNetworkStore::load()` on every
    /// ticket/presence call. Returns `Ok(false)` ONLY when in-memory `committed_bindings` proves a
    /// strictly newer revision already migrated `steam_id` away to a different fingerprint.
    pub async fn record_account_connect_success(
        &self,
        steam_id: &str,
        expected_fp: &str,
        expected_revision: Option<i64>,
        now_ms: i64,
    ) -> std::result::Result<bool, String> {
        let fp = expected_fp.trim();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((bound_fp, bound_rev)) = st.committed_bindings.get(steam_id) {
            let b_rev = (*bound_rev).max(1);
            if let Some(exp_r) = expected_revision {
                let e_rev = exp_r.max(1);
                if e_rev < b_rev {
                    return Ok(false);
                }
                if e_rev == b_rev && !fp.is_empty() && !bound_fp.is_empty() && bound_fp != fp {
                    return Ok(false);
                }
                if e_rev > b_rev && !fp.is_empty() {
                    // External writer (e.g. proxy_heal) bumped revision ahead of in-memory cache;
                    // adopt the newer authoritative `(fp, e_rev)` cleanly in memory.
                    Self::apply_authoritative_binding_locked(&mut st, steam_id, fp, e_rev);
                }
            } else if !fp.is_empty() && !bound_fp.is_empty() && bound_fp != fp {
                return Ok(false);
            }
        }
        let gen_entry = st
            .connect_success_gen
            .entry(steam_id.to_string())
            .or_insert(0);
        *gen_entry = gen_entry.saturating_add(1);
        if !fp.is_empty() {
            Self::record_node_success_locked(&mut st, fp, now_ms);
        }
        Ok(true)
    }

    pub fn has_recent_success(&self, fp: &str, now_ms: i64, window_ms: i64) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.nodes
            .get(fp)
            .and_then(|e| e.last_success_at_ms)
            .is_some_and(|ts| now_ms.saturating_sub(ts) <= window_ms)
    }

    /// Returns `(reprobe_fps, unhealthy_node_count, stranded_active_accounts)` for nodes currently
    /// quarantined or awaiting re-probe in memory, allowing `proxy_heal` to separate trigger
    /// thresholds from priority re-probe targets (avoiding 10-minute storms on idle dead nodes).
    pub fn unhealthy_health_summary(&self, now_ms: i64) -> (Vec<String>, usize, usize) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut fps = Vec::new();
        let mut unhealthy_nodes = 0usize;
        let mut stranded_accounts = 0usize;
        for entry in st.nodes.values_mut() {
            if entry
                .quarantined_until_ms
                .is_some_and(|until| now_ms >= until)
            {
                entry.quarantined_until_ms = None;
                entry.pending_reprobe = true;
            }
            if entry.quarantined_until_ms.is_some() || entry.pending_reprobe {
                unhealthy_nodes += 1;
                stranded_accounts += entry.active_profiles.len();
                fps.push(entry.node.clash_fingerprint.clone());
            }
        }
        (fps, unhealthy_nodes, stranded_accounts)
    }

    /// Reconciles disk probe health from `proxy_heal` back into the live memory router:
    /// clears `quarantined` / `pending_reprobe` ONLY when a fresh disk verification succeeded
    /// after `heal_started_at_ms` and after the node's latest in-memory quarantine event.
    pub fn sync_health_from_store(
        &self,
        ready_meta: &HashMap<String, (String, Option<String>, Option<u64>, i64)>,
        unhealthy_fps: &HashSet<String>,
        heal_started_at_ms: i64,
        now_ms: i64,
    ) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for (fp, entry) in st.nodes.iter_mut() {
            if let Some((proxy_id, exit_ip, lat, verified_at_ms)) = ready_meta.get(fp) {
                entry.node.proxy_id = Some(proxy_id.clone());
                if exit_ip.is_some() {
                    entry.node.exit_ip = exit_ip.clone();
                }
                if lat.is_some() {
                    entry.node.latency_ms = *lat;
                }
                let freshest_quarantine = entry.quarantined_at_ms.unwrap_or(0);
                if *verified_at_ms >= heal_started_at_ms && *verified_at_ms > freshest_quarantine {
                    entry.quarantined_until_ms = None;
                    entry.quarantined_at_ms = None;
                    entry.pending_reprobe = false;
                    entry.recent_failures_by_profile.clear();
                }
            } else if unhealthy_fps.contains(fp) {
                entry.quarantined_until_ms = Some(now_ms.saturating_add(NODE_QUARANTINE_DURATION_MS));
                entry.quarantined_at_ms = Some(now_ms);
                entry.pending_reprobe = false;
            }
        }
    }

    /// Resolves an active resident local proxy URL for `clash_fingerprint` so market/reprice/sales
    /// tasks can reuse the already-running resident Mihomo listeners without spawning extra cores.
    pub fn resolve_active_proxy_spec(&self, fp: &str) -> Option<(ProxySpec, Option<Arc<ResidentClashGroup>>)> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = st.nodes.get(fp)?;
        let group = match &entry.group {
            Some(w) => Some(w.upgrade()?),
            None => None,
        };
        Some((entry.node.proxy_spec.clone(), group))
    }

    /// Resolves an active resident local proxy URL by selector (`"fp:<hex>"`, raw fingerprint,
    /// `"{fp}\n{fallback_label}"` composite selector from `resolve_account_proxy_binding`, or unique node label).
    pub fn resolve_active_proxy_for_selector(
        &self,
        selector: &str,
    ) -> Option<(ProxySpec, Option<Arc<ResidentClashGroup>>)> {
        let (spec, group, _) = self.resolve_active_proxy_with_fp_for_selector(selector)?;
        Some((spec, group))
    }

    /// Resolves `(ProxySpec, group_lease, authoritative_clash_fp)` for `selector`, returning the
    /// exact `st.nodes` fingerprint key (never a `fp:` prefix or stale pre-rotation selector).
    pub fn resolve_active_proxy_with_fp_for_selector(
        &self,
        selector: &str,
    ) -> Option<(ProxySpec, Option<Arc<ResidentClashGroup>>, String)> {
        let mut lines = selector
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let primary = lines.next()?;
        let fp_target = primary.strip_prefix("fp:").unwrap_or(primary);
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let find_unique_label = |label: &str| {
            let mut matched = None;
            for entry in st.nodes.values() {
                if entry.node.label == label {
                    if matched.is_some() {
                        return None;
                    }
                    matched = Some(entry);
                }
            }
            matched
        };
        let entry = st
            .nodes
            .get(fp_target)
            .or_else(|| {
                st.nodes
                    .values()
                    .find(|e| e.node.clash_fingerprint == fp_target)
            })
            .or_else(|| find_unique_label(primary))
            .or_else(|| {
                for fallback in lines {
                    let fb_fp = fallback.strip_prefix("fp:").unwrap_or(fallback);
                    if let Some(found) = st
                        .nodes
                        .get(fb_fp)
                        .or_else(|| st.nodes.values().find(|e| e.node.clash_fingerprint == fb_fp))
                        .or_else(|| find_unique_label(fallback))
                    {
                        return Some(found);
                    }
                }
                None
            })?;
        let group = match &entry.group {
            Some(w) => Some(w.upgrade()?),
            None => None,
        };
        Some((
            entry.node.proxy_spec.clone(),
            group,
            entry.node.clash_fingerprint.clone(),
        ))
    }

    /// Hot-updates loopback proxy specs after a Mihomo watchdog restart reassigns ports.
    pub fn update_proxy_specs(&self, updated: &HashMap<String, ProxySpec>) {
        if updated.is_empty() {
            return;
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for (fp, spec) in updated {
            if let Some(entry) = st.nodes.get_mut(fp) {
                entry.node.proxy_spec = spec.clone();
            }
        }
    }

    /// Inserts or updates nodes recovered from a previously failed bootstrap chunk,
    /// restoring their initial `profile -> fingerprint` occupancy so per-exit limits stay accurate.
    pub fn register_recovered_nodes(
        &self,
        nodes: Vec<ResidentProxyNode>,
        profile_bindings: &[(String, String)],
    ) {
        if nodes.is_empty() {
            return;
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut registered_fps: HashSet<String> = HashSet::new();
        for mut node in nodes {
            if node.region.is_none() {
                node.region = extract_region_prefix(&node.label);
            }
            let fp = node.clash_fingerprint.clone();
            registered_fps.insert(fp.clone());
            if let Some(entry) = st.nodes.get_mut(&fp) {
                entry.node.proxy_spec = node.proxy_spec;
                if entry.node.proxy_id.is_none() && node.proxy_id.is_some() {
                    entry.node.proxy_id = node.proxy_id;
                }
                if entry.node.exit_ip.is_none() && node.exit_ip.is_some() {
                    entry.node.exit_ip = node.exit_ip;
                }
                if entry.node.region.is_none() && node.region.is_some() {
                    entry.node.region = node.region;
                }
                if entry.node.latency_ms.is_none() && node.latency_ms.is_some() {
                    entry.node.latency_ms = node.latency_ms;
                }
            } else {
                st.nodes.insert(
                    fp,
                    NodeRuntimeEntry {
                        node,
                        group: None,
                        active_profiles: BTreeSet::new(),
                        reserved_profiles: BTreeSet::new(),
                        recent_failures_by_profile: HashMap::new(),
                        quarantined_until_ms: None,
                        quarantined_at_ms: None,
                        pending_reprobe: false,
                        last_success_at_ms: None,
                    },
                );
            }
        }
        for (profile, fp) in profile_bindings {
            if !registered_fps.contains(fp) {
                continue;
            }
            // Only restore the bootstrap binding when the profile has NOT already moved to a newer exit.
            if !st.profile_to_fp.contains_key(profile) {
                st.profile_to_fp.insert(profile.clone(), fp.clone());
                if let Some(entry) = st.nodes.get_mut(fp) {
                    entry.active_profiles.insert(profile.clone());
                }
            }
        }
    }

    /// Picks up to `count` healthy distinct-exit peer proxies for Local Outage Guard verification.
    pub fn pick_peer_probe_specs(
        &self,
        exclude_fp: &str,
        exclude_exit: Option<&str>,
        count: usize,
        now_ms: i64,
    ) -> Vec<ProxySpec> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut seen_exits: HashSet<String> = HashSet::new();
        let resolved_exclude_exit = exclude_exit.or_else(|| {
            st.nodes
                .get(exclude_fp)
                .and_then(|e| e.node.exit_ip.as_deref())
        });
        if let Some(ex) = resolved_exclude_exit {
            seen_exits.insert(ex.to_string());
        }
        let mut candidates: Vec<&NodeRuntimeEntry> = st
            .nodes
            .iter()
            .filter(|(fp, e)| {
                fp.as_str() != exclude_fp
                    && e.node.exit_ip.is_some()
                    && !e.pending_reprobe
                    && e.quarantined_until_ms.is_none_or(|until| now_ms >= until)
                    && e.group.as_ref().is_none_or(|g| g.strong_count() > 0)
            })
            .map(|(_, e)| e)
            .collect();
        // Prefer peers with recent success or lower probe latency.
        candidates.sort_by_key(|e| {
            let has_recent = e.last_success_at_ms.is_some_and(|ts| now_ms.saturating_sub(ts) <= 300_000);
            (!has_recent, e.node.latency_ms.unwrap_or(5_000))
        });
        let mut specs = Vec::with_capacity(count);
        for e in candidates {
            if specs.len() >= count {
                break;
            }
            if let Some(ex) = e.node.exit_ip.as_deref() {
                if !seen_exits.insert(ex.to_string()) {
                    continue;
                }
            }
            specs.push(e.node.proxy_spec.clone());
        }
        specs
    }

    /// Returns whether `current_fp` would reach quarantine threshold on the next transport error,
    /// along with its exit IP, so the caller can run a non-blocking Local Outage Guard check first.
    pub fn would_quarantine_node(&self, profile: &str, current_fp: &str, err_summary: &str, now_ms: i64) -> Option<Option<String>> {
        if !Self::is_node_transport_evidence(err_summary) {
            return None;
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let cur = st.nodes.get(current_fp)?;
        if cur.quarantined_until_ms.is_some() {
            return None;
        }
        let mut distinct_count = 0usize;
        let mut profile_repeats = 0u32;
        let mut seen_profile = false;
        for (k, (ts, count)) in &cur.recent_failures_by_profile {
            if now_ms.saturating_sub(*ts) <= NODE_FAILURE_WINDOW_MS {
                distinct_count += 1;
                if k == profile {
                    seen_profile = true;
                    profile_repeats = *count;
                }
            }
        }
        if !seen_profile {
            distinct_count += 1;
        }
        let next_repeats = profile_repeats.saturating_add(1);
        if distinct_count >= NODE_QUARANTINE_THRESHOLD
            || (cur.active_profiles.len() <= 1
                && next_repeats >= SINGLE_PROFILE_NODE_QUARANTINE_THRESHOLD)
        {
            Some(cur.node.exit_ip.clone())
        } else {
            None
        }
    }

    /// Marks `fp` quarantined immediately in memory (e.g. when a pre-migration target live check fails).
    pub fn quarantine_node_in_memory(&self, fp: &str, now_ms: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let unquarantined_others = st
            .nodes
            .iter()
            .filter(|(k, e)| {
                k.as_str() != fp
                    && !e.pending_reprobe
                    && e.quarantined_until_ms.is_none_or(|until| now_ms >= until)
            })
            .count();
        if unquarantined_others >= MIN_UNQUARANTINED_NODES {
            if let Some(entry) = st.nodes.get_mut(fp) {
                entry.quarantined_until_ms = Some(now_ms.saturating_add(NODE_QUARANTINE_DURATION_MS));
                entry.quarantined_at_ms = Some(now_ms);
            }
        }
    }

    /// Records a transport failure on `current_fp` for `profile` and uniformly migrates `profile`
    /// to the least-loaded healthy alternative node (respecting per-account migration cooldown).
    pub fn report_failure_and_migrate(
        &self,
        profile: &str,
        current_fp: &str,
        err_summary: &str,
        now_ms: i64,
    ) -> Option<MigratedProxyRoute> {
        self.report_failure_and_migrate_with_policy(profile, current_fp, err_summary, now_ms, false)
    }

    pub fn report_failure_and_migrate_with_policy(
        &self,
        profile: &str,
        current_fp: &str,
        err_summary: &str,
        now_ms: i64,
        skip_quarantine_for_local_outage: bool,
    ) -> Option<MigratedProxyRoute> {
        self.report_failure_and_migrate_with_exclusions(
            profile,
            current_fp,
            err_summary,
            now_ms,
            skip_quarantine_for_local_outage,
            &HashSet::new(),
            None,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn pick_migration_candidate_locked(
        &self,
        st: &mut RouterState,
        profile: &str,
        current_fp: &str,
        err_summary: &str,
        now_ms: i64,
        skip_quarantine_for_local_outage: bool,
        excluded_fps: &HashSet<String>,
        exit_occupancy: Option<&HashMap<String, (usize, bool)>>,
        source_independent: bool,
    ) -> Option<MigratedProxyRoute> {
        if st.nodes.len() < 2 {
            return None;
        }
        if st
            .account_cooldown_until_ms
            .get(profile)
            .is_some_and(|until| now_ms < *until)
        {
            return None;
        }
        if Self::record_exit_transport_failure_locked(st, current_fp, now_ms) {
            return None;
        }
        let outage_guard_epoch = st.outage_guard_epoch;

        // 1. Transition expired quarantines to `pending_reprobe` (never blindly re-admit dead nodes
        //    without verification!) & record failure on current_fp.
        for entry in st.nodes.values_mut() {
            if entry
                .quarantined_until_ms
                .is_some_and(|until| now_ms >= until)
            {
                entry.quarantined_until_ms = None;
                entry.pending_reprobe = true;
            }
        }

        let node_evidence = !skip_quarantine_for_local_outage
            && Self::is_node_transport_evidence(err_summary);
        let (
            from_proxy_id,
            from_label,
            from_exit,
            from_region,
            failure_count,
            single_profile_repeats,
            is_sole_active_profile,
        ) = {
            let cur = st.nodes.get_mut(current_fp)?;
            cur.recent_failures_by_profile
                .retain(|_, (ts, _)| now_ms.saturating_sub(*ts) <= NODE_FAILURE_WINDOW_MS);
            if node_evidence && excluded_fps.is_empty() {
                let entry = cur
                    .recent_failures_by_profile
                    .entry(profile.to_string())
                    .or_insert((now_ms, 0));
                entry.0 = now_ms;
                entry.1 = entry.1.saturating_add(1);
            }
            let repeats = cur
                .recent_failures_by_profile
                .get(profile)
                .map_or(0, |(_, count)| *count);
            (
                cur.node.proxy_id.clone(),
                cur.node.label.clone(),
                cur.node.exit_ip.clone(),
                cur.node.region.clone(),
                cur.recent_failures_by_profile.len(),
                repeats,
                cur.active_profiles.len() <= 1,
            )
        };

        // 2. Quarantine the unstable node if it hit threshold (multi-account distinct profiles OR
        //    repeated failures from the sole account on a 1-account node) and enough healthy nodes remain.
        let unquarantined_others = st
            .nodes
            .iter()
            .filter(|(fp, e)| {
                fp.as_str() != current_fp
                    && e.quarantined_until_ms.is_none()
                    && !e.pending_reprobe
            })
            .count();
        let hit_quarantine_threshold = failure_count >= NODE_QUARANTINE_THRESHOLD
            || (is_sole_active_profile
                && single_profile_repeats >= SINGLE_PROFILE_NODE_QUARANTINE_THRESHOLD);
        let mut node_quarantined = false;
        if node_evidence
            && hit_quarantine_threshold
            && unquarantined_others >= MIN_UNQUARANTINED_NODES
        {
            if let Some(cur) = st.nodes.get_mut(current_fp) {
                cur.quarantined_until_ms =
                    Some(now_ms.saturating_add(NODE_QUARANTINE_DURATION_MS));
                cur.quarantined_at_ms = Some(now_ms);
                node_quarantined = true;
            }
        }

        // Compute aggregate per-exit load (active + in-flight probe reservations) so zero-load nodes
        // sharing an occupied/exclusive exit IP are never ranked ahead of genuinely free exits.
        let mut in_mem_exit_loads: HashMap<&str, usize> = HashMap::new();
        for entry in st.nodes.values() {
            if let Some(exit) = entry.node.exit_ip.as_deref().filter(|s| !s.is_empty()) {
                *in_mem_exit_loads.entry(exit).or_insert(0) +=
                    entry.active_profiles.len() + entry.reserved_profiles.len();
            }
        }
        let max_cap = self.source.as_ref().and_then(|s| s.max_accounts_per_exit);
        let candidate_exit_allowed = |e: &NodeRuntimeEntry, require_empty_for_indep: bool| -> bool {
            if excluded_fps.contains(&e.node.clash_fingerprint) {
                return false;
            }
            if let Some(exit) = e.node.exit_ip.as_deref().filter(|s| !s.is_empty()) {
                if let Some(&(occ_load, occ_exclusive)) =
                    exit_occupancy.and_then(|m| m.get(exit))
                {
                    if occ_exclusive
                        || (require_empty_for_indep && occ_load > 0)
                        || max_cap.is_some_and(|cap| occ_load >= cap)
                    {
                        return false;
                    }
                }
                let mem_load = in_mem_exit_loads.get(exit).copied().unwrap_or(0);
                if (require_empty_for_indep && mem_load > 0)
                    || max_cap.is_some_and(|cap| mem_load >= cap)
                {
                    return false;
                }
            }
            true
        };
        let effective_load = |e: &NodeRuntimeEntry| -> usize {
            let node_load = e.active_profiles.len() + e.reserved_profiles.len();
            let exit = e.node.exit_ip.as_deref().filter(|s| !s.is_empty());
            let mem_exit_load = exit
                .and_then(|ip| in_mem_exit_loads.get(ip).copied())
                .unwrap_or(0);
            let store_exit_load = exit
                .and_then(|ip| exit_occupancy.and_then(|m| m.get(ip)).map(|(l, _)| *l))
                .unwrap_or(0);
            node_load.max(mem_exit_load).max(store_exit_load)
        };

        // 3. Pick least-loaded, latency-aware healthy candidate (uniform balancing + gentle same-region preference).
        let mut demote_allocation_to_shared = false;
        let mut eligible: Vec<&NodeRuntimeEntry> = st
            .nodes
            .iter()
            .filter(|(fp, e)| {
                fp.as_str() != current_fp
                    && e.node.proxy_id.is_some()
                    && e.group.as_ref().is_none_or(|g| g.strong_count() > 0)
                    && e.quarantined_until_ms.is_none()
                    && !e.pending_reprobe
                    && candidate_exit_allowed(e, source_independent)
                    && (from_exit.is_none() || e.node.exit_ip != from_exit)
            })
            .map(|(_, e)| e)
            .collect();
        // If an `independent` account cannot find ANY empty healthy alternative exit, fall back
        // to the least-loaded non-exclusive shared healthy exit (and demote its own allocation
        // to `shared` on persist) instead of stranding the account permanently on a dead node.
        if eligible.is_empty() && source_independent {
            eligible = st
                .nodes
                .iter()
                .filter(|(fp, e)| {
                    fp.as_str() != current_fp
                        && e.node.proxy_id.is_some()
                        && e.group.as_ref().is_none_or(|g| g.strong_count() > 0)
                        && e.quarantined_until_ms.is_none()
                        && !e.pending_reprobe
                        && candidate_exit_allowed(e, false)
                        && (from_exit.is_none() || e.node.exit_ip != from_exit)
                })
                .map(|(_, e)| e)
                .collect();
            if !eligible.is_empty() {
                demote_allocation_to_shared = true;
            }
        }
        // Fallback if exit deduplication filtered everything out: allow any unquarantined other node
        // that is still not excluded and respects other accounts' exclusivity & exit capacity.
        if eligible.is_empty() {
            eligible = st
                .nodes
                .iter()
                .filter(|(fp, e)| {
                    fp.as_str() != current_fp
                        && e.node.proxy_id.is_some()
                        && e.group.as_ref().is_none_or(|g| g.strong_count() > 0)
                        && e.quarantined_until_ms.is_none()
                        && !e.pending_reprobe
                        && candidate_exit_allowed(e, source_independent)
                })
                .map(|(_, e)| e)
                .collect();
        }
        if eligible.is_empty() && source_independent {
            eligible = st
                .nodes
                .iter()
                .filter(|(fp, e)| {
                    fp.as_str() != current_fp
                        && e.node.proxy_id.is_some()
                        && e.group.as_ref().is_none_or(|g| g.strong_count() > 0)
                        && e.quarantined_until_ms.is_none()
                        && !e.pending_reprobe
                        && candidate_exit_allowed(e, false)
                })
                .map(|(_, e)| e)
                .collect();
            if !eligible.is_empty() {
                demote_allocation_to_shared = true;
            }
        }
        if eligible.is_empty() {
            return None;
        }

        let min_load = eligible
            .iter()
            .map(|e| effective_load(e))
            .min()
            .unwrap_or(0);
        let cursor = st.rr_cursor;
        let n_elig = eligible.len().max(1) as u64;

        let chosen_fp = eligible
            .iter()
            .enumerate()
            .min_by_key(|(idx, e)| {
                let load = effective_load(e);
                let same_region = from_region.is_some()
                    && e.node.region == from_region
                    && load <= min_load.saturating_add(1);
                let region_penalty = if same_region { 0u8 } else { 1u8 };
                let fail_penalty = e
                    .recent_failures_by_profile
                    .values()
                    .filter(|(ts, _)| now_ms.saturating_sub(*ts) <= NODE_FAILURE_WINDOW_MS)
                    .count();
                // Bucket probe latency into 600ms tiers (<1200ms fast Asia IEPL beats 1800ms+ slow exits on equal load).
                let latency_tier = e.node.latency_ms.map_or(2u64, |ms| (ms / 600).min(10));
                let rotated_tiebreak =
                    ((*idx as u64).wrapping_add(n_elig - (cursor % n_elig))) % n_elig;
                (load, fail_penalty, latency_tier, region_penalty, rotated_tiebreak)
            })
            .map(|(_, e)| e.node.clash_fingerprint.clone())?;

        st.rr_cursor = st.rr_cursor.wrapping_add(1);

        let group = match &st.nodes.get(&chosen_fp)?.group {
            Some(group) => Some(group.upgrade()?),
            None => None,
        };
        let recent_count = st
            .account_recent_migrations
            .get(profile)
            .map_or(0, |burst| {
                burst
                    .iter()
                    .filter(|ts| now_ms.saturating_sub(**ts) <= ACCOUNT_MIGRATION_BURST_WINDOW_MS)
                    .count()
            });
        let suppress_fast_retry = recent_count + 1 >= ACCOUNT_MIGRATION_BURST_LIMIT;
        let dest = st.nodes.get(&chosen_fp)?;
        let short_err: String = err_summary.chars().take(120).collect();
        Some(MigratedProxyRoute {
            from_proxy_id,
            from_fp: current_fp.to_string(),
            from_label,
            to_proxy_id: dest.node.proxy_id.clone(),
            to_fp: dest.node.clash_fingerprint.clone(),
            to_label: dest.node.label.clone(),
            to_spec: dest.node.proxy_spec.clone(),
            to_exit_ip: dest.node.exit_ip.clone(),
            expected_source_revision: None,
            expected_connect_success_gen: None,
            verified_target_exit: None,
            outage_guard_epoch: Some(outage_guard_epoch),
            demote_allocation_to_shared,
            node_quarantined,
            node_failure_count: failure_count,
            suppress_fast_retry,
            reason: format!("auto_migrate_on_transport_error: {short_err}"),
            group,
        })
    }

    fn commit_migration_in_memory_locked(
        st: &mut RouterState,
        profile: &str,
        current_fp: &str,
        chosen_fp: &str,
        now_ms: i64,
    ) {
        if let Some(old_fp) = st
            .profile_to_fp
            .insert(profile.to_string(), chosen_fp.to_string())
        {
            if let Some(old_entry) = st.nodes.get_mut(&old_fp) {
                old_entry.active_profiles.remove(profile);
            }
        } else if let Some(cur_entry) = st.nodes.get_mut(current_fp) {
            cur_entry.active_profiles.remove(profile);
        }

        let burst = st
            .account_recent_migrations
            .entry(profile.to_string())
            .or_default();
        burst.retain(|ts| now_ms.saturating_sub(*ts) <= ACCOUNT_MIGRATION_BURST_WINDOW_MS);
        burst.push(now_ms);
        st.account_cooldown_until_ms.insert(
            profile.to_string(),
            now_ms.saturating_add(ACCOUNT_MIGRATION_COOLDOWN_MS),
        );

        if let Some(dest) = st.nodes.get_mut(chosen_fp) {
            dest.reserved_profiles.remove(profile);
            dest.active_profiles.insert(profile.to_string());
        }
    }

    /// Cancellation-safe two-phase candidate reservation for async target probing.
    /// Keeps `profile_to_fp`, `active_profiles`, and cooldown untouched until
    /// `MigrationReservation::persist_and_commit` atomically persists to disk. Dropping the
    /// returned guard (e.g. if the async probe future is cancelled) automatically clears
    /// the capacity reservation.
    #[allow(clippy::too_many_arguments)]
    pub async fn reserve_failure_migration_with_exclusions(
        self: &Arc<Self>,
        profile: &str,
        current_fp: &str,
        err_summary: &str,
        now_ms: i64,
        skip_quarantine_for_local_outage: bool,
        excluded_fps: &HashSet<String>,
        exit_occupancy: Option<&HashMap<String, (usize, bool)>>,
        source_independent: bool,
    ) -> Option<MigrationReservation> {
        if Self::is_ambiguous_cm_zero_result(err_summary)
            || Self::is_local_broker_ipc_error(err_summary)
        {
            return None;
        }
        let _commit = self.commit_lock.lock().await;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let route = self.pick_migration_candidate_locked(
            &mut st,
            profile,
            current_fp,
            err_summary,
            now_ms,
            skip_quarantine_for_local_outage,
            excluded_fps,
            exit_occupancy,
            source_independent,
        )?;
        let dest = st.nodes.get_mut(&route.to_fp)?;
        dest.reserved_profiles.insert(profile.to_string());
        Some(MigrationReservation {
            router: Arc::clone(self),
            profile: profile.to_string(),
            route,
            active: true,
        })
    }

    /// Synchronous immediate-commit selection (retained for direct in-memory routing tests;
    /// async probe callers MUST use `reserve_failure_migration_with_exclusions` so cancelled
    /// probes never leak uncommitted in-memory swaps).
    #[allow(clippy::too_many_arguments)]
    pub fn report_failure_and_migrate_with_exclusions(
        &self,
        profile: &str,
        current_fp: &str,
        err_summary: &str,
        now_ms: i64,
        skip_quarantine_for_local_outage: bool,
        excluded_fps: &HashSet<String>,
        exit_occupancy: Option<&HashMap<String, (usize, bool)>>,
        source_independent: bool,
    ) -> Option<MigratedProxyRoute> {
        if Self::is_ambiguous_cm_zero_result(err_summary)
            || Self::is_local_broker_ipc_error(err_summary)
        {
            return None;
        }
        // Sync test / `spawn_blocking` helper: use `try_lock` fast path and `blocking_lock` only
        // when contended outside Tokio async worker threads.
        let _commit = match self.commit_lock.try_lock() {
            Ok(g) => g,
            Err(_) => self.commit_lock.blocking_lock(),
        };
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let route = self.pick_migration_candidate_locked(
            &mut st,
            profile,
            current_fp,
            err_summary,
            now_ms,
            skip_quarantine_for_local_outage,
            excluded_fps,
            exit_occupancy,
            source_independent,
        )?;
        Self::commit_migration_in_memory_locked(&mut st, profile, current_fp, &route.to_fp, now_ms);
        Some(route)
    }

    pub fn rollback_migration(&self, profile: &str, route: &MigratedProxyRoute) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.profile_to_fp.get(profile) != Some(&route.to_fp) {
            return;
        }
        if let Some(node) = st.nodes.get_mut(&route.to_fp) {
            node.active_profiles.remove(profile);
        }
        if let Some(node) = st.nodes.get_mut(&route.from_fp) {
            node.active_profiles.insert(profile.to_string());
        }
        st.profile_to_fp
            .insert(profile.to_string(), route.from_fp.clone());
        // Clear cooldown & pop the rolled-back attempt so an immediate re-pick after a rejected
        // destination still works cleanly without locking out the account.
        st.account_cooldown_until_ms.remove(profile);
        if let Some(burst) = st.account_recent_migrations.get_mut(profile) {
            burst.pop();
        }
    }

    /// Marks any in-memory node whose managed `proxy_id` is absent from `eligible_proxy_ids`
    /// as quarantined so subsequent `report_failure_and_migrate` calls never repeatedly pick
    /// stale load-0 nodes that `proxyHeal` already marked failed/quarantined on disk.
    fn sync_ineligible_destinations(&self, eligible_proxy_ids: &HashSet<String>, now_ms: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let until = now_ms.saturating_add(NODE_QUARANTINE_DURATION_MS);
        for entry in st.nodes.values_mut() {
            let still_eligible = entry
                .node
                .proxy_id
                .as_deref()
                .is_some_and(|id| eligible_proxy_ids.contains(id));
            if !still_eligible {
                entry.quarantined_until_ms = Some(
                    entry
                        .quarantined_until_ms
                        .map_or(until, |prev| prev.max(until)),
                );
            }
        }
    }

    /// Persists a single-account migration to `account-network.dpapi.json`.
    /// Serialized via `persist_lock` + `commit_lock` (shared with multi-exit outage pause
    /// registration) and executed off Tokio worker threads via `spawn_blocking`.
    pub async fn persist_migration_to_store(
        &self,
        steam_id: &str,
        route: &MigratedProxyRoute,
        now_ms: i64,
    ) -> std::result::Result<(), String> {
        self.persist_migration_to_store_internal(steam_id, route, now_ms, None)
            .await
    }

    async fn persist_migration_to_store_internal(
        &self,
        steam_id: &str,
        route: &MigratedProxyRoute,
        now_ms: i64,
        publish_profile: Option<&str>,
    ) -> std::result::Result<(), String> {
        let Some(to_proxy_id) = route.to_proxy_id.clone() else {
            return Err("resident migration has no managed destination binding".into());
        };
        let _guard = self.persist_lock.lock().await;
        // Acquire async `commit_lock` BEFORE entering `spawn_blocking` and move the
        // `OwnedMutexGuard<()>` into the blocking closure so Tokio worker threads never block
        // synchronously while the full critical section stays serialized.
        let commit_guard = Arc::clone(&self.commit_lock).lock_owned().await;
        let data_dir = self.data_dir.clone();
        let steam_id = steam_id.to_string();
        let from_proxy_id = route.from_proxy_id.clone();
        let from_fp = route.from_fp.clone();
        let to_fp = route.to_fp.clone();
        let expected_source_revision = route.expected_source_revision;
        let expected_connect_success_gen = route.expected_connect_success_gen;
        let verified_target_exit = route.verified_target_exit.clone();
        let expected_outage_epoch = route.outage_guard_epoch;
        let demote_allocation_to_shared = route.demote_allocation_to_shared;
        let state_for_commit = Arc::clone(&self.state);
        let publish_profile = publish_profile.map(str::to_string);
        #[cfg(test)]
        let test_hook = Arc::clone(&self.test_before_atomic_save_hook);
        let max_accounts_per_exit = self.source.as_ref().and_then(|s| s.max_accounts_per_exit);
        let reason = route.reason.clone();

        let outcome = tokio::task::spawn_blocking(move || {
            // Hold `commit_guard` continuously across the final outage-guard check,
            // `AccountNetworkStore::update` atomic save, AND in-memory route publication so a
            // concurrent multi-exit outage pause can NEVER race between check and disk save.
            let _commit_guard = commit_guard;
            let store = AccountNetworkStore::new(&data_dir);
            let res = store
                .update(|data| {
                    // Re-check Multi-Exit Outage Guard ONLY when target was NOT freshly verified by
                    // an external live probe (`verified_target_exit.is_none()`): a target node that
                    // just passed live Steam CM WS + Traymon probing already disproves local outage.
                    {
                        let st = state_for_commit.lock().unwrap_or_else(|e| e.into_inner());
                        if verified_target_exit.is_none() {
                            let paused = st
                                .migration_paused_until_ms
                                .is_some_and(|until| now_ms < until);
                            let epoch_advanced = expected_outage_epoch
                                .is_some_and(|ep| ep != st.outage_guard_epoch);
                            if paused || epoch_advanced {
                                return (
                                    Err((
                                        "multi-exit local outage guard paused migrations".to_string(),
                                        None,
                                    )),
                                    false,
                                );
                            }
                        }
                        if let Some(expected_gen) = expected_connect_success_gen {
                            let current_gen = st
                                .connect_success_gen
                                .get(&steam_id)
                                .copied()
                                .unwrap_or(0);
                            if current_gen != expected_gen {
                                return (
                                    Err((
                                        "resident migration aborted: account reconnected on current route"
                                            .to_string(),
                                        None,
                                    )),
                                    false,
                                );
                            }
                        }
                    }
                    if !data.failover.enabled || data.failover.interrupted {
                        return (
                            Err((
                                "automatic proxy failover is disabled or interrupted".to_string(),
                                None,
                            )),
                            false,
                        );
                    }
                    let Some(to_proxy) = data.find_proxy(&to_proxy_id).filter(|p| {
                        p.is_healthy_for_failover() && !data.is_public_proxy(p)
                    }) else {
                        let eligible_ids: HashSet<String> = data
                            .proxies
                            .iter()
                            .filter(|p| p.is_healthy_for_failover() && !data.is_public_proxy(p))
                            .map(|p| p.id.clone())
                            .collect();
                        return (
                            Err((
                                "resident migration destination is no longer eligible".to_string(),
                                Some(eligible_ids),
                            )),
                            false,
                        );
                    };
                    if to_proxy.source.starts_with("clash")
                        && !to_fp.is_empty()
                        && to_proxy.clash_fingerprint.as_deref() != Some(to_fp.as_str())
                    {
                        return (
                            Err((
                                "resident migration destination fingerprint changed".to_string(),
                                None,
                            )),
                            false,
                        );
                    }
                    let dest_exit = to_proxy.exit_ip().map(str::to_string);
                    if let (Some(ref observed), Some(ref expected)) =
                        (&verified_target_exit, &dest_exit)
                    {
                        if observed != expected {
                            return (
                                Err((
                                    format!(
                                        "resident migration destination exit drifted ({observed} != {expected})"
                                    ),
                                    None,
                                )),
                                false,
                            );
                        }
                    }

                    // Re-verify source binding, revision, and destination exit capacity under the store lock.
                    let Some((src_enabled, src_mode, src_proxy_id, src_revision, src_alloc)) =
                        data.bindings.get(&steam_id).map(|b| {
                            (
                                b.enabled,
                                b.mode.clone(),
                                b.proxy_id.clone(),
                                b.revision,
                                b.allocation.clone(),
                            )
                        })
                    else {
                        return (
                            Err(("resident migration binding is missing".to_string(), None)),
                            false,
                        );
                    };
                    if !src_enabled || src_mode != "proxy" {
                        return (
                            Err((
                                "resident migration binding is no longer an enabled proxy"
                                    .to_string(),
                                None,
                            )),
                            false,
                        );
                    }
                    if src_proxy_id.as_ref() == Some(&to_proxy_id) {
                        return (Ok(src_revision), false);
                    }
                    let Some(from_id) = from_proxy_id else {
                        return (
                            Err((
                                "resident migration has no managed source binding".to_string(),
                                None,
                            )),
                            false,
                        );
                    };
                    if src_proxy_id.as_deref() != Some(from_id.as_str()) {
                        return (
                            Err((
                                "resident migration binding changed since routing decision"
                                    .to_string(),
                                None,
                            )),
                            false,
                        );
                    }
                    if let Some(expected_rev) = expected_source_revision {
                        if src_revision != expected_rev {
                            return (
                                Err((
                                    "resident migration source revision changed since routing decision"
                                        .to_string(),
                                    None,
                                )),
                                false,
                            );
                        }
                    }
                    if let Some(ref target_exit) = dest_exit {
                        let mut exit_load = 0usize;
                        let mut exit_exclusive = false;
                        for (other_sid, b) in &data.bindings {
                            if other_sid == &steam_id || !b.enabled || b.mode != "proxy" {
                                continue;
                            }
                            let other_exit = b
                                .proxy_id
                                .as_deref()
                                .and_then(|id| data.find_proxy(id))
                                .and_then(ManagedProxy::exit_ip);
                            if other_exit == Some(target_exit.as_str()) {
                                exit_load += 1;
                                exit_exclusive |= b.allocation == "independent";
                            }
                        }
                        if exit_exclusive
                            || (src_alloc == "independent"
                                && exit_load > 0
                                && !demote_allocation_to_shared)
                            || max_accounts_per_exit.is_some_and(|cap| exit_load >= cap)
                        {
                            return (
                                Err((
                                    "resident migration destination exit is at capacity".to_string(),
                                    None,
                                )),
                                false,
                            );
                        }
                    }

                    #[cfg(test)]
                    {
                        let maybe_hook = test_hook
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                        if let Some(hook) = maybe_hook {
                            hook();
                        }
                    }

                    let binding = data
                        .bindings
                        .get_mut(&steam_id)
                        .expect("binding verified above");
                    binding.previous_proxy_id = binding.proxy_id.replace(to_proxy_id.clone());
                    if demote_allocation_to_shared && binding.allocation == "independent" {
                        binding.allocation = "shared".to_string();
                    }
                    binding.revision = binding.revision.saturating_add(1);
                    let committed_rev = binding.revision;
                    data.failover
                        .cooldown_until_by_steam
                        .retain(|_, until| *until > now_ms);
                    data.failover.cooldown_until_by_steam.insert(
                        steam_id.clone(),
                        now_ms.saturating_add(ACCOUNT_MIGRATION_COOLDOWN_MS),
                    );
                    data.push_failover_history(FailoverHistoryEntry {
                        at: now_ms,
                        from: from_id.clone(),
                        to: Some(to_proxy_id.clone()),
                        assignments: vec![FailoverAssignment {
                            steam_id: steam_id.clone(),
                            from: from_id,
                            to: to_proxy_id,
                        }],
                        status: "switched".to_string(),
                        resumed: true,
                        reason,
                    });
                    (Ok(committed_rev), true)
                })
                .map_err(|e| format!("failed to persist account-network migration: {e}"))?;

            if let Ok(committed_rev) = res {
                let mut st = state_for_commit.lock().unwrap_or_else(|e| e.into_inner());
                if !to_fp.is_empty() {
                    st.committed_bindings
                        .insert(steam_id.clone(), (to_fp.clone(), committed_rev));
                }
                if let Some(ref prof) = publish_profile {
                    Self::commit_migration_in_memory_locked(&mut st, prof, &from_fp, &to_fp, now_ms);
                }
            }
            Ok::<_, String>(res.map(|_| ()))
        })
        .await
        .map_err(|e| format!("persist_migration join error: {e}"))??;

        match outcome {
            Ok(()) => Ok(()),
            Err((msg, maybe_eligible)) => {
                if let Some(eligible_ids) = maybe_eligible {
                    self.sync_ineligible_destinations(&eligible_ids, now_ms);
                }
                Err(msg)
            }
        }
    }
}

/// On resident pool startup, uniformly migrates any enabled account currently bound to a
/// quarantined or failed-verification proxy onto healthy proxies using `plan_healthy_redistribution`,
/// persisting the updated bindings and failover history before Mihomo starts.
pub fn startup_redistribute_unhealthy_bindings(
    data_dir: &Path,
    disabled_steam_ids: &BTreeMap<String, Option<String>>,
    now_ms: i64,
) -> std::result::Result<usize, String> {
    let store = AccountNetworkStore::new(data_dir);
    if !store
        .path()
        .try_exists()
        .map_err(|e| format!("failed to stat account-network store: {e}"))?
    {
        return Ok(0);
    }
    store
        .update(|data| {
            let migrated = if data.failover.interrupted {
                0
            } else {
                redistribute_unhealthy_bindings(data, disabled_steam_ids, now_ms)
            };
            (migrated, migrated > 0)
        })
        .map_err(|e| format!("failed to update startup proxy redistribution: {e}"))
}

fn redistribute_unhealthy_bindings(
    data: &mut AccountNetworkData,
    disabled_steam_ids: &BTreeMap<String, Option<String>>,
    now_ms: i64,
) -> usize {
    let unhealthy_proxy_ids: Vec<(String, String)> = data
        .proxies
        .iter()
        .filter(|p| {
            p.source.starts_with("clash")
                && (p.quarantine.is_some()
                    || p.last_verification.as_ref().is_some_and(|v| {
                        v.status.eq_ignore_ascii_case("failed")
                            || v.status.eq_ignore_ascii_case("changed")
                    }))
        })
        .map(|p| (p.id.clone(), p.label.clone()))
        .collect();

    if unhealthy_proxy_ids.is_empty() {
        return 0;
    }

    let mut excluded: HashSet<String> = unhealthy_proxy_ids
        .iter()
        .map(|(id, _)| id.clone())
        .collect();
    excluded.extend(
        data.proxies
            .iter()
            .filter(|p| !p.source.starts_with("clash"))
            .map(|p| p.id.clone()),
    );

    let mut total_migrated = 0usize;
    for (bad_id, bad_label) in unhealthy_proxy_ids {
        let assignments = data.plan_healthy_redistribution(&bad_id, now_ms, &excluded);
        if assignments.is_empty() {
            continue;
        }
        let mut applied = Vec::new();
        for a in assignments {
            if a.from != bad_id || disabled_steam_ids.contains_key(&a.steam_id) {
                continue;
            }
            if let Some(b) = data.bindings.get_mut(&a.steam_id) {
                if b.enabled && b.mode == "proxy" {
                    b.previous_proxy_id = b.proxy_id.replace(a.to.clone());
                    b.revision = b.revision.saturating_add(1);
                    applied.push(a);
                }
            }
        }
        if !applied.is_empty() {
            total_migrated += applied.len();
            let first_to = applied.first().map(|a| a.to.clone());
            data.push_failover_history(FailoverHistoryEntry {
                at: now_ms,
                from: bad_id,
                to: first_to,
                assignments: applied,
                status: "switched".to_string(),
                resumed: true,
                reason: format!("resident-startup-redistribute: auto-migrated from {bad_label}"),
            });
        }
    }

    total_migrated
}

/// Resolves ranked cross-DC Steam CM WebSocket candidates via the shared `a3_steam::cm_router`
/// (per-proxy Steam Directory cache + health/latency scoring + cross-region static fallback).
pub async fn resolve_cm_endpoint_candidates(
    proxy: &ProxySpec,
    preferred: Option<&str>,
    max_candidates: usize,
    allow_directory_fetch: bool,
) -> Vec<String> {
    a3_steam::cm_router::global_cm_router()
        .resolve_candidates(proxy, preferred, max_candidates, allow_directory_fetch)
        .await
}

pub fn record_cm_endpoint_success(endpoint: &str, elapsed_ms: u64) {
    a3_steam::cm_router::global_cm_router().record_success(endpoint, elapsed_ms);
}

pub fn record_cm_endpoint_connect_failure(endpoint: &str, now_ms: i64) {
    a3_steam::cm_router::global_cm_router().record_connect_failure(endpoint, now_ms);
}

pub fn is_valid_cm_endpoint(endpoint: &str) -> bool {
    a3_steam::validate_cm_endpoint(endpoint).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_node(id: &str, fp: &str, label: &str, exit: &str, port: u16) -> ResidentProxyNode {
        ResidentProxyNode {
            proxy_id: Some(id.to_string()),
            clash_fingerprint: fp.to_string(),
            label: label.to_string(),
            proxy_spec: ProxySpec::parse(Some(&format!("http://127.0.0.1:{port}/"))).unwrap(),
            exit_ip: Some(exit.to_string()),
            region: None,
            latency_ms: Some(1_000),
        }
    }

    #[test]
    fn uniform_migration_spreads_accounts_and_quarantines_bad_node() {
        let nodes = vec![
            mk_node("p-sg-bad", "fp-sg-bad", "🇸🇬 新加坡A03 | IEPL | x2", "103.172.182.27", 20001),
            mk_node("p-hk-1", "fp-hk-1", "🇭🇰 香港A01 | IEPL", "103.151.172.1", 20002),
            mk_node("p-hk-2", "fp-hk-2", "🇭🇰 香港A02 | IEPL", "103.151.172.2", 20003),
            mk_node("p-jp-1", "fp-jp-1", "🇯🇵 日本A01 | IEPL", "103.151.173.1", 20004),
        ];
        let mut initial = HashMap::new();
        initial.insert("m-1".into(), "fp-sg-bad".into());
        initial.insert("m-2".into(), "fp-sg-bad".into());
        initial.insert("m-3".into(), "fp-sg-bad".into());
        initial.insert("m-4".into(), "fp-hk-1".into());
        initial.insert("m-5".into(), "fp-hk-2".into());
        initial.insert("m-6".into(), "fp-jp-1".into());

        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, initial);

        let r1 = router
            .report_failure_and_migrate("m-1", "fp-sg-bad", "proxy transport error: EOF", 1_000_000)
            .expect("first migration");
        assert!(!r1.node_quarantined);
        assert_ne!(r1.to_fp, "fp-sg-bad");

        let r2 = router
            .report_failure_and_migrate("m-2", "fp-sg-bad", "proxy transport error: reset", 1_005_000)
            .expect("second migration");
        assert!(r2.node_quarantined, "2nd failure within 10m should quarantine bad node");
        assert_ne!(r2.to_fp, "fp-sg-bad");
        assert_ne!(r2.to_fp, r1.to_fp, "uniform balancing should spread to a different healthy node");

        let r3 = router
            .report_failure_and_migrate("m-3", "fp-sg-bad", "proxy transport error: timeout", 1_010_000)
            .expect("third migration");
        assert_ne!(r3.to_fp, "fp-sg-bad");
        assert_ne!(r3.to_fp, r1.to_fp);
        assert_ne!(r3.to_fp, r2.to_fp, "all 3 migrated accounts should land on 3 distinct nodes");

        // Subsequent failure on fp-hk-1 after the 60s multi-exit outage window must NEVER migrate back to quarantined fp-sg-bad.
        let r4 = router
            .report_failure_and_migrate("m-4", "fp-hk-1", "proxy transport error", 1_080_000)
            .expect("fourth migration");
        assert_ne!(r4.to_fp, "fp-sg-bad");
    }

    #[test]
    fn ambiguous_cm_result0_never_migrates_and_does_not_quarantine_shared_node() {
        let nodes = (0..4)
            .map(|index| {
                mk_node(
                    &format!("p-{index}"),
                    &format!("fp-{index}"),
                    "HK",
                    &format!("198.51.100.{}", index + 1),
                    20001 + index,
                )
            })
            .collect();
        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, HashMap::new());
        for ambiguous in [
            "Steam CM connect failed: stage connect: result=0",
            "shared CM connect failed: broker remote failure stage=connect result=0 (Operation is not valid)",
            "Steam CM connect failed: stage logon: result=0",
            "shared CM connect failed: broker remote failure stage=logon result=0 (unknown)",
        ] {
            assert!(!ResidentProxyRouter::should_migrate_on_retry(ambiguous, 0));
            assert!(!ResidentProxyRouter::should_migrate_on_retry(ambiguous, 30));
            assert!(!ResidentProxyRouter::should_migrate_on_retry(ambiguous, 60));
            assert!(!ResidentProxyRouter::should_migrate_on_retry(ambiguous, 600));
            assert!(
                router
                    .report_failure_and_migrate("first", "fp-0", ambiguous, 1_000_000)
                    .is_none(),
                "ambiguous result=0 must NEVER trigger automatic binding migration"
            );
        }
        let failure = "proxy transport error: connection reset";
        // Distinct timestamps beyond ACCOUNT_MIGRATION_COOLDOWN_MS allow testing same-account repeat vs 2nd account.
        for now in [1_001_000, 1_130_000] {
            let route = router
                .report_failure_and_migrate("same-account", "fp-0", failure, now)
                .unwrap();
            assert_eq!(route.node_failure_count, 1);
            assert!(!route.node_quarantined);
        }
        let confirmed = router
            .report_failure_and_migrate("other-account", "fp-0", failure, 1_135_000)
            .unwrap();
        assert!(confirmed.node_quarantined);
    }

    #[test]
    fn multi_exit_outage_within_60s_pauses_pool_wide_migrations_and_preserves_bindings() {
        let nodes = vec![
            mk_node("p-0", "fp-0", "HK-1", "198.51.100.1", 20001),
            mk_node("p-1", "fp-1", "JP-1", "198.51.100.2", 20002),
            mk_node("p-2", "fp-2", "SG-1", "198.51.100.3", 20003),
            mk_node("p-3", "fp-3", "US-1", "198.51.100.4", 20004),
        ];
        let mut initial = HashMap::new();
        initial.insert("m-1".into(), "fp-0".into());
        initial.insert("m-2".into(), "fp-1".into());
        initial.insert("m-3".into(), "fp-2".into());
        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, initial);
        let err = "proxy transport error: connection reset";

        // 1st exit fails -> single-node failure may migrate.
        let r1 = router
            .report_failure_and_migrate("m-1", "fp-0", err, 1_000_000)
            .expect("single exit failure migrates");
        assert_ne!(r1.to_fp, "fp-0");
        assert!(!router.is_migration_paused(1_000_000));

        // 2nd DISTINCT exit fails within 60s -> Multi-Exit Local Outage Guard pauses pool-wide migrations!
        let r2 = router.report_failure_and_migrate("m-2", "fp-1", err, 1_025_000);
        assert!(
            r2.is_none(),
            "2nd distinct exit failing within 60s must pause pool-wide migrations"
        );
        assert!(router.is_migration_paused(1_025_000));

        // Subsequent failure during pause window stays paused and preserves bindings.
        let r3 = router.report_failure_and_migrate("m-3", "fp-2", err, 1_060_000);
        assert!(r3.is_none(), "migrations must stay paused during outage window");

        // After pause expires, single-exit migration resumes cleanly.
        let after_pause = 1_060_000 + MULTI_EXIT_OUTAGE_PAUSE_MS + 1_000;
        assert!(!router.is_migration_paused(after_pause));
        let r4 = router
            .report_failure_and_migrate("m-3", "fp-2", err, after_pause)
            .expect("migration resumes after outage pause expires");
        assert_ne!(r4.to_fp, "fp-2");
    }

    #[test]
    fn transport_error_classifier_excludes_blocks_credentials_and_rate_limits() {
        assert!(ResidentProxyRouter::is_transport_error(
            "proxy transport error: HTTP request error: error sending request"
        ));
        assert!(ResidentProxyRouter::is_transport_error(
            "Steam CM connect failed: stage logon: result=0"
        ));
        assert!(ResidentProxyRouter::is_node_transport_evidence(
            "Steam CM connect failed: timed out waiting for TLS handshake"
        ));
        assert!(!ResidentProxyRouter::is_transport_error(
            "UNRESOLVED_WRITE_INTENT: marketplace_export"
        ));
        assert!(!ResidentProxyRouter::is_transport_error(
            "ACCOUNT_DISABLED: manually disabled"
        ));
        assert!(!ResidentProxyRouter::is_transport_error(
            "Steam CM connect failed: steam rate limit exceeded (EResult 84)"
        ));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(
            "Steam CM connect failed: steam rate limit exceeded (EResult 84)",
            120
        ));
        assert!(!ResidentProxyRouter::is_transport_error(
            "Steam CM connect failed: steam broker operation failed at stage logon: result=15"
        ));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(
            "Steam CM connect failed: steam broker operation failed at stage logon: result=15",
            120
        ));
    }

    #[test]
    fn per_account_cooldown_and_no_blind_unquarantine_prevent_ping_pong() {
        let mut nodes = vec![
            mk_node("p-0", "fp-0", "SG-1", "198.51.100.1", 20001),
            mk_node("p-1", "fp-1", "SG-2", "198.51.100.2", 20002),
            mk_node("p-2", "fp-2", "SG-3", "198.51.100.3", 20003),
            mk_node("p-3", "fp-3", "RU-slow", "198.51.100.4", 20004),
        ];
        nodes[3].latency_ms = Some(2_400);
        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, HashMap::new());
        let err = "proxy transport error: connection reset";
        let r1 = router
            .report_failure_and_migrate("m-a", "fp-0", err, 1_000_000)
            .expect("first migration succeeds");
        assert_ne!(r1.to_fp, "fp-3", "fast low-latency node should beat 2400ms node");
        // Immediate second migration within 120s cooldown MUST be suppressed.
        assert!(router
            .report_failure_and_migrate("m-a", &r1.to_fp, err, 1_010_000)
            .is_none());
        // 2nd distinct account quarantines fp-0.
        let r2 = router
            .report_failure_and_migrate("m-b", "fp-0", err, 1_020_000)
            .expect("second account migrates and quarantines fp-0");
        assert!(r2.node_quarantined);
        // After 30m quarantine expires, fp-0 enters pending_reprobe instead of blind unquarantine!
        let expired_ts = 1_020_000 + NODE_QUARANTINE_DURATION_MS + 1_000;
        let (need_reprobe, unhealthy_cnt, _) = router.unhealthy_health_summary(expired_ts);
        assert_eq!(unhealthy_cnt, 1);
        assert!(need_reprobe.contains(&"fp-0".to_string()));
        let r3 = router
            .report_failure_and_migrate("m-c", "fp-1", err, expired_ts + 5_000)
            .unwrap();
        assert_ne!(r3.to_fp, "fp-0", "pending_reprobe node must stay excluded until verified");

        // Stale disk health record older than the quarantine must NOT clear fp-0's pending_reprobe.
        let mut stale_ready = HashMap::new();
        stale_ready.insert(
            "fp-0".to_string(),
            ("p-0".to_string(), Some("198.51.100.1".to_string()), Some(120), 1_000_000),
        );
        router.sync_health_from_store(&stale_ready, &HashSet::new(), expired_ts, expired_ts + 10_000);
        let (still_bad, _, _) = router.unhealthy_health_summary(expired_ts + 10_000);
        assert!(still_bad.contains(&"fp-0".to_string()), "stale disk probe must not unquarantine fp-0");

        // Fresh disk verification strictly newer than heal_started_at_ms & quarantine clears fp-0.
        let mut fresh_ready = HashMap::new();
        fresh_ready.insert(
            "fp-0".to_string(),
            ("p-0".to_string(), Some("198.51.100.1".to_string()), Some(115), expired_ts + 20_000),
        );
        router.sync_health_from_store(&fresh_ready, &HashSet::new(), expired_ts + 15_000, expired_ts + 25_000);
        let (cleared, _, _) = router.unhealthy_health_summary(expired_ts + 25_000);
        assert!(!cleared.contains(&"fp-0".to_string()), "fresh verification must restore fp-0");
    }

    #[tokio::test]
    async fn reconnect_follows_new_binding_and_rejects_disabled_or_removed_route() {
        use a3_proxy::network_store::{
            AccountNetworkBinding, ManagedProxy, ManagedProxyProtocol, ProxyCheckRecord,
        };

        let dir =
            std::env::temp_dir().join(format!("a3-resident-binding-{}", uuid::Uuid::new_v4()));
        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-old", "old-fp", "old", "198.51.100.1", 20001),
                mk_node("p-new", "new-fp", "new", "198.51.100.2", 20002),
            ],
            HashMap::new(),
        )
        .with_clash_source(
            Arc::new(ManagedMihomoPool::new(dir.clone())),
            None,
            false,
            Some(2),
        );
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.proxies.push(ManagedProxy {
            id: "p-new".into(),
            label: "new".into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 20002,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some("new-fp".into()),
            clash_group_id: None,
            clash_node_name: Some("new".into()),
            check: Some(ProxyCheckRecord {
                at: 1,
                exit: "198.51.100.2".into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 1,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1,
        });
        data.bindings.insert(
            "steam".into(),
            AccountNetworkBinding {
                steam_id: "steam".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-new".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 2,
                previous_proxy_id: Some("p-old".into()),
            },
        );
        store.save(&data).unwrap();
        let (node, group) = router
            .follow_saved_binding("steam", "old-fp", true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(node.clash_fingerprint, "new-fp");
        assert!(group.is_none(), "an existing listener is reused");
        assert!(router
            .follow_saved_binding("steam", "new-fp", true)
            .await
            .unwrap()
            .is_none());

        let mut old = data.proxies[0].clone();
        old.id = "p-old".into();
        old.clash_fingerprint = Some("old-fp".into());
        old.check.as_mut().unwrap().exit = "198.51.100.1".into();
        old.quarantine = Some(a3_proxy::network_store::ProxyQuarantine {
            at: 10,
            reason: "failed fixed-exit verification".into(),
            episodes: 1,
        });
        data.proxies.push(old);
        data.bindings.get_mut("steam").unwrap().proxy_id = Some("p-old".into());
        let mut unaffected = data.bindings["steam"].clone();
        unaffected.steam_id = "unaffected".into();
        data.bindings
            .insert(unaffected.steam_id.clone(), unaffected);
        store.save(&data).unwrap();
        let (node, _) = router
            .follow_saved_binding("steam", "old-fp", true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(node.clash_fingerprint, "new-fp");
        data = store.load().unwrap();
        assert_eq!(data.bindings["steam"].proxy_id.as_deref(), Some("p-new"));
        assert_eq!(
            data.bindings["unaffected"].proxy_id.as_deref(),
            Some("p-old")
        );

        let mut occupied = data.bindings["steam"].clone();
        occupied.steam_id = "occupied".into();
        occupied.allocation = "independent".into();
        data.bindings.insert(occupied.steam_id.clone(), occupied);
        data.bindings.get_mut("steam").unwrap().proxy_id = Some("p-old".into());
        store.save(&data).unwrap();
        assert!(router
            .follow_saved_binding("steam", "old-fp", true)
            .await
            .is_err());
        assert_eq!(
            store.load().unwrap().bindings["steam"].proxy_id.as_deref(),
            Some("p-old")
        );

        data.bindings.get_mut("steam").unwrap().enabled = false;
        store.save(&data).unwrap();
        assert!(router
            .follow_saved_binding("steam", "new-fp", true)
            .await
            .is_err());
        data.bindings.clear();
        store.save(&data).unwrap();
        assert!(router
            .follow_saved_binding("steam", "new-fp", true)
            .await
            .is_err());
        assert!(router
            .follow_saved_binding("steam", "new-fp", false)
            .await
            .unwrap()
            .is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn persist_migration_quarantines_ineligible_destinations_so_next_pick_succeeds() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-inelig-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let make_proxy = |id: &str, fp: &str, exit: &str, ok: bool| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: ok,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
                at: 1,
                exit: exit.into(),
                steam_ok: ok,
                backend_ok: ok,
                latency_ms: 10,
            }),
            last_verification: Some(a3_proxy::network_store::ProxyVerificationRecord {
                at: 1,
                status: if ok { "ok".into() } else { "failed".into() },
                observed_exit: ok.then(|| exit.into()),
                message: None,
            }),
            quarantine: None,
            created_at: 1,
        };
        data.proxies.push(make_proxy("p-src", "fp-src", "198.51.100.1", true));
        // Dead/failed node on disk, but present in router with load=0 (so min_by_key picks it first!)
        data.proxies.push(make_proxy("p-dead", "fp-dead", "198.51.100.2", false));
        // Healthy node on disk, higher load=2
        data.proxies.push(make_proxy("p-ok", "fp-ok", "198.51.100.3", true));
        data.bindings.insert(
            "steam-1".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-1".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let mut assign = HashMap::new();
        assign.insert("m-steam-1".into(), "fp-src".into());
        assign.insert("m-other-1".into(), "fp-ok".into());
        assign.insert("m-other-2".into(), "fp-ok".into());
        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dead", "fp-dead", "JP-dead", "198.51.100.2", 20002),
                mk_node("p-ok", "fp-ok", "HK-2", "198.51.100.3", 20003),
            ],
            assign,
        );

        // First pick chooses load=0 p-dead, store rejects & quarantines p-dead in memory.
        let r1 = router
            .report_failure_and_migrate("m-steam-1", "fp-src", "proxy transport error", 10_000)
            .unwrap();
        assert_eq!(r1.to_proxy_id.as_deref(), Some("p-dead"));
        let err = router
            .persist_migration_to_store("steam-1", &r1, 10_000)
            .await
            .unwrap_err();
        assert!(err.contains("no longer eligible"));
        router.rollback_migration("m-steam-1", &r1);

        // Immediate second pick skips quarantined p-dead and succeeds onto p-ok!
        let r2 = router
            .report_failure_and_migrate("m-steam-1", "fp-src", "proxy transport error", 10_001)
            .unwrap();
        assert_eq!(r2.to_proxy_id.as_deref(), Some("p-ok"));
        router
            .persist_migration_to_store("steam-1", &r2, 10_001)
            .await
            .unwrap();
        assert_eq!(
            store.load().unwrap().bindings["steam-1"].proxy_id.as_deref(),
            Some("p-ok")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn resolve_active_proxy_for_selector_matches_composite_fp_and_fallback_label() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-sel-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let router = ResidentProxyRouter::new(
            dir,
            vec![
                mk_node("p-1", "fp-alpha", "SG-01", "198.51.100.1", 20011),
                mk_node("p-2", "fp-beta", "JP-02", "198.51.100.2", 20012),
            ],
            HashMap::new(),
        );
        let (spec1, _, fp1) = router
            .resolve_active_proxy_with_fp_for_selector("fp:fp-alpha\nSG-01")
            .expect("composite fp:fp\\nlabel must hit resident proxy");
        assert!(spec1.redacted_label().ends_with(":20011"));
        assert_eq!(fp1, "fp-alpha");
        let route = router
            .report_failure_and_migrate("m-test", &fp1, "proxy transport error: connection reset", 1_000_000)
            .expect("returned authoritative fp must match st.nodes key for migration");
        assert_eq!(route.to_fp, "fp-beta");

        let (spec2, _, fp2) = router
            .resolve_active_proxy_with_fp_for_selector("fp:fp-rotated-new\nJP-02")
            .expect("fallback unique label must hit resident proxy");
        assert!(spec2.redacted_label().ends_with(":20012"));
        assert_eq!(fp2, "fp-beta");

        assert!(router
            .resolve_active_proxy_for_selector("fp-missing\nNO-SUCH-NODE")
            .is_none());
    }

    #[test]
    fn steam_broker_stage_connect_result0_blocks_migration_and_rejects_logon_denial() {
        let broker_connect_err = "shared CM connect failed for 76561198000011003: broker remote failure stage=connect result=0 (Operation is not valid due to the current state of the object.)";
        assert!(ResidentProxyRouter::is_transport_error(broker_connect_err));
        assert!(ResidentProxyRouter::is_ambiguous_cm_zero_result(broker_connect_err));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(broker_connect_err, 0));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(broker_connect_err, 60));
        assert!(!ResidentProxyRouter::is_node_transport_evidence(broker_connect_err));

        let broker_logon_denied = "shared CM connect failed for 76561198000011003: broker remote failure stage=logon result=5 (InvalidPassword)";
        assert!(ResidentProxyRouter::is_credential_or_account_denial(broker_logon_denied));
        assert!(!ResidentProxyRouter::is_transport_error(broker_logon_denied));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(broker_logon_denied, 120));

        let broker_logon_other = "shared CM connect failed for 76561198000011003: broker remote failure stage=logon result=20 (ServiceUnavailable)";
        assert!(!ResidentProxyRouter::is_transport_error(broker_logon_other));

        let broker_auth_other = "shared CM connect failed for 76561198000011003: broker remote failure stage=authenticate result=6 (LoggedInElsewhere)";
        assert!(!ResidentProxyRouter::is_transport_error(broker_auth_other));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(broker_auth_other, 120));
    }

    #[tokio::test]
    async fn persist_migration_blocks_when_failover_disabled_or_revision_or_capacity_violated() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-failover-disabled-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        // failover.enabled defaults to false!
        assert!(!data.failover.enabled);
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "steam-1".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-1".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 3,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.2", 20002),
            ],
            HashMap::new(),
        )
        .with_clash_source(
            Arc::new(ManagedMihomoPool::new(dir.clone())),
            None,
            false,
            Some(1),
        );

        let mut route = router
            .report_failure_and_migrate("m-steam-1", "fp-src", "proxy transport error", 10_000)
            .unwrap();
        route.expected_source_revision = Some(3);
        route.verified_target_exit = Some("198.51.100.2".into());

        // 1. failover.enabled == false -> MUST reject and preserve binding!
        let err = router
            .persist_migration_to_store("steam-1", &route, 10_000)
            .await
            .unwrap_err();
        assert!(err.contains("disabled"));
        let saved = store.load().unwrap();
        assert_eq!(saved.bindings["steam-1"].proxy_id.as_deref(), Some("p-src"));
        assert_eq!(saved.bindings["steam-1"].revision, 3);
        assert!(saved.failover.history.is_empty());

        // 2. Enable failover, but stale expected_source_revision -> MUST reject!
        data.failover.enabled = true;
        store.save(&data).unwrap();
        let mut stale_route = route.clone();
        stale_route.expected_source_revision = Some(2);
        let err = router
            .persist_migration_to_store("steam-1", &stale_route, 10_000)
            .await
            .unwrap_err();
        assert!(err.contains("revision"));

        // 3. Destination exit at capacity (cap=1, already occupied by steam-other) -> MUST reject!
        data.bindings.insert(
            "steam-other".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-other".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-dst".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();
        let err = router
            .persist_migration_to_store("steam-1", &route, 10_000)
            .await
            .unwrap_err();
        assert!(err.contains("capacity"));

        // 4. Free capacity -> commit succeeds and bumps revision to 4!
        data.bindings.remove("steam-other");
        store.save(&data).unwrap();
        router
            .persist_migration_to_store("steam-1", &route, 10_000)
            .await
            .unwrap();
        let final_net = store.load().unwrap();
        assert_eq!(final_net.bindings["steam-1"].proxy_id.as_deref(), Some("p-dst"));
        assert_eq!(final_net.bindings["steam-1"].revision, 4);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn local_broker_ipc_timeouts_never_trigger_migration_or_node_evidence() {
        let local_errs = [
            "shared CM connect failed for 76561198000000001: broker io error: broker request 11111111-1111-1111-1111-111111111111 timed out on stdin lock",
            "broker io error: broker stdin closed",
            "broker io error: broker stdout EOF (respawn required)",
            "broker io error: broker channel closed",
            "broker io error: timed out waiting for SteamBroker ready",
        ];
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-local-ipc-{}",
            uuid::Uuid::new_v4()
        ));
        let router = ResidentProxyRouter::new(
            dir,
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.2", 20002),
            ],
            HashMap::new(),
        );
        for err in local_errs {
            assert!(
                ResidentProxyRouter::is_local_broker_ipc_error(err),
                "expected local broker IPC classification for: {err}"
            );
            assert!(
                !ResidentProxyRouter::is_transport_error(err),
                "local broker IPC error must not pass is_transport_error: {err}"
            );
            assert!(
                !ResidentProxyRouter::should_migrate_on_retry(err, 60),
                "local broker IPC error must not trigger migration: {err}"
            );
            assert!(
                !ResidentProxyRouter::is_node_transport_evidence(err),
                "local broker IPC error must not count as node evidence: {err}"
            );
            assert!(
                router
                    .report_failure_and_migrate("m-steam-1", "fp-src", err, 10_000)
                    .is_none(),
                "report_failure_and_migrate must reject local broker IPC error: {err}"
            );
        }
        // Genuine proxy timeout still classifies as transport error & node evidence
        let proxy_timeout = "proxy transport error: connection timed out";
        assert!(!ResidentProxyRouter::is_local_broker_ipc_error(proxy_timeout));
        assert!(ResidentProxyRouter::is_transport_error(proxy_timeout));
        assert!(ResidentProxyRouter::is_node_transport_evidence(proxy_timeout));
    }

    #[test]
    fn excluded_fps_and_exit_occupancy_skip_exclusive_zero_load_node_and_rejected_targets() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-excl-occ-{}",
            uuid::Uuid::new_v4()
        ));
        // Node p-excl-peer has node load=0, but shares exit 198.51.100.2 with an exclusive account!
        // Node p-avail has node load=1 on a shared exit 198.51.100.3.
        let mut assign = HashMap::new();
        assign.insert("m-src".into(), "fp-src".into());
        assign.insert("m-shared-other".into(), "fp-avail".into());
        let router = ResidentProxyRouter::new(
            dir,
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-excl-peer", "fp-excl-peer", "HK-2", "198.51.100.2", 20002),
                mk_node("p-avail", "fp-avail", "JP-1", "198.51.100.3", 20003),
            ],
            assign,
        );

        let mut exit_occ = HashMap::new();
        exit_occ.insert("198.51.100.2".to_string(), (1usize, true)); // exclusive!
        exit_occ.insert("198.51.100.3".to_string(), (1usize, false)); // shared

        // With exit occupancy passed, zero-load node on exclusive exit is skipped -> picks fp-avail!
        let r1 = router
            .report_failure_and_migrate_with_exclusions(
                "m-src",
                "fp-src",
                "proxy transport error: connection reset",
                10_000,
                false,
                &HashSet::new(),
                Some(&exit_occ),
                false,
            )
            .expect("must pick available shared exit");
        assert_eq!(r1.to_fp, "fp-avail");
        router.rollback_migration("m-src", &r1);

        // Even WITHOUT exit occupancy, excluding fp-excl-peer after rejection forces next pick to fp-avail!
        let mut excluded = HashSet::new();
        excluded.insert("fp-excl-peer".to_string());
        let r2 = router
            .report_failure_and_migrate_with_exclusions(
                "m-src",
                "fp-src",
                "proxy transport error: connection reset",
                10_001,
                false,
                &excluded,
                None,
                false,
            )
            .expect("must skip excluded fp-excl-peer and pick fp-avail");
        assert_eq!(r2.to_fp, "fp-avail");
    }

    #[tokio::test]
    async fn persist_migration_aborts_when_outage_guard_epoch_advances_mid_probe() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-outage-epoch-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies.push(mk_managed("p-a", "fp-a", "198.51.100.1"));
        data.proxies.push(mk_managed("p-b", "fp-b", "198.51.100.2"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.3"));
        data.bindings.insert(
            "steam-a".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-a".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-a".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-a", "fp-a", "HK-1", "198.51.100.1", 20001),
                mk_node("p-b", "fp-b", "SG-1", "198.51.100.2", 20002),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.3", 20003),
            ],
            HashMap::new(),
        );

        // Exit A fails first -> guard not paused yet (epoch=0), candidate route picked.
        let route_a = router
            .report_failure_and_migrate("m-steam-a", "fp-a", "proxy transport error", 10_000)
            .expect("candidate route A picked");
        assert_eq!(route_a.outage_guard_epoch, Some(0));

        // While probe A is in flight, Exit B fails -> triggers multi-exit outage pause & advances epoch to 1!
        assert!(router.record_exit_transport_failure("fp-b", 10_500).await);
        assert_eq!(router.outage_guard_epoch(), 1);

        // Even after pause window would expire, stale route_a MUST be rejected because outage_guard_epoch advanced!
        let err = router
            .persist_migration_to_store("steam-a", &route_a, 10_600)
            .await
            .unwrap_err();
        assert!(err.contains("outage"), "expected outage rejection, got: {err}");
        let err_later = router
            .persist_migration_to_store("steam-a", &route_a, 10_500 + MULTI_EXIT_OUTAGE_PAUSE_MS + 1)
            .await
            .unwrap_err();
        assert!(err_later.contains("outage"), "stale epoch must still reject: {err_later}");
        assert_eq!(
            store.load().unwrap().bindings["steam-a"].proxy_id.as_deref(),
            Some("p-a")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn commit_lock_serializes_outage_pause_and_atomic_store_save() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::mpsc;

        let dir = std::env::temp_dir().join(format!(
            "a3-resident-commit-barrier-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies.push(mk_managed("p-a", "fp-a", "198.51.100.1"));
        data.proxies.push(mk_managed("p-b", "fp-b", "198.51.100.2"));
        data.proxies.push(mk_managed("p-dst-1", "fp-dst-1", "198.51.100.3"));
        data.proxies.push(mk_managed("p-dst-2", "fp-dst-2", "198.51.100.4"));
        data.bindings.insert(
            "steam-a".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-a".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-a".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        data.bindings.insert(
            "steam-c".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-c".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-a".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&data).unwrap();

        let mut initial = HashMap::new();
        initial.insert("m-steam-a".into(), "fp-a".into());
        initial.insert("m-steam-c".into(), "fp-a".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-a", "fp-a", "HK-1", "198.51.100.1", 20001),
                mk_node("p-b", "fp-b", "SG-1", "198.51.100.2", 20002),
                mk_node("p-dst-1", "fp-dst-1", "JP-1", "198.51.100.3", 20003),
                mk_node("p-dst-2", "fp-dst-2", "US-1", "198.51.100.4", 20004),
            ],
            initial,
        ));

        // Both A and C pick candidates on exit A before any outage pause (outage_guard_epoch = 0).
        let res_a = router
            .reserve_failure_migration_with_exclusions(
                "m-steam-a",
                "fp-a",
                "proxy transport error",
                10_000,
                false,
                &HashSet::new(),
                None,
                false,
            )
            .await
            .expect("candidate A");
        let res_c = router
            .reserve_failure_migration_with_exclusions(
                "m-steam-c",
                "fp-a",
                "proxy transport error",
                10_050,
                false,
                &HashSet::new(),
                None,
                false,
            )
            .await
            .expect("candidate C");
        assert_eq!(res_a.route().outage_guard_epoch, Some(0));
        assert_eq!(res_c.route().outage_guard_epoch, Some(0));

        // Barrier hook sits AFTER A's final outage check and BEFORE AccountNetworkStore::update saves.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        *router.test_before_atomic_save_hook.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        let commit_a = tokio::spawn(async move { res_a.persist_and_commit("steam-a", 10_100).await });

        // Wait until A has passed its final check and is poised right before atomic disk save.
        tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
            .await
            .expect("A reached pre-save hook")
            .expect("entered channel open");

        // Exit B attempts to register a multi-exit outage pause concurrently on the SAME
        // current-thread Tokio runtime while A holds `commit_lock` inside `spawn_blocking`.
        let b_finished = Arc::new(AtomicBool::new(false));
        let b_finished_t = Arc::clone(&b_finished);
        let router_b = Arc::clone(&router);
        let b_task = tokio::spawn(async move {
            let paused = router_b.record_exit_transport_failure("fp-b", 10_200).await;
            b_finished_t.store(true, Ordering::Release);
            paused
        });

        // Prove BOTH: (1) Tokio worker thread stays unblocked while B awaits `commit_lock`
        // (an independent Tokio task makes progress immediately on the same current_thread runtime),
        // AND (2) mutual exclusion keeps B parked until A completes its atomic save!
        let ping_task = tokio::spawn(async { 42u32 });
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), ping_task)
                .await
                .expect("Tokio runtime must not be blocked by commit_lock waiter")
                .unwrap(),
            42
        );
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert!(
            !b_finished.load(Ordering::Acquire),
            "exit B outage pause MUST NOT execute between A's final check and atomic save"
        );

        // Release A to finish atomic save, then B acquires commit_lock and activates outage pause.
        let _ = release_tx.send(());
        let committed_a = commit_a.await.unwrap().expect("A committed before pause");
        let b_paused = b_task.await.unwrap();
        assert!(b_paused, "B must activate multi-exit outage pause");
        assert!(b_finished.load(Ordering::Acquire));
        assert_eq!(router.outage_guard_epoch(), 1);

        // Once pause is active, pre-pause candidate C MUST commit 0 migrations to disk!
        let err_c = res_c
            .persist_and_commit("steam-c", 10_300)
            .await
            .unwrap_err();
        assert!(err_c.contains("outage"), "expected outage rejection for C, got: {err_c}");

        let saved = store.load().unwrap();
        assert_eq!(
            saved.bindings["steam-a"].proxy_id.as_deref(),
            committed_a.to_proxy_id.as_deref()
        );
        assert_eq!(
            saved.bindings["steam-c"].proxy_id.as_deref(),
            Some("p-a"),
            "0 migrations may commit after outage pause"
        );
        assert_eq!(router.profile_fingerprint("m-steam-c").as_deref(), Some("fp-a"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn cancelled_probe_future_releases_reservation_and_leaves_memory_untouched() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-cancel-probe-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "steam-1".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "steam-1".into(),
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
        initial.insert("m-steam-1".into(), "fp-src".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.2", 20002),
            ],
            initial,
        ));

        let (probe_started_tx, probe_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (_never_finish_tx, never_finish_rx) = tokio::sync::oneshot::channel::<()>();
        let router_task = Arc::clone(&router);
        let probe_handle = tokio::spawn(async move {
            let reservation = router_task
                .reserve_failure_migration_with_exclusions(
                    "m-steam-1",
                    "fp-src",
                    "proxy transport error: reset",
                    10_000,
                    false,
                    &HashSet::new(),
                    None,
                    false,
                )
                .await
                .expect("reservation acquired");
            let _ = probe_started_tx.send(());
            // Suspend mid-probe while holding RAII `reservation`.
            let _ = never_finish_rx.await;
            let _ = reservation.persist_and_commit("steam-1", 10_001).await;
        });

        probe_started_rx.await.unwrap();
        // Mid-probe: `profile_to_fp` and active occupancy are STILL on source; target has only 1 reservation.
        assert_eq!(router.profile_fingerprint("m-steam-1").as_deref(), Some("fp-src"));
        assert_eq!(router.node_occupancy("fp-src"), (1, 0));
        assert_eq!(router.node_occupancy("fp-dst"), (0, 1));

        // Cancel/drop the async probe future mid-flight!
        probe_handle.abort();
        let _ = probe_handle.await;

        // Post-cancel: `profile_to_fp`, source occupancy, and target occupancy MUST be completely untouched!
        assert_eq!(router.profile_fingerprint("m-steam-1").as_deref(), Some("fp-src"));
        assert_eq!(router.node_occupancy("fp-src"), (1, 0));
        assert_eq!(router.node_occupancy("fp-dst"), (0, 0));
        assert_eq!(store.load().unwrap().bindings["steam-1"].proxy_id.as_deref(), Some("p-src"));

        // Account cooldown was NOT prematurely set, so an immediate follow-up reservation + commit works.
        let res2 = router
            .reserve_failure_migration_with_exclusions(
                "m-steam-1",
                "fp-src",
                "proxy transport error: reset",
                10_002,
                false,
                &HashSet::new(),
                None,
                false,
            )
            .await
            .expect("follow-up reservation succeeds without phantom cooldown");
        res2.persist_and_commit("steam-1", 10_003).await.unwrap();
        assert_eq!(router.profile_fingerprint("m-steam-1").as_deref(), Some("fp-dst"));
        assert_eq!(router.node_occupancy("fp-src"), (0, 0));
        assert_eq!(router.node_occupancy("fp-dst"), (1, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn connect_success_gen_serialized_under_commit_lock_aborts_stale_migration() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-success-gen-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies.push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies.push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "76561198000000011".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000011".into(),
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
        initial.insert("m-76561198000000011".into(), "fp-src".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.2", 20002),
            ],
            initial,
        ));

        let expected_gen = router.account_connect_success_gen("76561198000000011");
        assert_eq!(expected_gen, 0);

        let mut reservation = router
            .reserve_failure_migration_with_exclusions(
                "m-76561198000000011",
                "fp-src",
                "proxy transport error: reset",
                10_000,
                false,
                &HashSet::new(),
                None,
                false,
            )
            .await
            .expect("reservation acquired");
        reservation.route_mut().expected_connect_success_gen = Some(expected_gen);

        // Account reconnects cleanly on its original exit before `persist_and_commit` runs.
        let accepted = router
            .record_account_connect_success("76561198000000011", "fp-src", Some(1), 10_050)
            .await
            .expect("record connect success");
        assert!(accepted);
        assert_eq!(router.account_connect_success_gen("76561198000000011"), 1);

        let err = reservation
            .persist_and_commit("76561198000000011", 10_100)
            .await
            .unwrap_err();
        assert!(
            err.contains("reconnected"),
            "expected reconnected abort error, got: {err}"
        );

        let saved = store.load().unwrap();
        assert_eq!(
            saved.bindings["76561198000000011"].proxy_id.as_deref(),
            Some("p-src"),
            "store binding must remain untouched after reconnect"
        );
        assert_eq!(saved.bindings["76561198000000011"].revision, 1);
        assert!(saved.failover.history.is_empty());
        assert_eq!(
            router.profile_fingerprint("m-76561198000000011").as_deref(),
            Some("fp-src")
        );
        assert_eq!(router.node_occupancy("fp-src"), (1, 0));
        assert_eq!(router.node_occupancy("fp-dst"), (0, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn record_account_connect_success_rejects_stale_fp_or_revision_after_migration_commits() {
        let dir = std::env::temp_dir().join(format!(
            "a3-resident-stale-connect-ack-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        let mk_managed = |id: &str, fp: &str, exit: &str| ManagedProxy {
            id: id.into(),
            label: id.into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 1,
            username: None,
            password: None,
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some(fp.into()),
            clash_group_id: None,
            clash_node_name: Some(id.into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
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
        data.proxies
            .push(mk_managed("p-src", "fp-src", "198.51.100.1"));
        data.proxies
            .push(mk_managed("p-dst", "fp-dst", "198.51.100.2"));
        data.bindings.insert(
            "76561198000000012".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000012".into(),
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
        initial.insert("m-76561198000000012".into(), "fp-src".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "HK-1", "198.51.100.1", 20001),
                mk_node("p-dst", "fp-dst", "JP-1", "198.51.100.2", 20002),
            ],
            initial,
        ));

        let mut reservation = router
            .reserve_failure_migration_with_exclusions(
                "m-76561198000000012",
                "fp-src",
                "proxy transport error: reset",
                10_000,
                false,
                &HashSet::new(),
                None,
                false,
            )
            .await
            .expect("reservation acquired");
        reservation.route_mut().expected_source_revision = Some(1);
        reservation.route_mut().expected_connect_success_gen = Some(0);
        reservation
            .persist_and_commit("76561198000000012", 10_050)
            .await
            .expect("migration commits to fp-dst rev 2");

        // Stale ACK on old fingerprint MUST be rejected without bumping connect_success_gen.
        let stale_fp_ok = router
            .record_account_connect_success("76561198000000012", "fp-src", Some(1), 10_060)
            .await
            .expect("record call succeeds");
        assert!(!stale_fp_ok, "stale source fp ACK must return Ok(false)");
        assert_eq!(router.account_connect_success_gen("76561198000000012"), 0);

        // Stale revision even on target fp MUST be rejected without bumping connect_success_gen.
        let stale_rev_ok = router
            .record_account_connect_success("76561198000000012", "fp-dst", Some(1), 10_070)
            .await
            .expect("record call succeeds");
        assert!(!stale_rev_ok, "stale revision ACK must return Ok(false)");
        assert_eq!(router.account_connect_success_gen("76561198000000012"), 0);

        // Matching current binding (fp-dst, rev 2) MUST be accepted and advance connect_success_gen.
        let fresh_ok = router
            .record_account_connect_success("76561198000000012", "fp-dst", Some(2), 10_080)
            .await
            .expect("record call succeeds");
        assert!(fresh_ok, "matching target fp & rev must return Ok(true)");
        assert_eq!(router.account_connect_success_gen("76561198000000012"), 1);

        // External proxy_heal keeps fp-dst and bumps revision 2 -> 3. Pure in-memory O(1)
        // `record_account_connect_success` accepts post-heal B/3 without blocking on disk DPAPI
        // decryption, adopts rev 3 in memory, and immediately rejects any subsequent late B/2 ACK.
        let post_heal_b3 = router
            .record_account_connect_success("76561198000000012", "fp-dst", Some(3), 10_090)
            .await
            .expect("post-heal B/3 succeeds");
        assert!(post_heal_b3, "post-heal B/3 MUST be accepted and adopted in memory");
        assert_eq!(router.account_connect_success_gen("76561198000000012"), 2);

        let late_b2 = router
            .record_account_connect_success("76561198000000012", "fp-dst", Some(2), 10_095)
            .await
            .expect("late B/2 check succeeds");
        assert!(!late_b2, "late B/2 MUST be rejected after B/3 is authoritative");
        assert_eq!(router.account_connect_success_gen("76561198000000012"), 2);

        // Explicit sync_bindings_from_store (as invoked by daemon after proxy_heal) also keeps
        // committed_bindings synced and rejects pre-heal revisions immediately.
        let mut synced = HashMap::new();
        synced.insert("76561198000000012".to_string(), ("fp-dst".to_string(), 4));
        router.sync_bindings_from_store(&synced).await;
        assert!(
            !router
                .record_account_connect_success("76561198000000012", "fp-dst", Some(3), 10_100)
                .await
                .unwrap(),
            "stale B/3 must be rejected after sync_bindings_from_store advances to B/4"
        );
        assert!(
            router
                .record_account_connect_success("76561198000000012", "fp-dst", Some(4), 10_105)
                .await
                .unwrap(),
            "synced B/4 must be accepted"
        );

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn remote_transport_connect_disconnect_migrates_only_after_retry_and_quarantines_dead_node() {
        let remote_err = "shared CM connect failed for 76561198000011002: broker remote failure stage=connect result=0 (disconnected:remote_or_transport) endpoint=cmp1-fra1.steamserver.net:443 errorKind=SessionDisconnectedException";
        assert!(ResidentProxyRouter::is_transport_error(remote_err));
        assert!(ResidentProxyRouter::is_cm_connect_remote_transport_disconnect(remote_err));
        assert!(!ResidentProxyRouter::is_ambiguous_cm_zero_result(remote_err));
        assert!(ResidentProxyRouter::is_node_transport_evidence(remote_err));
        // 1st attempt (backoff_secs == 0) stays in-place to avoid churning on one-shot CM blips.
        assert!(!ResidentProxyRouter::should_migrate_on_retry(remote_err, 0));
        // Repeated attempt (backoff_secs > 0 / streak >= 2) allows migration.
        assert!(ResidentProxyRouter::should_migrate_on_retry(remote_err, 60));

        // User-initiated disconnects and opaque logon/InvalidOperation result=0 stay strictly blocked.
        let user_disc = "shared CM connect failed for 76561198000011002: broker remote failure stage=connect result=0 (disconnected:user_initiated)";
        assert!(!ResidentProxyRouter::is_cm_connect_remote_transport_disconnect(user_disc));
        assert!(ResidentProxyRouter::is_ambiguous_cm_zero_result(user_disc));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(user_disc, 60));

        // Dead/blackholed proxies also emit `stage=logon result=0 (disconnected:remote_or_transport)`
        // and `stage=connect result=0 (TIMEOUT)` -> allow migration on retry (`streak >= 2`).
        let logon_zero = "shared CM connect failed for 76561198000011002: broker remote failure stage=logon result=0 (disconnected:remote_or_transport)";
        assert!(ResidentProxyRouter::is_cm_connect_remote_transport_disconnect(logon_zero));
        assert!(!ResidentProxyRouter::is_ambiguous_cm_zero_result(logon_zero));
        assert!(!ResidentProxyRouter::should_migrate_on_retry(logon_zero, 0));
        assert!(ResidentProxyRouter::should_migrate_on_retry(logon_zero, 60));

        let connect_timeout = "shared CM connect failed for 76561198000011002: broker remote failure stage=connect result=0 (TIMEOUT) reason=connect_timeout";
        assert!(ResidentProxyRouter::is_cm_connect_remote_transport_disconnect(connect_timeout));
        assert!(!ResidentProxyRouter::is_ambiguous_cm_zero_result(connect_timeout));
        assert!(ResidentProxyRouter::should_migrate_on_retry(connect_timeout, 60));

        // Two distinct profiles hitting remote_or_transport on the same node quarantine it in memory.
        let nodes = vec![
            mk_node("p-0", "fp-0", "US-1", "198.51.100.1", 20001),
            mk_node("p-1", "fp-1", "SG-1", "198.51.100.2", 20002),
            mk_node("p-2", "fp-2", "JP-1", "198.51.100.3", 20003),
            mk_node("p-3", "fp-3", "HK-1", "198.51.100.4", 20004),
        ];
        let mut initial = HashMap::new();
        initial.insert("m-1".into(), "fp-0".into());
        initial.insert("m-2".into(), "fp-0".into());
        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, initial);
        let r1 = router
            .report_failure_and_migrate("m-1", "fp-0", remote_err, 1_000_000)
            .expect("1st account migrates off dead node");
        assert_ne!(r1.to_fp, "fp-0");
        assert!(!r1.node_quarantined);
        let r2 = router
            .report_failure_and_migrate("m-2", "fp-0", remote_err, 1_005_000)
            .expect("2nd account migrates and quarantines dead node");
        assert_ne!(r2.to_fp, "fp-0");
        assert!(r2.node_quarantined, "2 distinct profiles failing must quarantine dead node");
        let (unhealthy, _, _) = router.unhealthy_health_summary(1_005_000);
        assert!(unhealthy.contains(&"fp-0".to_string()));
    }

    #[test]
    fn large_pool_adaptive_outage_threshold_and_fixed_non_extending_pause_window() {
        // 24 distinct exits -> adaptive threshold = (24 / 3).clamp(2, 15) == 8.
        let mut nodes = Vec::new();
        for i in 0..24 {
            nodes.push(mk_node(
                &format!("p-{i}"),
                &format!("fp-{i}"),
                &format!("N-{i}"),
                &format!("198.51.100.{}", i + 1),
                20000 + i as u16,
            ));
        }
        let mut initial = HashMap::new();
        for i in 0..10 {
            initial.insert(format!("m-{i}"), format!("fp-{i}"));
        }
        let router = ResidentProxyRouter::new(PathBuf::from("."), nodes, initial);
        let err = "shared CM connect failed for 76561198000011002: broker remote failure stage=connect result=0 (disconnected:remote_or_transport)";

        // 2 dead exits out of 24 MUST NOT trigger global outage guard (both migrate cleanly).
        let r0 = router
            .report_failure_and_migrate("m-0", "fp-0", err, 1_000_000)
            .expect("1st dead exit migrates");
        assert_ne!(r0.to_fp, "fp-0");
        let r1 = router
            .report_failure_and_migrate("m-1", "fp-1", err, 1_010_000)
            .expect("2nd dead exit in 24-exit pool must still migrate without outage guard");
        assert_ne!(r1.to_fp, "fp-1");
        assert!(!router.is_migration_paused(1_010_000));

        // 3rd..7th distinct exits still below threshold 8.
        for i in 2..7 {
            let r = router
                .report_failure_and_migrate(&format!("m-{i}"), &format!("fp-{i}"), err, 1_015_000 + (i as i64) * 1_000)
                .expect("below threshold 8");
            assert_ne!(r.to_fp, format!("fp-{i}"));
        }
        assert!(!router.is_migration_paused(1_022_000));

        // 8th distinct exit within 60s trips the fixed 3-minute outage pause (epoch 0 -> 1).
        let pause_start = 1_025_000;
        let r7 = router.report_failure_and_migrate("m-7", "fp-7", err, pause_start);
        assert!(r7.is_none(), "8th distinct exit within 60s must trigger outage pause");
        assert!(router.is_migration_paused(pause_start));
        assert_eq!(router.outage_guard_epoch(), 1);

        // Retries DURING the pause window stay paused, but MUST NOT roll-extend the pause deadline.
        let mid_pause = pause_start + MULTI_EXIT_OUTAGE_PAUSE_MS - 10_000;
        assert!(router.report_failure_and_migrate("m-8", "fp-8", err, mid_pause).is_none());
        assert!(router.report_failure_and_migrate("m-9", "fp-9", err, mid_pause + 5_000).is_none());
        assert_eq!(router.outage_guard_epoch(), 1, "active pause must not infinitely bump epoch");

        // Immediately after the original 3-minute window expires, pause lifts and stale samples reset.
        let after_fixed_pause = pause_start + MULTI_EXIT_OUTAGE_PAUSE_MS + 1;
        assert!(!router.is_migration_paused(after_fixed_pause));
        let r_after = router
            .report_failure_and_migrate("m-8", "fp-8", err, after_fixed_pause)
            .expect("migration must resume after fixed pause expires without rolling livelock");
        assert_ne!(r_after.to_fp, "fp-8");
    }

    #[tokio::test]
    async fn ensure_bound_clash_nodes_ready_is_noop_when_all_bound_nodes_already_live() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/tmp")
            .join(format!("a3-resident-ensure-bound-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-0", "fp-0", "HK-1", "198.51.100.1", 20001),
                mk_node("p-1", "fp-1", "SG-1", "198.51.100.2", 20002),
            ],
            HashMap::new(),
        )
        .with_clash_source(
            Arc::new(ManagedMihomoPool::new(dir.clone())),
            None,
            false,
            Some(4),
        );
        let mut ready_meta = HashMap::new();
        ready_meta.insert(
            "fp-0".to_string(),
            ("p-0".to_string(), Some("198.51.100.1".to_string()), Some(50), 1000),
        );
        let mut required = HashSet::new();
        required.insert("fp-0".to_string());
        // All required fingerprints are already in initial group (group == None) -> Ok(0), no Mihomo spawned.
        let mounted = router
            .ensure_bound_clash_nodes_ready(&ready_meta, &required)
            .await
            .expect("already-live bound nodes must not spawn supplemental Mihomo");
        assert_eq!(mounted, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn independent_source_falls_back_to_shared_healthy_node_when_no_empty_exit_exists() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/tmp")
            .join(format!("a3-resident-indep-fallback-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = AccountNetworkStore::new(&dir);
        let mut net = AccountNetworkData::default();
        net.failover.enabled = true;
        for (id, fp, label, ip, port) in [
            ("p-src", "fp-src", "US-02", "198.51.100.10", 20101),
            ("p-excl", "fp-excl", "NL-01", "198.51.100.11", 20102),
            ("p-shared", "fp-shared", "JP-01", "198.51.100.12", 20103),
        ] {
            net.proxies.push(ManagedProxy {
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
                    latency_ms: 80,
                }),
                last_verification: None,
                quarantine: None,
                created_at: 1000,
            });
        }
        // Source account is `independent` on `p-src`; `p-excl` is occupied by ANOTHER independent
        // account (must remain off-limits); `p-shared` is occupied by a shared account (only valid fallback).
        net.bindings.insert(
            "76561198000000010".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000010".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-src".into()),
                allocation: "independent".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        net.bindings.insert(
            "76561198000000011".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000011".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-excl".into()),
                allocation: "independent".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        net.bindings.insert(
            "76561198000000012".into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: "76561198000000012".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-shared".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        store.save(&net).unwrap();

        let mut assign = HashMap::new();
        assign.insert("m-76561198000000010".into(), "fp-src".into());
        assign.insert("m-76561198000000011".into(), "fp-excl".into());
        assign.insert("m-76561198000000012".into(), "fp-shared".into());
        let router = Arc::new(ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-src", "fp-src", "US-02", "198.51.100.10", 20101),
                mk_node("p-excl", "fp-excl", "NL-01", "198.51.100.11", 20102),
                mk_node("p-shared", "fp-shared", "JP-01", "198.51.100.12", 20103),
            ],
            assign,
        ));
        let mut exit_occ = HashMap::new();
        exit_occ.insert("198.51.100.11".to_string(), (1, true));
        exit_occ.insert("198.51.100.12".to_string(), (1, false));

        let reservation = router
            .reserve_failure_migration_with_exclusions(
                "m-76561198000000010",
                "fp-src",
                "shared CM connect failed: stage=connect result=0 (disconnected:remote_or_transport)",
                10_000,
                false,
                &HashSet::new(),
                Some(&exit_occ),
                true,
            )
            .await
            .expect("independent account must fall back to non-exclusive shared node when no empty exit exists");
        assert_eq!(reservation.route().to_fp, "fp-shared");
        assert!(reservation.route().demote_allocation_to_shared);

        let committed = reservation
            .persist_and_commit("76561198000000010", 10_500)
            .await
            .expect("fallback migration must persist cleanly");
        assert_eq!(committed.to_fp, "fp-shared");

        let after = store.load().unwrap();
        let b = &after.bindings["76561198000000010"];
        assert_eq!(b.proxy_id.as_deref(), Some("p-shared"));
        assert_eq!(b.allocation, "shared");
        assert_eq!(b.revision, 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn single_account_node_quarantines_after_repeated_failures_and_reports_stranded() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/tmp")
            .join(format!("a3-resident-single-quarantine-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut assign = HashMap::new();
        assign.insert("m-sole".into(), "fp-0".into());
        let router = ResidentProxyRouter::new(
            dir.clone(),
            vec![
                mk_node("p-0", "fp-0", "US-02", "198.51.100.20", 20201),
                mk_node("p-1", "fp-1", "JP-01", "198.51.100.21", 20202),
                mk_node("p-2", "fp-2", "SG-01", "198.51.100.22", 20203),
                mk_node("p-3", "fp-3", "HK-01", "198.51.100.23", 20204),
            ],
            assign,
        );
        // Simulate all other nodes busy/exclusive so migration cannot pick a target on attempts 1..3,
        // forcing repeated failure reports against the single-account node `fp-0`.
        let mut all_excl = HashMap::new();
        all_excl.insert("198.51.100.21".to_string(), (1, true));
        all_excl.insert("198.51.100.22".to_string(), (1, true));
        all_excl.insert("198.51.100.23".to_string(), (1, true));
        let err = "proxy transport error: HTTP request error: connection reset";

        for i in 0..2 {
            assert!(router
                .report_failure_and_migrate_with_exclusions(
                    "m-sole",
                    "fp-0",
                    err,
                    10_000 + i * 1_000,
                    false,
                    &HashSet::new(),
                    Some(&all_excl),
                    false,
                )
                .is_none());
            let (fps, unhealthy, stranded) = router.unhealthy_health_summary(10_000 + i * 1_000);
            assert!(fps.is_empty() && unhealthy == 0 && stranded == 0);
        }

        // 3rd repeated failure from the sole active profile quarantines `fp-0` and reports 1 stranded account.
        assert!(router
            .report_failure_and_migrate_with_exclusions(
                "m-sole",
                "fp-0",
                err,
                13_000,
                false,
                &HashSet::new(),
                Some(&all_excl),
                false,
            )
            .is_none());
        let (fps, unhealthy, stranded) = router.unhealthy_health_summary(13_000);
        assert_eq!(fps, vec!["fp-0".to_string()]);
        assert_eq!(unhealthy, 1);
        assert_eq!(stranded, 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
