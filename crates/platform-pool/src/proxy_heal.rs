//! Runtime Clash proxy subscription rotation & dead-node self-healing (`P0-2b`).
//!
//! Safety & fail-closed invariants:
//! - Default disabled (`enabled = false`); must be explicitly opted in via `--enable-proxy-self-heal`.
//! - Strictly runs BETWEEN daemon pool rounds (never concurrently with active pool account workers),
//!   while `daemon.lock` is held.
//! - Enforces a bounded cooldown (`min_heal_interval_secs`, default 600s) so flapping networks
//!   cannot trigger probe storms, while latching any subscription rotation detected during cooldown
//!   so it executes once cooldown clears.
//! - Uses read-only SHA-256 hashing of the Clash subscription YAML (including auto-discovered Clash
//!   Verge config when `--clash-config` is omitted) to detect subscription refreshes, and tracks
//!   per-node consecutive transport/CM failures across rounds.
//! - Uses unhealthy-only migration (`rebind_unhealthy_only = true`): preserves disabled bindings,
//!   direct bindings, manual non-Clash proxies, healthy Clash bindings, and excludes disabled pool
//!   accounts from exit slot budgets.
//! - Supports cooperative shutdown cancellation (`stop_rx`) and fails closed BEFORE rewriting
//!   bindings if freshly probed ready proxies fall below `min_ready_proxies`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use a3_proxy::clash::discover_local_clash_source;
use a3_proxy::network_store::AccountNetworkStore;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::pool_types::sanitize_public_error;
use crate::pool_import::{
    import_clash_proxies, ImportClashProxiesArgs, ImportClashProxiesReport,
};
use crate::pool_types::PoolRunReport;

pub const DEFAULT_NODE_FAIL_THRESHOLD: u32 = 2;
pub const DEFAULT_MIN_READY_PROXIES: usize = 10;
pub const DEFAULT_MIN_HEAL_INTERVAL_SECS: u64 = 600;
pub const DEFAULT_HEAL_PROBE_LIMIT: usize = 100;
pub const DEFAULT_HEAL_MAX_ACCOUNTS_PER_EXIT: usize = 4;

#[derive(Debug, Clone)]
pub struct ProxyHealConfig {
    pub enabled: bool,
    pub clash_config: Option<PathBuf>,
    pub node_fail_threshold: u32,
    pub min_ready_proxies: usize,
    pub min_heal_interval_secs: u64,
    pub probe_limit: usize,
    pub max_accounts_per_exit: usize,
    pub allow_insecure_tls: bool,
}

impl Default for ProxyHealConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            clash_config: None,
            node_fail_threshold: DEFAULT_NODE_FAIL_THRESHOLD,
            min_ready_proxies: DEFAULT_MIN_READY_PROXIES,
            min_heal_interval_secs: DEFAULT_MIN_HEAL_INTERVAL_SECS,
            probe_limit: DEFAULT_HEAL_PROBE_LIMIT,
            max_accounts_per_exit: DEFAULT_HEAL_MAX_ACCOUNTS_PER_EXIT,
            allow_insecure_tls: false,
        }
    }
}

impl ProxyHealConfig {
    pub fn validate(&self, is_loopback_pool: bool) -> std::result::Result<(), String> {
        if !(1..=10).contains(&self.node_fail_threshold) {
            return Err(format!(
                "invalid proxy_heal.node_fail_threshold {} (must be within 1..=10)",
                self.node_fail_threshold
            ));
        }
        if !(1..=500).contains(&self.min_ready_proxies) {
            return Err(format!(
                "invalid proxy_heal.min_ready_proxies {} (must be within 1..=500)",
                self.min_ready_proxies
            ));
        }
        if !(60..=86_400).contains(&self.min_heal_interval_secs) {
            return Err(format!(
                "invalid proxy_heal.min_heal_interval_secs {} (must be within 60..=86400)",
                self.min_heal_interval_secs
            ));
        }
        if !(1..=200).contains(&self.probe_limit) {
            return Err(format!(
                "invalid proxy_heal.probe_limit {} (must be within 1..=200)",
                self.probe_limit
            ));
        }
        if self.min_ready_proxies > self.probe_limit {
            return Err(format!(
                "invalid proxy_heal config: min_ready_proxies ({}) cannot exceed probe_limit ({})",
                self.min_ready_proxies, self.probe_limit
            ));
        }
        if !(1..=20).contains(&self.max_accounts_per_exit) {
            return Err(format!(
                "invalid proxy_heal.max_accounts_per_exit {} (must be within 1..=20)",
                self.max_accounts_per_exit
            ));
        }
        if self.enabled && is_loopback_pool {
            return Err("proxy_heal is forbidden in loopback daemon mode".to_string());
        }
        Ok(())
    }

    pub fn public_view(&self) -> Value {
        json!({
            "enabled": self.enabled,
            "clashConfigConfigured": self.clash_config.is_some(),
            "nodeFailThreshold": self.node_fail_threshold,
            "minReadyProxies": self.min_ready_proxies,
            "minHealIntervalSecs": self.min_heal_interval_secs,
            "probeLimit": self.probe_limit,
            "maxAccountsPerExit": self.max_accounts_per_exit,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyHealSnapshot {
    pub enabled: bool,
    pub heals_attempted: u64,
    pub heals_succeeded: u64,
    pub heals_failed: u64,
    pub last_heal_at_ms: Option<i64>,
    pub last_trigger_reason: Option<String>,
    pub last_ready_proxies: Option<usize>,
    pub last_bound_accounts: Option<usize>,
    pub last_error: Option<String>,
}

/// Read-only SHA-256 hash of a Clash YAML config file (bounded to 16 MiB).
/// When `path` is a Clash Verge runtime `clash-verge.yaml` with sibling remote subscriptions
/// listed in `profiles.yaml`, folds every remote subscription's bytes into a deterministic
/// combined SHA-256 so updates to ANY subscription trigger `clash_config_rotated`.
pub fn hash_clash_config_file(path: &Path) -> std::result::Result<String, String> {
    let meta = std::fs::metadata(path)
        .map_err(|e| format!("failed to stat clash config: {e}"))?;
    if !meta.is_file() || meta.len() > 16 * 1024 * 1024 {
        return Err("clash config must be a regular file <= 16 MiB".into());
    }
    let bytes = std::fs::read(path)
        .map_err(|e| format!("failed to read clash config: {e}"))?;
    let extras = a3_proxy::clash::discover_clash_verge_remote_profile_paths(path);
    let mut h = Sha256::new();
    h.update(&bytes);
    if !extras.is_empty() {
        h.update(b"\0");
        for extra in extras {
            if let Ok(extra_bytes) = std::fs::read(&extra) {
                if let Some(name) = extra.file_name().and_then(|n| n.to_str()) {
                    h.update(name.as_bytes());
                }
                h.update(b"\0");
                h.update(&extra_bytes);
                h.update(b"\0");
            }
        }
    }
    Ok(hex::encode(h.finalize()))
}

/// Resolves the active Clash YAML path: uses explicit path if provided, otherwise falls back to
/// auto-discovery of the local Clash Verge / Mihomo configuration.
pub fn resolve_watched_clash_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    discover_local_clash_source().config_path
}

pub fn is_missing_or_invalid_clash_binding_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("no supported clash node matched")
        || lower.contains("missing from the current subscription")
        || (lower.contains("clash fingerprint") && lower.contains("fallback label"))
        || lower.contains("failed last verification")
        || lower.contains("failed last probe")
        || lower.contains("exit ip changed")
        || lower.contains("is quarantined")
        || lower.contains("node not found")
        || (lower.contains("clash") && lower.contains("not found"))
        || (lower.contains("bound proxy") && lower.contains("not found"))
}

fn is_proxy_or_cm_transport_failure(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("stage connect")
        || lower.contains("proxy")
        || lower.contains("mihomo")
        || lower.contains("clash")
        || lower.contains("selector")
        || lower.contains("timed out")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("unexpected eof")
        || lower.contains("dns")
        || is_missing_or_invalid_clash_binding_error(err)
}

/// Stateful cross-round tracker deciding when a Clash proxy re-probe & safe rebind is justified.
#[derive(Debug, Default)]
pub struct ProxyHealTracker {
    last_config_path: Option<PathBuf>,
    last_config_sha256: Option<String>,
    pending_config_rotation: bool,
    pending_config_snapshot: Option<(PathBuf, String)>,
    node_consecutive_failures: BTreeMap<String, u32>,
    last_heal_at_ms: Option<i64>,
}

impl ProxyHealTracker {
    pub fn seed_config_hash(&mut self, clash_config: Option<&Path>) {
        if let Some(path) = resolve_watched_clash_path(clash_config) {
            if let Ok(h) = hash_clash_config_file(&path) {
                self.last_config_path = Some(path);
                self.last_config_sha256 = Some(h);
                self.pending_config_rotation = false;
                self.pending_config_snapshot = None;
            }
        }
    }

    pub fn cooldown_active(&self, now_ms: i64, min_interval_secs: u64) -> bool {
        let Some(last) = self.last_heal_at_ms else {
            return false;
        };
        let min_ms = (min_interval_secs as i64).saturating_mul(1_000);
        now_ms.saturating_sub(last) < min_ms
    }

    pub fn evaluate_resident(
        &mut self,
        cfg: &ProxyHealConfig,
        clash_config: Option<&Path>,
        health: &ProxyHealHealth,
        now_ms: i64,
    ) -> Option<String> {
        self.evaluate_after_round(cfg, clash_config, None, health.ready_count, now_ms)
            .or_else(|| {
                if !cfg.enabled || self.cooldown_active(now_ms, cfg.min_heal_interval_secs) {
                    return None;
                }
                if health.missing_bound_fingerprints > 0 {
                    return Some(format!(
                        "resident_missing_clash_fingerprints (count={})",
                        health.missing_bound_fingerprints
                    ));
                }
                (!health.reprobe.is_empty()).then(|| "resident_unhealthy_clash_bindings".into())
            })
    }

    /// Returns node labels currently suspected of transport failures so `import_clash_proxies`
    /// prioritizes freshly re-probing them even if they sit beyond `probe_limit`.
    pub fn suspect_node_labels(&self) -> Vec<String> {
        self.node_consecutive_failures.keys().cloned().collect()
    }

    /// Evaluates the latest completed pool round + Clash config hash + ready proxy count.
    /// Returns `Some(reason)` when a self-heal re-probe/rebind should run (and cooldown is clear).
    pub fn evaluate_after_round(
        &mut self,
        cfg: &ProxyHealConfig,
        clash_config: Option<&Path>,
        round_report: Option<&PoolRunReport>,
        ready_proxy_count: Option<usize>,
        now_ms: i64,
    ) -> Option<String> {
        if !cfg.enabled {
            return None;
        }

        // 1. Update per-node consecutive transport/CM failure counters from this round.
        let mut nodes_seen: BTreeSet<String> = BTreeSet::new();
        let mut nodes_with_success: BTreeSet<String> = BTreeSet::new();
        let mut nodes_with_transport_fail: BTreeMap<String, usize> = BTreeMap::new();
        let mut missing_node_errors = 0usize;
        if let Some(report) = round_report {
            for acct in &report.accounts {
                let label = acct
                    .clash_node_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(lbl) = label {
                    nodes_seen.insert(lbl.to_string());
                }
                if acct.state == "completed" {
                    if let Some(lbl) = label {
                        nodes_with_success.insert(lbl.to_string());
                    }
                } else if let Some(err) = acct.error.as_deref() {
                    if is_missing_or_invalid_clash_binding_error(err) {
                        missing_node_errors += 1;
                    }
                    if is_proxy_or_cm_transport_failure(err) {
                        if let Some(lbl) = label {
                            *nodes_with_transport_fail
                                .entry(lbl.to_string())
                                .or_insert(0) += 1;
                        }
                    }
                }
            }
        }
        // Any node observed in this round that either had a success OR had zero transport failures
        // (e.g. only non-transport business/credential errors) breaks its consecutive outage streak.
        for lbl in &nodes_seen {
            if nodes_with_success.contains(lbl) || !nodes_with_transport_fail.contains_key(lbl) {
                self.node_consecutive_failures.remove(lbl);
            }
        }
        let mut tripped_node: Option<String> = None;
        for (lbl, _fail_cnt) in &nodes_with_transport_fail {
            // Only count a node as failed when ZERO accounts succeeded on it in this round
            // (distinguishes node-level outage from single-account credential issues!).
            if !nodes_with_success.contains(lbl) {
                let streak = self
                    .node_consecutive_failures
                    .entry(lbl.clone())
                    .or_insert(0);
                *streak = streak.saturating_add(1);
                if *streak >= cfg.node_fail_threshold && tripped_node.is_none() {
                    tripped_node = Some(format!(
                        "node_consecutive_failures:{} (streak={})",
                        sanitize_public_error(lbl),
                        *streak
                    ));
                }
            }
        }

        // 2. Check Clash config path/SHA-256 rotation (latched across cooldown & failed heals).
        if let Some(path) = clash_config.map(PathBuf::from) {
            if let Ok(cur_hash) = hash_clash_config_file(&path) {
                match (
                    self.last_config_path.as_deref(),
                    self.last_config_sha256.as_deref(),
                ) {
                    (Some(prev_path), Some(prev_hash)) => {
                        if prev_path != path.as_path() || prev_hash != cur_hash {
                            self.pending_config_rotation = true;
                            self.pending_config_snapshot = Some((path, cur_hash));
                        } else {
                            self.pending_config_rotation = false;
                            self.pending_config_snapshot = None;
                        }
                    }
                    _ => {
                        self.last_config_path = Some(path);
                        self.last_config_sha256 = Some(cur_hash);
                    }
                }
            }
        }

        if self.cooldown_active(now_ms, cfg.min_heal_interval_secs) {
            return None;
        }

        if self.pending_config_rotation {
            return Some("clash_config_rotated".into());
        }
        if missing_node_errors > 0 {
            return Some(format!(
                "missing_clash_node_bindings (count={missing_node_errors})"
            ));
        }
        if let Some(reason) = tripped_node {
            return Some(reason);
        }
        if let Some(ready) = ready_proxy_count {
            if ready < cfg.min_ready_proxies {
                return Some(format!(
                    "ready_proxies_below_floor ({ready}/{})",
                    cfg.min_ready_proxies
                ));
            }
        }
        None
    }

    pub fn has_pending_heal(&self) -> bool {
        self.pending_config_rotation || !self.node_consecutive_failures.is_empty()
    }

    pub fn record_heal_attempt(&mut self, now_ms: i64, succeeded: bool) {
        self.last_heal_at_ms = Some(now_ms);
        if succeeded {
            self.node_consecutive_failures.clear();
            if let Some((path, hash)) = self.pending_config_snapshot.take() {
                self.last_config_path = Some(path);
                self.last_config_sha256 = Some(hash);
            }
            self.pending_config_rotation = false;
        }
    }
}

/// Runs a controlled Clash re-probe + safe unhealthy-only rebind between daemon rounds.
pub async fn run_proxy_self_heal(
    data_dir: &Path,
    cfg: &ProxyHealConfig,
    priority_fingerprints: Vec<String>,
    stop_rx: Option<watch::Receiver<bool>>,
) -> std::result::Result<ImportClashProxiesReport, String> {
    if !cfg.enabled {
        return Err("proxy_heal is disabled (enabled=false)".to_string());
    }
    cfg.validate(false)?;
    import_clash_proxies(ImportClashProxiesArgs {
        data_dir: data_dir.to_path_buf(),
        clash_config: cfg.clash_config.clone(),
        probe_limit: cfg.probe_limit,
        auto_bind: true,
        rebind_existing: false,
        rebind_unhealthy_only: true,
        min_ready_proxies: Some(cfg.min_ready_proxies),
        priority_fingerprints,
        stop_rx,
        max_accounts_per_exit: cfg.max_accounts_per_exit,
        allow_insecure_tls: cfg.allow_insecure_tls,
        timeout_secs: 15,
    })
    .await
}

/// Lightweight read-only query counting ONLY healthy, non-public, non-quarantined Clash proxies
/// directly from `account-network.dpapi.json` (never decrypts `accounts.dpapi.json` or scans SQLite).
pub fn query_ready_proxy_count(data_dir: &Path) -> std::result::Result<usize, String> {
    Ok(query_proxy_heal_health(data_dir)?.ready_count.unwrap_or(0))
}

#[derive(Default)]
pub struct ProxyHealHealth {
    pub ready_count: Option<usize>,
    pub ready_fps: std::collections::HashSet<String>,
    pub reprobe: Vec<String>,
    /// Active (non-disabled) accounts whose bound Clash fingerprint no longer exists in the
    /// active Clash subscription YAML (e.g. rotated while the daemon was offline/restarting).
    pub missing_bound_fingerprints: usize,
}

pub fn query_proxy_heal_health(data_dir: &Path) -> std::result::Result<ProxyHealHealth, String> {
    query_proxy_heal_health_with_config(data_dir, None, false)
}

pub fn query_proxy_heal_health_with_config(
    data_dir: &Path,
    clash_config: Option<&Path>,
    allow_insecure_tls: bool,
) -> std::result::Result<ProxyHealHealth, String> {
    let store = AccountNetworkStore::new(data_dir);
    if !crate::pool_types::check_regular_db_file(store.path())? {
        return Ok(ProxyHealHealth {
            ready_count: Some(0),
            ready_fps: std::collections::HashSet::new(),
            reprobe: Vec::new(),
            missing_bound_fingerprints: 0,
        });
    }
    let net = store
        .load()
        .map_err(|e| format!("failed to read account-network store: {e}"))?;
    let live_fps: Option<std::collections::HashSet<String>> = clash_config.and_then(|path| {
        crate::pool_types::load_clash_nodes_from_source(Some(path), allow_insecure_tls)
            .ok()
            .and_then(|(_, _, doc)| {
                let fps: std::collections::HashSet<String> = doc
                    .nodes
                    .into_iter()
                    .filter(|n| n.supported)
                    .map(|n| n.fingerprint)
                    .collect();
                (!fps.is_empty()).then_some(fps)
            })
    });
    let mut ready_fps = std::collections::HashSet::new();
    let ready = net
        .proxies
        .iter()
        .filter(|p| {
            p.source == "clash-local-import"
                && p.is_ready()
                && p.fixed_exit
                && p.quarantine.is_none()
                && !p.is_exit_changed()
                && !net.is_public_proxy(p)
                && !p.last_verification.as_ref().is_some_and(|v| {
                    v.status.eq_ignore_ascii_case("failed")
                        || v.status.eq_ignore_ascii_case("changed")
                })
                && live_fps.as_ref().is_none_or(|fps| {
                    p.clash_fingerprint
                        .as_deref()
                        .is_some_and(|fp| fps.contains(fp))
                })
        })
        .inspect(|p| {
            if let Some(fp) = p.clash_fingerprint.as_ref() {
                ready_fps.insert(fp.clone());
            }
        })
        .count();
    let mut reprobe: BTreeSet<String> = BTreeSet::new();
    let mut missing_bound: Vec<(String, Option<String>)> = Vec::new();
    for (sid, b) in &net.bindings {
        if !b.enabled || b.mode != "proxy" {
            continue;
        }
        let Some(id) = b.proxy_id.as_deref() else {
            continue;
        };
        match net.find_proxy(id) {
            Some(p) if p.source == "clash-local-import" => {
                let unhealthy = p.quarantine.is_some()
                    || p.is_exit_changed()
                    || p.last_verification.as_ref().is_some_and(|v| {
                        v.status.eq_ignore_ascii_case("failed")
                            || v.status.eq_ignore_ascii_case("changed")
                    });
                let missing_in_sub = live_fps.as_ref().is_some_and(|fps| {
                    !p.clash_fingerprint
                        .as_deref()
                        .is_some_and(|fp| fps.contains(fp))
                });
                let key = p
                    .clash_node_name
                    .clone()
                    .or_else(|| p.clash_fingerprint.clone());
                if unhealthy {
                    if let Some(k) = key.clone() {
                        reprobe.insert(k);
                    }
                }
                if missing_in_sub {
                    missing_bound.push((sid.clone(), key));
                }
            }
            None if id.starts_with("clash-") => {
                reprobe.insert(id.to_string());
            }
            _ => {}
        }
    }
    // Exclude disabled/quarantined pool accounts (which `import_clash_proxies` intentionally skips)
    // so a disabled account's stale binding never causes repeated self-heal loops.
    let mut missing_bound_fingerprints = 0usize;
    if !missing_bound.is_empty() {
        let disabled_sids: std::collections::HashSet<String> =
            crate::pool_import::load_accounts_store_with_disabled(data_dir)
                .map(|(_, disabled)| disabled.into_keys().collect())
                .unwrap_or_default();
        for (sid, key) in missing_bound {
            if !disabled_sids.contains(&sid) {
                missing_bound_fingerprints += 1;
                if let Some(k) = key {
                    reprobe.insert(k);
                }
            }
        }
    }
    Ok(ProxyHealHealth {
        ready_count: Some(ready),
        ready_fps,
        reprobe: reprobe.into_iter().collect(),
        missing_bound_fingerprints,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool_types::AccountRuntimeStatus;
    use uuid::Uuid;

    fn make_acct(label: Option<&str>, state: &str, err: Option<&str>) -> AccountRuntimeStatus {
        AccountRuntimeStatus {
            profile: "m-76561190000000001".into(),
            steam_id: Some("76561190000000001".into()),
            state: state.into(),
            proxy_route: Some("clash".into()),
            clash_node_label: label.map(str::to_string),
            logout_status: None,
            blocked_reason: None,
            disconnect_reason: None,
            error: err.map(str::to_string),
            engine: None,
            session_cycles_completed: 0,
            updated_at_ms: 1,
        }
    }

    fn make_report(accounts: Vec<AccountRuntimeStatus>) -> PoolRunReport {
        PoolRunReport {
            mode: "live-pool-gameplay".into(),
            ok: false,
            backend_config: json!({}),
            automation_config: json!({}),
            auth_concurrency: 2,
            stagger_ms: 0,
            mihomo_groups: 1,
            total_accounts: accounts.len(),
            completed_accounts: accounts.iter().filter(|a| a.state == "completed").count(),
            blocked_accounts: 0,
            failed_accounts: accounts.iter().filter(|a| a.state == "failed").count(),
            accounts,
            error: None,
        }
    }

    #[test]
    fn config_rejects_min_ready_proxies_above_probe_limit() {
        let mut cfg = ProxyHealConfig::default();
        cfg.enabled = true;
        cfg.probe_limit = 5;
        cfg.min_ready_proxies = 10;
        assert!(cfg.validate(false).is_err());
        cfg.min_ready_proxies = 5;
        assert!(cfg.validate(false).is_ok());
    }

    #[test]
    fn tracker_distinguishes_node_outage_from_single_account_and_business_errors() {
        let mut cfg = ProxyHealConfig::default();
        cfg.enabled = true;
        cfg.node_fail_threshold = 2;
        cfg.min_heal_interval_secs = 600;
        let mut tracker = ProxyHealTracker::default();

        // Node DE-A01 has 1 success + 1 failure -> single-account issue, MUST NOT trigger node heal!
        // Node JP-FREE-6 has 1 transport failure -> streak = 1.
        let r1 = make_report(vec![
            make_acct(Some("DE-A01"), "completed", None),
            make_acct(Some("DE-A01"), "failed", Some("stage connect: result=0")),
            make_acct(Some("JP-FREE-6"), "failed", Some("stage connect: result=0")),
        ]);
        assert!(tracker
            .evaluate_after_round(&cfg, None, Some(&r1), Some(29), 1_000_000)
            .is_none());

        // Intervening non-transport business failure resets JP-FREE-6 transport streak!
        let r_biz = make_report(vec![make_acct(
            Some("JP-FREE-6"),
            "failed",
            Some("stage ticket: result=0"),
        )]);
        assert!(tracker
            .evaluate_after_round(&cfg, None, Some(&r_biz), Some(29), 1_020_000)
            .is_none());
        assert!(tracker.suspect_node_labels().is_empty());

        // Now 2 consecutive transport failures on JP-FREE-6 trip node_fail_threshold=2.
        let r2 = make_report(vec![make_acct(
            Some("JP-FREE-6"),
            "failed",
            Some("stage connect: result=0"),
        )]);
        assert!(tracker
            .evaluate_after_round(&cfg, None, Some(&r2), Some(29), 1_040_000)
            .is_none());
        let trigger = tracker.evaluate_after_round(&cfg, None, Some(&r2), Some(29), 1_060_000);
        assert!(
            trigger
                .as_deref()
                .is_some_and(|s| s.contains("node_consecutive_failures:JP-FREE-6")),
            "expected JP-FREE-6 trigger, got: {trigger:?}"
        );

        // Real selector-mismatch error with clash_node_label=None triggers missing_clash_node_bindings!
        tracker.record_heal_attempt(1_060_000, true);
        let r_rot = make_report(vec![make_acct(
            None,
            "failed",
            Some("no supported Clash node matched fingerprint abcdef"),
        )]);
        let trig_rot = tracker.evaluate_after_round(&cfg, None, Some(&r_rot), Some(29), 1_700_000);
        assert!(trig_rot
            .as_deref()
            .is_some_and(|s| s.contains("missing_clash_node_bindings")));
    }

    #[test]
    fn tracker_latches_clash_config_rotation_across_cooldown_and_failed_heal() {
        let dir = std::env::temp_dir().join(format!("a3-heal-hash-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let yaml = dir.join("sub.yaml");
        std::fs::write(&yaml, "proxies:\n  - name: A\n").unwrap();

        let mut cfg = ProxyHealConfig::default();
        cfg.enabled = true;
        cfg.min_heal_interval_secs = 600;
        let mut tracker = ProxyHealTracker::default();
        tracker.seed_config_hash(Some(&yaml));

        // Simulate a prior heal at t=1_000_000 -> cooldown active until 1_600_000.
        tracker.record_heal_attempt(1_000_000, true);

        // File rotates DURING cooldown -> suppressed now, but MUST stay latched!
        std::fs::write(&yaml, "proxies:\n  - name: B\n").unwrap();
        assert!(tracker
            .evaluate_after_round(&cfg, Some(&yaml), None, Some(29), 1_100_000)
            .is_none());

        // After cooldown clears, latched rotation fires!
        let trig = tracker.evaluate_after_round(&cfg, Some(&yaml), None, Some(29), 1_700_000);
        assert_eq!(trig.as_deref(), Some("clash_config_rotated"));

        // If heal FAILS, rotation MUST remain latched for retry after next cooldown!
        tracker.record_heal_attempt(1_700_000, false);
        let trig_retry = tracker.evaluate_after_round(&cfg, Some(&yaml), None, Some(29), 2_400_000);
        assert_eq!(trig_retry.as_deref(), Some("clash_config_rotated"));

        // Once heal SUCCEEDS, baseline hash advances and clears latch!
        tracker.record_heal_attempt(2_400_000, true);
        assert!(tracker
            .evaluate_after_round(&cfg, Some(&yaml), None, Some(29), 3_100_000)
            .is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resident_reprobes_quarantined_bindings_even_with_enough_ready_nodes() {
        let mut tracker = ProxyHealTracker::default();
        let cfg = ProxyHealConfig {
            enabled: true,
            ..ProxyHealConfig::default()
        };
        let health = ProxyHealHealth {
            ready_count: Some(36),
            reprobe: vec!["quarantined-node".into()],
            missing_bound_fingerprints: 0,
            ..Default::default()
        };
        assert_eq!(
            tracker
                .evaluate_resident(&cfg, None, &health, 1_000_000)
                .as_deref(),
            Some("resident_unhealthy_clash_bindings")
        );
        tracker.record_heal_attempt(1_000_000, false);
        assert!(tracker
            .evaluate_resident(&cfg, None, &health, 1_100_000)
            .is_none());
        assert!(tracker
            .evaluate_resident(&cfg, None, &health, 1_700_000)
            .is_some());
    }

    #[test]
    fn resident_triggers_heal_when_bound_fingerprints_rotated_offline() {
        let mut tracker = ProxyHealTracker::default();
        let cfg = ProxyHealConfig {
            enabled: true,
            ..ProxyHealConfig::default()
        };
        let health = ProxyHealHealth {
            ready_count: Some(40),
            reprobe: Vec::new(),
            missing_bound_fingerprints: 12,
            ..Default::default()
        };
        assert_eq!(
            tracker
                .evaluate_resident(&cfg, None, &health, 1_000_000)
                .as_deref(),
            Some("resident_missing_clash_fingerprints (count=12)")
        );
        // Cooldown prevents spin-looping if heal fails or a node remains missing.
        tracker.record_heal_attempt(1_000_000, false);
        assert!(tracker
            .evaluate_resident(&cfg, None, &health, 1_200_000)
            .is_none());
        assert_eq!(
            tracker
                .evaluate_resident(&cfg, None, &health, 1_700_000)
                .as_deref(),
            Some("resident_missing_clash_fingerprints (count=12)")
        );
    }
}
