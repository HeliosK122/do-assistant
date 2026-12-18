//! Production multi-AppId Steam CM Broker client (`SteamKit2 3.5.0`) with runtime
//! owner-tracked `register_game` / `unregister_game` hot-plug support, Win32 Job Object
//! lifecycle binding, generation-ordered session mirrors, route-matched session reuse,
//! structured disconnect diagnostics, RAII pending-RPC cleanup, and multi-chunk inventory framing.

use base64::Engine as _;
use platform_win::PluginJobObject;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, oneshot, Mutex as AsyncMutex};
use uuid::Uuid;

const DISCONNECT_CHANNEL_CAPACITY: usize = 1024;
const MAX_CLOSED_GENS_PER_ACCOUNT: usize = 64;
const MAX_SYNTHETIC_HISTORY_LEASES: usize = 16384;
const MAX_INVENTORY_CHUNKS: usize = 4096;
const MAX_INVENTORY_BYTES: usize = 16 * 1024 * 1024;

fn format_remote_failure(
    stage: &str,
    result: i64,
    name: &str,
    endpoint: Option<&str>,
    proxy_fingerprint: Option<&str>,
    session_generation: Option<&str>,
    user_initiated: Option<bool>,
    logged_off_result: Option<i64>,
    error_kind: Option<&str>,
    cause_kind: Option<&str>,
    reason: Option<&str>,
) -> String {
    let mut out = format!("broker remote failure stage={stage} result={result} ({name})");
    if let Some(ep) = endpoint {
        out.push_str(&format!(" endpoint={ep}"));
    }
    if let Some(fp) = proxy_fingerprint {
        out.push_str(&format!(" proxyFingerprint={fp}"));
    }
    if let Some(sg) = session_generation {
        out.push_str(&format!(" sessionGeneration={sg}"));
    }
    if let Some(ui) = user_initiated {
        out.push_str(&format!(" userInitiated={ui}"));
    }
    if let Some(lr) = logged_off_result {
        out.push_str(&format!(" loggedOffResult={lr}"));
    }
    if let Some(ek) = error_kind {
        out.push_str(&format!(" errorKind={ek}"));
    }
    if let Some(ck) = cause_kind {
        out.push_str(&format!(" causeKind={ck}"));
    }
    if let Some(r) = reason {
        if r != name {
            out.push_str(&format!(" reason={r}"));
        }
    }
    out
}

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("disallowed or unregistered (app_id={0}, identity={1})")]
    DisallowedGame(u32, String),
    #[error("conflicting game identity for app_id={0}")]
    ConflictingGameIdentity(u32),
    #[error("ticket lease not found or not owned by client: {0}")]
    UnknownLease(String),
    #[error("broker disconnected (EOF or respawned)")]
    Disconnected,
    #[error("broker io error: {0}")]
    Io(String),
    #[error(
        "{}",
        format_remote_failure(
            .stage,
            *.result,
            .name,
            .endpoint.as_deref(),
            .proxy_fingerprint.as_deref(),
            .session_generation.as_deref(),
            *.user_initiated,
            *.logged_off_result,
            .error_kind.as_deref(),
            .cause_kind.as_deref(),
            .reason.as_deref()
        )
    )]
    RemoteFailure {
        stage: String,
        result: i64,
        name: String,
        endpoint: Option<String>,
        proxy_fingerprint: Option<String>,
        session_generation: Option<String>,
        user_initiated: Option<bool>,
        logged_off_result: Option<i64>,
        error_kind: Option<String>,
        cause_kind: Option<String>,
        reason: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BrokerDisconnectEvent {
    pub steam_id: String,
    pub session_generation: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_initiated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logged_off_result: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionStatusSnapshot {
    pub steam_id: String,
    pub connected: bool,
    pub session_generation: String,
    pub active_app_ids: Vec<u32>,
    pub active_ticket_count: usize,
    pub games_played_updates: u64,
    pub cm_connect_count: u64,
    #[serde(default)]
    pub cm_connect_attempts: u64,
    #[serde(default)]
    pub cm_reuse_count: u64,
    #[serde(default)]
    pub cm_close_count: u64,
    #[serde(default)]
    pub network_revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_close_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_close_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_close_user_initiated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_logged_off_result: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cause_kind: Option<String>,
}

impl SessionStatusSnapshot {
    fn new_empty(steam_id: impl Into<String>) -> Self {
        Self {
            steam_id: steam_id.into(),
            connected: false,
            session_generation: String::new(),
            active_app_ids: Vec::new(),
            active_ticket_count: 0,
            games_played_updates: 0,
            cm_connect_count: 0,
            cm_connect_attempts: 0,
            cm_reuse_count: 0,
            cm_close_count: 0,
            network_revision: 0,
            endpoint: None,
            route_fingerprint: None,
            last_close_reason: None,
            last_close_stage: None,
            last_close_user_initiated: None,
            last_logged_off_result: None,
            last_error_kind: None,
            last_cause_kind: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PresenceAcquireResult {
    pub session_generation: String,
    pub active_app_ids: Vec<u32>,
    pub reused_session: bool,
}

#[derive(Debug, Clone)]
pub struct TicketAcquireResult {
    pub lease: String,
    pub app_id: u32,
    pub identity: String,
    pub active_app_ids: Vec<u32>,
    pub ticket_b64: String,
    /// Immutable process epoch of the exact broker handle that issued this ticket.
    pub process_epoch: u64,
}

#[derive(Debug, Clone)]
pub struct ClientReleaseResult {
    pub affected_accounts: usize,
    pub released_tickets: usize,
}

#[derive(Debug, Clone)]
pub struct TbhReadonlyProbeResult {
    pub sub_proof_ok: bool,
    pub sub_mask: Option<i64>,
    pub inventory_ok: bool,
    pub inventory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SteamInventorySnapshot {
    pub app_id: u32,
    pub etag: Option<String>,
    pub item_json: String,
    pub removed_item_ids: Vec<String>,
    pub inventory_bytes: u64,
    pub observed_at_ms: i64,
    pub source: String,
}

#[derive(Debug, Default)]
struct InventoryChunkAccumulator {
    count: usize,
    total_bytes: usize,
    chunks: BTreeMap<usize, Vec<u8>>,
    corrupted: bool,
}

impl InventoryChunkAccumulator {
    fn push(&mut self, index: Option<usize>, data_b64: Option<&str>) {
        self.count = self.count.saturating_add(1);
        if self.corrupted || self.count > MAX_INVENTORY_CHUNKS {
            self.corrupted = true;
            self.chunks.clear();
            return;
        }
        let (Some(idx), Some(b64)) = (index, data_b64) else {
            self.corrupted = true;
            self.chunks.clear();
            return;
        };
        if idx >= MAX_INVENTORY_CHUNKS || self.chunks.contains_key(&idx) {
            self.corrupted = true;
            self.chunks.clear();
            return;
        }
        let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(b64.trim()) else {
            self.corrupted = true;
            self.chunks.clear();
            return;
        };
        if self.total_bytes.saturating_add(decoded.len()) > MAX_INVENTORY_BYTES {
            self.corrupted = true;
            self.chunks.clear();
            return;
        }
        self.total_bytes += decoded.len();
        self.chunks.insert(idx, decoded);
    }

    fn finish(self, expected_chunks: usize, expected_bytes: usize) -> Result<String, String> {
        if self.corrupted {
            return Err("inventory chunk stream corrupted or exceeded limit".into());
        }
        if self.count != expected_chunks || self.chunks.len() != expected_chunks {
            return Err(format!(
                "inventory chunk count mismatch: expected={expected_chunks}, observed={}",
                self.count
            ));
        }
        if self.total_bytes != expected_bytes {
            return Err(format!(
                "inventory byte count mismatch: expected={expected_bytes}, observed={}",
                self.total_bytes
            ));
        }
        let mut out = Vec::with_capacity(self.total_bytes);
        for idx in 0..expected_chunks {
            let Some(chunk) = self.chunks.get(&idx) else {
                return Err(format!("missing inventory chunk index {idx}"));
            };
            out.extend_from_slice(chunk);
        }
        String::from_utf8(out).map_err(|e| format!("inventory payload invalid utf-8: {e}"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RouteMatchKey {
    account: String,
    network_revision: i64,
    endpoint: String,
    route_fingerprint: Option<String>,
    local_proxy_uri: Option<String>,
    network_mode: Option<String>,
}

impl RouteMatchKey {
    fn from_connect_args(
        account: &str,
        endpoint: &str,
        network: Option<&Value>,
        route_fp: Option<&str>,
    ) -> Self {
        let network_revision = network
            .and_then(|n| n.get("revision"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let route_fingerprint = route_fp
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let local_proxy_uri = network
            .and_then(|n| n.pointer("/proxy/uri"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let network_mode = network
            .and_then(|n| n.get("mode"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        Self {
            account: account.to_string(),
            network_revision,
            endpoint: endpoint.to_string(),
            route_fingerprint,
            local_proxy_uri,
            network_mode,
        }
    }

    fn matches_ignoring_endpoint(&self, other: &Self) -> bool {
        self.account == other.account
            && self.network_revision == other.network_revision
            && self.route_fingerprint == other.route_fingerprint
            && self.local_proxy_uri == other.local_proxy_uri
            && self.network_mode == other.network_mode
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CloseDiagnostics {
    reason: String,
    stage: Option<String>,
    endpoint: Option<String>,
    proxy_fingerprint: Option<String>,
    user_initiated: Option<bool>,
    logged_off_result: Option<i64>,
    error_kind: Option<String>,
    cause_kind: Option<String>,
}

impl CloseDiagnostics {
    fn from_session_state_event(val: &Value) -> Self {
        Self {
            reason: non_empty_str(val.get("reason")).unwrap_or_else(|| "closed".to_string()),
            stage: non_empty_str(val.get("stage")),
            endpoint: non_empty_str(val.get("endpoint")),
            proxy_fingerprint: non_empty_str(val.get("proxyFingerprint")),
            user_initiated: val.get("userInitiated").and_then(Value::as_bool),
            logged_off_result: val.get("loggedOffResult").and_then(Value::as_i64),
            error_kind: non_empty_str(val.get("errorKind")),
            cause_kind: non_empty_str(val.get("causeKind")),
        }
    }

    fn apply_to_snapshot(&self, snap: &mut SessionStatusSnapshot) {
        snap.last_close_reason = Some(self.reason.clone());
        snap.last_close_stage = self.stage.clone();
        snap.last_close_user_initiated = self.user_initiated;
        snap.last_logged_off_result = self.logged_off_result;
        snap.last_error_kind = self.error_kind.clone();
        snap.last_cause_kind = self.cause_kind.clone();
        if let Some(ref ep) = self.endpoint {
            snap.endpoint = Some(ep.clone());
        }
        if let Some(ref fp) = self.proxy_fingerprint {
            if snap.route_fingerprint.is_none() {
                snap.route_fingerprint = Some(fp.clone());
            }
        }
    }

    fn to_disconnect_event(&self, steam_id: &str, session_generation: &str) -> BrokerDisconnectEvent {
        BrokerDisconnectEvent {
            steam_id: steam_id.to_string(),
            session_generation: session_generation.to_string(),
            reason: self.reason.clone(),
            stage: self.stage.clone(),
            endpoint: self.endpoint.clone(),
            proxy_fingerprint: self.proxy_fingerprint.clone(),
            user_initiated: self.user_initiated,
            logged_off_result: self.logged_off_result,
            error_kind: self.error_kind.clone(),
            cause_kind: self.cause_kind.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct MirrorEntry {
    snapshot: SessionStatusSnapshot,
    route: Option<RouteMatchKey>,
}

/// Ordered per-account session mirror state machine protected by a single mutex.
/// Tracks recently closed generations per account so a `session-state` close event
/// can NEVER be overwritten by a late connect ACK, and a stale close event for a
/// superseded generation can NEVER clobber a newer connected session.
#[derive(Debug, Default)]
struct MirrorState {
    /// Active broker child process epoch owning this mirror; set to `Some(handle.process_epoch)`
    /// ONLY when a candidate becomes ready/active, and cleared to `None` inside `mirror.lock()`
    /// during the active handle's EOF handling so late `DeliveredRpc::adopt()` calls from a dead
    /// process can NEVER resurrect ghost sessions and a failed respawn candidate's late EOF can
    /// NEVER clear a healthy successor's `active_epoch`.
    active_epoch: Option<u64>,
    /// Next unique monotonic epoch to allocate for every spawn/respawn candidate BEFORE its
    /// stdout reader starts.
    next_candidate_epoch: u64,
    sessions: BTreeMap<String, MirrorEntry>,
    closed_generations: BTreeMap<String, VecDeque<(String, CloseDiagnostics)>>,
    /// Tracks `(steam_id, session_generation) -> latest cancelled takeover_seq` for fresh connects
    /// that were never adopted by any live caller, so if a subsequent reused retry is ALSO
    /// cancelled, late compensation can reclaim the orphaned Native session with the updated seq.
    orphaned_connect_generations: HashMap<(String, String), u64>,
    /// Tracks `(steam_id, session_generation, client_id, app_id) -> latest cancelled lease_seq`
    /// for fresh `acquire-game` (`created == true`) replies that were never adopted by any live
    /// caller, so if a subsequent queued duplicate retry (`created == false`) is ALSO cancelled,
    /// late compensation can reclaim the orphaned Native presence lease with the updated seq.
    orphaned_game_leases: HashMap<(String, String, String, u32), u64>,
}

impl MirrorState {
    fn allocate_candidate_epoch(&mut self, min_epoch: u64) -> u64 {
        let allocated = self.next_candidate_epoch.max(min_epoch.max(1));
        self.next_candidate_epoch = allocated.saturating_add(1);
        allocated
    }

    fn mark_generation_disconnected(&mut self, steam_id: &str, gen_id: &str) {
        if gen_id.is_empty() {
            return;
        }
        self.orphaned_connect_generations
            .remove(&(steam_id.to_string(), gen_id.to_string()));
        self.orphaned_game_leases
            .retain(|(sid, g, _, _), _| !(sid == steam_id && g == gen_id));
        let diag = CloseDiagnostics {
            reason: "disconnect_command".to_string(),
            stage: Some("disconnect".to_string()),
            endpoint: None,
            proxy_fingerprint: None,
            user_initiated: Some(true),
            logged_off_result: None,
            error_kind: None,
            cause_kind: None,
        };
        self.record_closed_generation(steam_id, gen_id, diag);
        if let Some(entry) = self.sessions.get_mut(steam_id) {
            if entry.snapshot.session_generation == gen_id {
                entry.snapshot.connected = false;
                entry.snapshot.active_app_ids.clear();
                entry.snapshot.active_ticket_count = 0;
            }
        }
    }
    fn try_reuse_fast_path(&mut self, steam_id: &str, route: &RouteMatchKey) -> Option<String> {
        let entry = self.sessions.get_mut(steam_id)?;
        if entry.snapshot.connected
            && !entry.snapshot.session_generation.is_empty()
            && entry.route.as_ref() == Some(route)
        {
            entry.snapshot.cm_reuse_count += 1;
            return Some(entry.snapshot.session_generation.clone());
        }
        None
    }

    fn record_connect_attempt(&mut self, steam_id: &str) {
        let entry = self
            .sessions
            .entry(steam_id.to_string())
            .or_insert_with(|| MirrorEntry {
                snapshot: SessionStatusSnapshot::new_empty(steam_id),
                route: None,
            });
        entry.snapshot.cm_connect_attempts += 1;
    }

    fn find_closed_generation(&self, steam_id: &str, gen_id: &str) -> Option<CloseDiagnostics> {
        if gen_id.is_empty() {
            return None;
        }
        self.closed_generations
            .get(steam_id)?
            .iter()
            .rev()
            .find(|(g, _)| g == gen_id)
            .map(|(_, d)| d.clone())
    }

    fn record_closed_generation(&mut self, steam_id: &str, gen_id: &str, diag: CloseDiagnostics) {
        if gen_id.is_empty() {
            return;
        }
        let ring = self
            .closed_generations
            .entry(steam_id.to_string())
            .or_default();
        if let Some((_, existing)) = ring.iter_mut().find(|(g, _)| g == gen_id) {
            *existing = diag;
            return;
        }
        ring.push_back((gen_id.to_string(), diag));
        while ring.len() > MAX_CLOSED_GENS_PER_ACCOUNT {
            ring.pop_front();
        }
    }

    /// Applies a connect ACK atomically. Returns `true` if the generation is still open,
    /// or `false` if a close event for `gen_id` was already observed before the ACK.
    fn apply_connect_ack(
        &mut self,
        steam_id: &str,
        route: &RouteMatchKey,
        gen_id: &str,
        reused: bool,
        active_apps: Vec<u32>,
        active_ticket_count: Option<usize>,
    ) -> bool {
        if !gen_id.is_empty() {
            self.orphaned_connect_generations
                .remove(&(steam_id.to_string(), gen_id.to_string()));
        }
        let already_closed = self.find_closed_generation(steam_id, gen_id);
        let entry = self
            .sessions
            .entry(steam_id.to_string())
            .or_insert_with(|| MirrorEntry {
                snapshot: SessionStatusSnapshot::new_empty(steam_id),
                route: None,
            });

        if reused {
            entry.snapshot.cm_reuse_count += 1;
        } else {
            entry.snapshot.cm_connect_count += 1;
        }

        if let Some(diag) = already_closed {
            // Generation closed BEFORE this connect ACK arrived: NEVER resurrect connected=true!
            if entry.snapshot.session_generation.is_empty()
                || entry.snapshot.session_generation == gen_id
                || !entry.snapshot.connected
            {
                entry.snapshot.session_generation = gen_id.to_string();
                entry.snapshot.connected = false;
                entry.snapshot.active_app_ids.clear();
                entry.snapshot.active_ticket_count = 0;
                entry.snapshot.network_revision = route.network_revision;
                entry.snapshot.endpoint = Some(route.endpoint.clone());
                entry.snapshot.route_fingerprint = route.route_fingerprint.clone();
                entry.route = Some(route.clone());
                diag.apply_to_snapshot(&mut entry.snapshot);
            }
            return false;
        }

        entry.snapshot.connected = true;
        entry.snapshot.session_generation = gen_id.to_string();
        entry.snapshot.active_app_ids = active_apps;
        if let Some(tc) = active_ticket_count {
            entry.snapshot.active_ticket_count = tc;
        } else if !reused {
            entry.snapshot.active_ticket_count = 0;
        }
        entry.snapshot.network_revision = route.network_revision;
        entry.snapshot.endpoint = Some(route.endpoint.clone());
        entry.snapshot.route_fingerprint = route.route_fingerprint.clone();
        entry.route = Some(route.clone());
        true
    }

    /// Applies a `session-state` closed event atomically by generation.
    /// Returns `Some(BrokerDisconnectEvent)` when listeners should be notified.
    fn apply_session_closed(
        &mut self,
        steam_id: &str,
        event_gen: Option<&str>,
        diag: CloseDiagnostics,
        was_authenticated: Option<bool>,
    ) -> Option<BrokerDisconnectEvent> {
        let gen_norm = event_gen.filter(|g| !g.is_empty());
        if let Some(g) = gen_norm {
            self.orphaned_connect_generations
                .remove(&(steam_id.to_string(), g.to_string()));
            self.orphaned_game_leases
                .retain(|(sid, gen_s, _, _), _| !(sid == steam_id && gen_s == g));
            self.record_closed_generation(steam_id, g, diag.clone());
        }

        if let Some(entry) = self.sessions.get_mut(steam_id) {
            let matches_current = gen_norm.is_none()
                || entry.snapshot.session_generation.is_empty()
                || gen_norm == Some(entry.snapshot.session_generation.as_str());
            if !matches_current {
                // Stale close event for an already-superseded generation: keep newer session intact.
                return None;
            }
            let was_connected = entry.snapshot.connected;
            let effective_gen = gen_norm
                .map(str::to_string)
                .unwrap_or_else(|| entry.snapshot.session_generation.clone());
            if entry.snapshot.session_generation.is_empty() && !effective_gen.is_empty() {
                entry.snapshot.session_generation = effective_gen.clone();
            }
            entry.snapshot.connected = false;
            entry.snapshot.active_app_ids.clear();
            entry.snapshot.active_ticket_count = 0;
            entry.snapshot.cm_close_count += 1;
            diag.apply_to_snapshot(&mut entry.snapshot);

            if was_connected || was_authenticated != Some(false) {
                return Some(diag.to_disconnect_event(steam_id, &effective_gen));
            }
            return None;
        }

        // Close event arrived before any connect ACK created a mirror entry.
        let entry = self
            .sessions
            .entry(steam_id.to_string())
            .or_insert_with(|| MirrorEntry {
                snapshot: SessionStatusSnapshot::new_empty(steam_id),
                route: None,
            });
        if let Some(g) = gen_norm {
            entry.snapshot.session_generation = g.to_string();
        }
        entry.snapshot.connected = false;
        entry.snapshot.cm_close_count += 1;
        diag.apply_to_snapshot(&mut entry.snapshot);

        if was_authenticated != Some(false) {
            return Some(diag.to_disconnect_event(steam_id, gen_norm.unwrap_or("")));
        }
        None
    }

    fn apply_presence_update(
        &mut self,
        steam_id: &str,
        resp_gen: Option<&str>,
        active_apps: Vec<u32>,
        active_ticket_count: Option<usize>,
        increment_games_played: bool,
    ) {
        let Some(entry) = self.sessions.get_mut(steam_id) else {
            return;
        };
        if !entry.snapshot.connected {
            return;
        }
        if let Some(g) = resp_gen.filter(|s| !s.is_empty()) {
            if !entry.snapshot.session_generation.is_empty()
                && entry.snapshot.session_generation != g
            {
                return;
            }
        }
        entry.snapshot.active_app_ids = active_apps;
        if let Some(tc) = active_ticket_count {
            entry.snapshot.active_ticket_count = tc;
        }
        if increment_games_played {
            entry.snapshot.games_played_updates += 1;
        }
    }

    fn apply_ticket_acquired(
        &mut self,
        steam_id: &str,
        resp_gen: Option<&str>,
        active_apps: Vec<u32>,
        active_ticket_count: Option<usize>,
    ) {
        let Some(entry) = self.sessions.get_mut(steam_id) else {
            return;
        };
        if !entry.snapshot.connected {
            return;
        }
        if let Some(g) = resp_gen.filter(|s| !s.is_empty()) {
            if !entry.snapshot.session_generation.is_empty()
                && entry.snapshot.session_generation != g
            {
                return;
            }
        }
        entry.snapshot.active_app_ids = active_apps;
        if let Some(tc) = active_ticket_count {
            entry.snapshot.active_ticket_count = tc;
        } else {
            entry.snapshot.active_ticket_count += 1;
        }
    }

    fn apply_ticket_released(
        &mut self,
        steam_id: &str,
        resp_gen: Option<&str>,
        already_released: bool,
        active_ticket_count: Option<usize>,
    ) {
        let Some(entry) = self.sessions.get_mut(steam_id) else {
            return;
        };
        if !entry.snapshot.connected {
            return;
        }
        if let Some(tc) = active_ticket_count {
            entry.snapshot.active_ticket_count = tc;
            return;
        }
        if already_released {
            return;
        }
        if let Some(g) = resp_gen.filter(|s| !s.is_empty()) {
            if !entry.snapshot.session_generation.is_empty()
                && entry.snapshot.session_generation != g
            {
                return;
            }
        }
        entry.snapshot.active_ticket_count = entry.snapshot.active_ticket_count.saturating_sub(1);
    }

    fn apply_client_released(&mut self, updated: &[Value]) {
        for item in updated {
            if let Some(sid) = item.get("steamId").and_then(Value::as_str) {
                if let Some(entry) = self.sessions.get_mut(sid) {
                    if !entry.snapshot.connected {
                        continue;
                    }
                    entry.snapshot.active_app_ids = parse_active_apps(item);
                    if let Some(tc) = item.get("activeTicketCount").and_then(Value::as_u64) {
                        entry.snapshot.active_ticket_count = tc as usize;
                    } else {
                        let rt = item
                            .get("releasedTickets")
                            .and_then(Value::as_u64)
                            .unwrap_or(0) as usize;
                        entry.snapshot.active_ticket_count =
                            entry.snapshot.active_ticket_count.saturating_sub(rt);
                    }
                }
            }
        }
    }

    fn apply_broker_eof(&mut self) -> Vec<BrokerDisconnectEvent> {
        self.active_epoch = None;
        self.orphaned_connect_generations.clear();
        self.orphaned_game_leases.clear();
        let mut events = Vec::new();
        let mut closed_to_record = Vec::new();
        let eof_diag = CloseDiagnostics {
            reason: "broker_eof".to_string(),
            stage: Some("eof".to_string()),
            endpoint: None,
            proxy_fingerprint: None,
            user_initiated: Some(false),
            logged_off_result: None,
            error_kind: Some("BrokerEof".to_string()),
            cause_kind: None,
        };
        for (sid, entry) in &mut self.sessions {
            let was_connected = entry.snapshot.connected;
            let gen_id = entry.snapshot.session_generation.clone();
            entry.snapshot.connected = false;
            entry.snapshot.active_app_ids.clear();
            entry.snapshot.active_ticket_count = 0;
            if was_connected {
                entry.snapshot.cm_close_count += 1;
                eof_diag.apply_to_snapshot(&mut entry.snapshot);
                let mut ev = eof_diag.to_disconnect_event(sid, &gen_id);
                ev.endpoint = entry.snapshot.endpoint.clone();
                ev.proxy_fingerprint = entry.snapshot.route_fingerprint.clone();
                events.push(ev);
                if !gen_id.is_empty() {
                    let mut rec_diag = eof_diag.clone();
                    rec_diag.endpoint = entry.snapshot.endpoint.clone();
                    rec_diag.proxy_fingerprint = entry.snapshot.route_fingerprint.clone();
                    closed_to_record.push((sid.clone(), gen_id, rec_diag));
                }
            }
        }
        for (sid, gen_id, diag) in closed_to_record {
            self.record_closed_generation(&sid, &gen_id, diag);
        }
        events
    }

    fn active_web_session_context(
        &self,
        steam_id: &str,
        account: &str,
        network_revision: i64,
    ) -> Result<String, BrokerError> {
        let Some(entry) = self.sessions.get(steam_id) else {
            return Err(BrokerError::RemoteFailure {
                stage: "web".into(),
                result: 0,
                name: "SESSION_NOT_CONNECTED".into(),
                endpoint: None,
                proxy_fingerprint: None,
                session_generation: None,
                user_initiated: None,
                logged_off_result: None,
                error_kind: Some("SessionNotConnected".into()),
                cause_kind: None,
                reason: Some("no active connected CM session for web token".into()),
            });
        };
        let entry_gen = (!entry.snapshot.session_generation.is_empty())
            .then(|| entry.snapshot.session_generation.clone());
        if !entry.snapshot.connected || entry.snapshot.session_generation.is_empty() {
            return Err(BrokerError::RemoteFailure {
                stage: "web".into(),
                result: 0,
                name: "SESSION_NOT_CONNECTED".into(),
                endpoint: entry.snapshot.endpoint.clone(),
                proxy_fingerprint: entry.snapshot.route_fingerprint.clone(),
                session_generation: entry_gen,
                user_initiated: None,
                logged_off_result: None,
                error_kind: Some("SessionNotConnected".into()),
                cause_kind: None,
                reason: Some("CM session is disconnected".into()),
            });
        }
        let active_account = entry.route.as_ref().map(|r| r.account.as_str());
        if active_account != Some(account) {
            return Err(BrokerError::RemoteFailure {
                stage: "web".into(),
                result: 0,
                name: "SESSION_ACCOUNT_MISMATCH".into(),
                endpoint: entry.snapshot.endpoint.clone(),
                proxy_fingerprint: entry.snapshot.route_fingerprint.clone(),
                session_generation: entry_gen,
                user_initiated: None,
                logged_off_result: None,
                error_kind: Some("SessionAccountMismatch".into()),
                cause_kind: None,
                reason: Some("active CM session account does not match requested account".into()),
            });
        }
        if entry.snapshot.network_revision != network_revision {
            return Err(BrokerError::RemoteFailure {
                stage: "web".into(),
                result: 0,
                name: "SESSION_REVISION_MISMATCH".into(),
                endpoint: entry.snapshot.endpoint.clone(),
                proxy_fingerprint: entry.snapshot.route_fingerprint.clone(),
                session_generation: entry_gen,
                user_initiated: None,
                logged_off_result: None,
                error_kind: Some("SessionRevisionMismatch".into()),
                cause_kind: None,
                reason: Some(format!(
                    "active CM session revision {} != requested {}",
                    entry.snapshot.network_revision, network_revision
                )),
            });
        }
        Ok(entry.snapshot.session_generation.clone())
    }

    fn connected_endpoint_matching_route(
        &self,
        steam_id: &str,
        target: &RouteMatchKey,
    ) -> Option<String> {
        let entry = self.sessions.get(steam_id)?;
        if !entry.snapshot.connected || entry.snapshot.session_generation.is_empty() {
            return None;
        }
        let route = entry.route.as_ref()?;
        if !route.endpoint.is_empty() && route.matches_ignoring_endpoint(target) {
            Some(route.endpoint.clone())
        } else {
            None
        }
    }

    fn session_generation(&self, steam_id: &str) -> String {
        self.sessions
            .get(steam_id)
            .map(|e| e.snapshot.session_generation.clone())
            .unwrap_or_default()
    }

    fn session_revision(&self, steam_id: &str) -> i64 {
        self.sessions
            .get(steam_id)
            .map(|e| e.snapshot.network_revision)
            .unwrap_or(0)
    }

    fn snapshots(&self) -> Vec<SessionStatusSnapshot> {
        self.sessions.values().map(|e| e.snapshot.clone()).collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyntheticLeaseState {
    Active,
    Released,
    SessionClosed,
}

#[derive(Debug, Clone)]
struct SyntheticLeaseRecord {
    steam_id: String,
    client_id: String,
    generation: String,
    state: SyntheticLeaseState,
}

#[derive(Debug, Clone)]
struct SyntheticTicket {
    client_id: String,
    app_id: u32,
}

#[derive(Debug, Clone)]
struct SyntheticGameEntry {
    identity: String,
    owners: BTreeSet<String>,
}

#[derive(Debug, Clone)]
struct SyntheticSession {
    connected: bool,
    generation: String,
    route: Option<RouteMatchKey>,
    leases: BTreeSet<(String, u32)>,
    tickets: HashMap<String, SyntheticTicket>,
    games_played_updates: u64,
    cm_connect_count: u64,
    cm_connect_attempts: u64,
    cm_reuse_count: u64,
    cm_close_count: u64,
    last_close_reason: Option<String>,
}

impl SyntheticSession {
    fn active_app_ids(&self) -> Vec<u32> {
        self.leases
            .iter()
            .map(|(_, app)| *app)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

#[derive(Debug, Default)]
struct SyntheticState {
    allowed: BTreeMap<u32, SyntheticGameEntry>,
    sessions: BTreeMap<String, SyntheticSession>,
    lease_ledger: HashMap<String, SyntheticLeaseRecord>,
    historical_leases: VecDeque<String>,
    process_epoch: u64,
}

impl SyntheticState {
    fn with_defaults() -> Self {
        let mut allowed = BTreeMap::new();
        allowed.insert(
            platform_ipc::APP_ID_A3,
            SyntheticGameEntry {
                identity: platform_ipc::IDENTITY_A3.to_string(),
                owners: BTreeSet::new(),
            },
        );
        allowed.insert(
            platform_ipc::APP_ID_TBH,
            SyntheticGameEntry {
                identity: platform_ipc::IDENTITY_TBH.to_string(),
                owners: BTreeSet::new(),
            },
        );
        Self {
            allowed,
            sessions: BTreeMap::new(),
            lease_ledger: HashMap::new(),
            historical_leases: VecDeque::new(),
            process_epoch: 1,
        }
    }

    fn validate_game(&self, app_id: u32, identity: &str) -> Result<(), BrokerError> {
        match self.allowed.get(&app_id) {
            Some(entry) if entry.identity == identity => Ok(()),
            _ => Err(BrokerError::DisallowedGame(app_id, identity.to_string())),
        }
    }

    fn register_lease(&mut self, lease: String, steam_id: String, client_id: String, generation: String) {
        self.lease_ledger.insert(
            lease,
            SyntheticLeaseRecord {
                steam_id,
                client_id,
                generation,
                state: SyntheticLeaseState::Active,
            },
        );
    }

    fn mark_lease_state(&mut self, lease: &str, new_state: SyntheticLeaseState) {
        if let Some(rec) = self.lease_ledger.get_mut(lease) {
            if rec.state == SyntheticLeaseState::Active {
                rec.state = new_state;
                self.historical_leases.push_back(lease.to_string());
                while self.historical_leases.len() > MAX_SYNTHETIC_HISTORY_LEASES {
                    if let Some(old) = self.historical_leases.pop_front() {
                        if self
                            .lease_ledger
                            .get(&old)
                            .is_some_and(|r| r.state != SyntheticLeaseState::Active)
                        {
                            self.lease_ledger.remove(&old);
                        }
                    }
                }
            }
        }
    }

    fn mark_generation_closed(&mut self, steam_id: &str, generation: &str) {
        let keys: Vec<String> = self
            .lease_ledger
            .iter()
            .filter(|(_, r)| {
                r.state == SyntheticLeaseState::Active
                    && r.steam_id == steam_id
                    && r.generation == generation
            })
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            self.mark_lease_state(&k, SyntheticLeaseState::SessionClosed);
        }
    }
}

enum PendingOp {
    Generic,
    Connect {
        steam_id: String,
        route: RouteMatchKey,
    },
    AcquireGame {
        steam_id: String,
        client_id: String,
        app_id: u32,
    },
    ReleaseGame {
        steam_id: String,
        client_id: String,
        app_id: u32,
        expected_lease_seq: Option<u64>,
    },
    AcquireTicket {
        steam_id: String,
    },
    ReleaseTicket {
        steam_id: String,
    },
    ReleaseClientAll,
}

struct LateCompensationCtx {
    mirror: Arc<Mutex<MirrorState>>,
    pending: Arc<Mutex<HashMap<String, PendingRpc>>>,
    stdin: Arc<AsyncMutex<Option<BoxedStdin>>>,
    runtime: tokio::runtime::Handle,
}

/// RAII wrapper sent through `oneshot::Sender<DeliveredRpc>` so if a caller future is dropped
/// or cancelled AFTER `tx.send(Ok(()))` succeeds (before polling `rx` or before adopting the
/// result), `Drop` automatically triggers late compensation without publishing stale state.
struct DeliveredRpc {
    val: Value,
    op: Option<PendingOp>,
    compensation: Option<LateCompensationCtx>,
    issuing_epoch: u64,
}

impl DeliveredRpc {
    fn disarmed(val: Value, issuing_epoch: u64) -> Self {
        Self {
            val,
            op: None,
            compensation: None,
            issuing_epoch,
        }
    }

    fn armed(val: Value, op: PendingOp, ctx: LateCompensationCtx, issuing_epoch: u64) -> Self {
        Self {
            val,
            op: Some(op),
            compensation: Some(ctx),
            issuing_epoch,
        }
    }

    fn val(&self) -> &Value {
        &self.val
    }

    fn adopt(&mut self) -> Result<(), BrokerError> {
        let op = self.op.take();
        let ctx = self.compensation.take();
        if let (Some(op), Some(ctx)) = (op, ctx) {
            let mut guard = ctx
                .mirror
                .lock()
                .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?;
            if guard.active_epoch != Some(self.issuing_epoch) {
                return Err(BrokerError::Disconnected);
            }
            apply_rpc_success_to_mirror(&mut guard, &op, &self.val);
        }
        Ok(())
    }

    fn into_value_adopted(mut self) -> Result<Value, BrokerError> {
        self.adopt()?;
        Ok(std::mem::take(&mut self.val))
    }
}

impl Drop for DeliveredRpc {
    fn drop(&mut self) {
        if let Some(ctx) = self.compensation.take() {
            let still_same_epoch = ctx
                .mirror
                .lock()
                .is_ok_and(|guard| guard.active_epoch == Some(self.issuing_epoch));
            if still_same_epoch {
                spawn_late_compensation(
                    &self.val,
                    &ctx.mirror,
                    &ctx.pending,
                    &ctx.stdin,
                    &ctx.runtime,
                );
            }
        }
    }
}

enum TicketLeaseGuardInner {
    Live(DeliveredRpc),
    Synthetic {
        state: Arc<Mutex<SyntheticState>>,
        client_id: String,
        steam_id: String,
        lease: String,
    },
}

/// Disarmable RAII guard returned by `acquire_ticket_guarded_with_deadline`.
/// If dropped before `disarm()` is called (e.g. caller cancelled/revoked before Core
/// registers the lease), automatically triggers compensatory ticket release.
pub struct TicketAcquireLeaseGuard {
    inner: Option<TicketLeaseGuardInner>,
}

impl TicketAcquireLeaseGuard {
    pub fn disarm(&mut self) -> Result<(), BrokerError> {
        if let Some(TicketLeaseGuardInner::Live(mut delivered)) = self.inner.take() {
            delivered.adopt()?;
        }
        Ok(())
    }
}

impl Drop for TicketAcquireLeaseGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            match inner {
                TicketLeaseGuardInner::Live(delivered) => drop(delivered),
                TicketLeaseGuardInner::Synthetic {
                    state,
                    client_id,
                    steam_id,
                    lease,
                } => {
                    if let Ok(mut st) = state.lock() {
                        if let Some(rec) = st.lease_ledger.get(&lease).cloned() {
                            if rec.client_id == client_id && rec.steam_id == steam_id {
                                if let Some(sess) = st.sessions.get_mut(&steam_id) {
                                    if sess.generation == rec.generation {
                                        sess.tickets.remove(&lease);
                                    }
                                }
                                st.mark_lease_state(&lease, SyntheticLeaseState::Released);
                            }
                        }
                    }
                }
            }
        }
    }
}

struct PendingRpc {
    tx: Option<oneshot::Sender<DeliveredRpc>>,
    op: PendingOp,
}

type BoxedStdin = Box<dyn AsyncWrite + Unpin + Send>;

struct LiveHandle {
    _job: Option<PluginJobObject>,
    child: Option<AsyncMutex<Child>>,
    stdin: Arc<AsyncMutex<Option<BoxedStdin>>>,
    pending: Arc<Mutex<HashMap<String, PendingRpc>>>,
    chunk_counts: Arc<Mutex<HashMap<String, InventoryChunkAccumulator>>>,
    eof: Arc<AtomicBool>,
    /// Immutable process epoch bound to this specific child process instance.
    process_epoch: u64,
    #[cfg(test)]
    test_after_pending_remove_barrier:
        Arc<Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>>,
    #[cfg(test)]
    test_after_tx_send_ok_signal: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl Drop for LiveHandle {
    fn drop(&mut self) {
        if let Some(ref ch_lock) = self.child {
            if let Ok(mut ch) = ch_lock.try_lock() {
                let _ = ch.start_kill();
            }
        }
        if let Some(ref job) = self._job {
            job.terminate();
        }
    }
}

impl LiveHandle {
    async fn shutdown_gracefully(&self) {
        {
            let mut stdin_guard = self.stdin.lock().await;
            let _ = stdin_guard.take();
        }
        if let Some(ref ch_lock) = self.child {
            let mut ch = ch_lock.lock().await;
            let exited = tokio::time::timeout(std::time::Duration::from_secs(3), ch.wait()).await;
            if exited.is_err() {
                let _ = ch.start_kill();
                let _ = ch.wait().await;
            }
        }
        if let Some(ref job) = self._job {
            job.terminate();
        }
    }
}

#[derive(Clone)]
struct LiveSpawnConfig {
    exe_path: PathBuf,
    bindings_file: PathBuf,
    login_id: Option<u32>,
    account_network_enabled: bool,
}

#[cfg(test)]
type TestRespawnHook = Arc<
    dyn Fn(
            Arc<Mutex<MirrorState>>,
            Arc<Mutex<BTreeMap<u32, String>>>,
            broadcast::Sender<BrokerDisconnectEvent>,
            Arc<AtomicU64>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Arc<LiveHandle>, BrokerError>> + Send>,
        > + Send
        + Sync,
>;

struct LiveBackend {
    config: Option<LiveSpawnConfig>,
    #[cfg(test)]
    test_respawn_hook: Option<TestRespawnHook>,
    current: RwLock<Arc<LiveHandle>>,
    lifecycle_lock: AsyncMutex<()>,
    shutting_down: AtomicBool,
    process_epoch: Arc<AtomicU64>,
    mirror: Arc<Mutex<MirrorState>>,
    allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
    /// Durable owner-tracked hot-registered games replayed on `respawn_if_eof`.
    registered_games: Mutex<BTreeMap<u32, (String, BTreeSet<String>)>>,
}

impl LiveBackend {
    fn current_handle(&self) -> Arc<LiveHandle> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }
}

struct PendingGuard<'a> {
    pending: &'a Arc<Mutex<HashMap<String, PendingRpc>>>,
    chunk_counts: &'a Arc<Mutex<HashMap<String, InventoryChunkAccumulator>>>,
    req_id: String,
    active: bool,
}

impl<'a> PendingGuard<'a> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&self.req_id);
            }
            if let Ok(mut cm) = self.chunk_counts.lock() {
                cm.remove(&self.req_id);
            }
        }
    }
}

enum Backend {
    Synthetic(Arc<Mutex<SyntheticState>>),
    Live(Arc<LiveBackend>),
}

#[derive(Clone)]
pub struct SharedSteamBroker {
    backend: Arc<Backend>,
    disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
}

impl SharedSteamBroker {
    pub fn synthetic() -> Self {
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        Self {
            backend: Arc::new(Backend::Synthetic(Arc::new(Mutex::new(
                SyntheticState::with_defaults(),
            )))),
            disconnect_tx,
        }
    }

    /// Subscribes to broker CM disconnect / session-closed events (`steam_id`, `session_generation`, `reason`,
    /// plus structured diagnostics) so supervisors can trigger bounded presence recovery.
    pub fn subscribe_disconnects(&self) -> broadcast::Receiver<BrokerDisconnectEvent> {
        self.disconnect_tx.subscribe()
    }

    /// Monotonic broker process epoch (starts at 1; increments each time a live broker child
    /// reaches stdout EOF / respawns, or on synthetic `simulate_broker_eof`).
    pub fn process_epoch(&self) -> u64 {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => state.lock().unwrap().process_epoch,
            Backend::Live(live) => live.process_epoch.load(Ordering::Acquire),
        }
    }

    /// Simulates a broker child process EOF/restart in synthetic mode: advances `process_epoch`,
    /// clears the in-process lease ledger (just as a crashed native `SteamBroker.exe` loses its
    /// in-memory `TicketLeaseLedger`), marks sessions closed, and emits `broker_eof` events.
    pub fn simulate_broker_eof(&self) -> u64 {
        let Backend::Synthetic(state) = self.backend.as_ref() else {
            return self.process_epoch();
        };
        let (epoch, events) = {
            let mut st = state.lock().unwrap();
            st.process_epoch = st.process_epoch.saturating_add(1);
            st.lease_ledger.clear();
            st.historical_leases.clear();
            let mut events = Vec::new();
            for (sid, sess) in &mut st.sessions {
                let was_connected = sess.connected;
                let gen_id = sess.generation.clone();
                let endpoint = sess.route.as_ref().map(|r| r.endpoint.clone());
                let proxy_fingerprint = sess.route.as_ref().and_then(|r| r.route_fingerprint.clone());
                sess.connected = false;
                sess.leases.clear();
                sess.tickets.clear();
                if was_connected {
                    sess.cm_close_count += 1;
                    sess.last_close_reason = Some("broker_eof".to_string());
                    events.push(BrokerDisconnectEvent {
                        steam_id: sid.clone(),
                        session_generation: gen_id,
                        reason: "broker_eof".to_string(),
                        stage: Some("eof".to_string()),
                        endpoint,
                        proxy_fingerprint,
                        user_initiated: Some(false),
                        logged_off_result: None,
                        error_kind: Some("BrokerEof".to_string()),
                        cause_kind: None,
                    });
                }
            }
            (st.process_epoch, events)
        };
        for ev in events {
            let _ = self.disconnect_tx.send(ev);
        }
        epoch
    }

    /// Returns the currently connected CM endpoint if `steam_id` already has a healthy connected
    /// session matching `(account, networkRevision, route_fp, localProxyUri, networkMode)`.
    pub fn connected_endpoint_matching_route(
        &self,
        steam_id: &str,
        account: &str,
        network: Option<&Value>,
        route_fp: Option<&str>,
    ) -> Option<String> {
        let target = RouteMatchKey::from_connect_args(account, "", network, route_fp);
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let st = state.lock().unwrap();
                let sess = st.sessions.get(steam_id)?;
                if !sess.connected || sess.generation.is_empty() {
                    return None;
                }
                let route = sess.route.as_ref()?;
                if !route.endpoint.is_empty() && route.matches_ignoring_endpoint(&target) {
                    Some(route.endpoint.clone())
                } else {
                    None
                }
            }
            Backend::Live(live) => {
                if live.current_handle().eof.load(Ordering::Acquire) {
                    return None;
                }
                live.mirror
                    .lock()
                    .ok()
                    .and_then(|m| m.connected_endpoint_matching_route(steam_id, &target))
            }
        }
    }

    /// Simulates a CM disconnect in synthetic mode, marking active tickets as closed and broadcasting
    /// a `BrokerDisconnectEvent`. Returns `false` in live mode or if no connected session exists.
    pub fn simulate_disconnect(&self, steam_id: &str, reason: &str) -> bool {
        let Backend::Synthetic(state) = self.backend.as_ref() else {
            return false;
        };
        let event = {
            let mut st = state.lock().unwrap();
            let Some((gen_id, endpoint, proxy_fingerprint)) =
                st.sessions.get_mut(steam_id).and_then(|sess| {
                    if !sess.connected {
                        return None;
                    }
                    let gen_id = sess.generation.clone();
                    let endpoint = sess.route.as_ref().map(|r| r.endpoint.clone());
                    let proxy_fingerprint =
                        sess.route.as_ref().and_then(|r| r.route_fingerprint.clone());
                    sess.connected = false;
                    sess.leases.clear();
                    sess.tickets.clear();
                    sess.cm_close_count += 1;
                    sess.last_close_reason = Some(reason.to_string());
                    Some((gen_id, endpoint, proxy_fingerprint))
                })
            else {
                return false;
            };
            st.mark_generation_closed(steam_id, &gen_id);
            BrokerDisconnectEvent {
                steam_id: steam_id.to_string(),
                session_generation: gen_id,
                reason: reason.to_string(),
                stage: Some("connected".to_string()),
                endpoint,
                proxy_fingerprint,
                user_initiated: Some(false),
                logged_off_result: None,
                error_kind: Some("SyntheticDisconnect".to_string()),
                cause_kind: None,
            }
        };
        let _ = self.disconnect_tx.send(event);
        true
    }

    #[cfg(test)]
    async fn attach_live_streams<R: AsyncRead + Unpin + Send + 'static>(
        job: Option<PluginJobObject>,
        child: Option<Child>,
        stdin_raw: BoxedStdin,
        stdout: R,
        mirror: Arc<Mutex<MirrorState>>,
        allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
        disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
        process_epoch: Arc<AtomicU64>,
    ) -> Result<Arc<LiveHandle>, BrokerError> {
        Self::attach_live_streams_with_options(
            job,
            child,
            stdin_raw,
            stdout,
            mirror,
            allowed_mirror,
            disconnect_tx,
            process_epoch,
            true,
            std::time::Duration::from_secs(10),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn attach_live_streams_with_options<R: AsyncRead + Unpin + Send + 'static>(
        job: Option<PluginJobObject>,
        child: Option<Child>,
        stdin_raw: BoxedStdin,
        stdout: R,
        mirror: Arc<Mutex<MirrorState>>,
        allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
        disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
        process_epoch: Arc<AtomicU64>,
        activate_on_ready: bool,
        ready_timeout: std::time::Duration,
    ) -> Result<Arc<LiveHandle>, BrokerError> {
        // Allocate a globally unique monotonic epoch for THIS spawn candidate BEFORE starting
        // its stdout reader so a failed candidate's late EOF can NEVER match or clear a healthy
        // successor's `active_epoch`.
        let handle_epoch = mirror
            .lock()
            .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?
            .allocate_candidate_epoch(process_epoch.load(Ordering::Acquire));
        let stdin: Arc<AsyncMutex<Option<BoxedStdin>>> = Arc::new(AsyncMutex::new(Some(stdin_raw)));
        let pending: Arc<Mutex<HashMap<String, PendingRpc>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let chunk_counts: Arc<Mutex<HashMap<String, InventoryChunkAccumulator>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let eof = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let test_after_pending_remove_barrier: Arc<
            Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
        > = Arc::new(Mutex::new(None));
        #[cfg(test)]
        let test_after_tx_send_ok_signal: Arc<Mutex<Option<oneshot::Sender<()>>>> =
            Arc::new(Mutex::new(None));

        let pending_r = Arc::clone(&pending);
        let chunks_r = Arc::clone(&chunk_counts);
        let mirror_r = Arc::clone(&mirror);
        let allowed_r = Arc::clone(&allowed_mirror);
        let stdin_late = Arc::clone(&stdin);
        let eof_r = Arc::clone(&eof);
        let runtime_r = tokio::runtime::Handle::current();
        #[cfg(test)]
        let after_remove_barrier_r = Arc::clone(&test_after_pending_remove_barrier);
        #[cfg(test)]
        let after_tx_send_ok_r = Arc::clone(&test_after_tx_send_ok_signal);
        let disconnect_r = disconnect_tx;
        let process_epoch_r = Arc::clone(&process_epoch);
        let (ready_tx, ready_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout).lines();
            let mut ready_opt = Some(ready_tx);
            while let Ok(Some(line)) = reader.next_line().await {
                let Ok(val) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if let Some(kind) = val.get("kind").and_then(Value::as_str) {
                    match kind {
                        "steam-hub-broker-ready-v1" => {
                            if let Some(tx) = ready_opt.take() {
                                if !tx.is_closed() {
                                    if let Some(arr) =
                                        val.get("allowedGames").and_then(Value::as_array)
                                    {
                                        if let Ok(mut guard) = allowed_r.lock() {
                                            guard.clear();
                                            for g in arr {
                                                if let Some(id) =
                                                    g.get("AppId").and_then(Value::as_u64)
                                                {
                                                    let ident = g
                                                        .get("Identity")
                                                        .and_then(Value::as_str)
                                                        .unwrap_or("");
                                                    guard.insert(id as u32, ident.to_string());
                                                }
                                            }
                                        }
                                    }
                                    let _ = tx.send(());
                                }
                            }
                        }
                        "session-state" => {
                            if let Some(sid) = val.get("steamId").and_then(Value::as_str) {
                                let event_gen =
                                    val.get("sessionGeneration").and_then(Value::as_str);
                                let diag = CloseDiagnostics::from_session_state_event(&val);
                                let was_auth = val.get("wasAuthenticated").and_then(Value::as_bool);
                                let disconnect_event = mirror_r.lock().ok().and_then(|mut guard| {
                                    if guard.active_epoch != Some(handle_epoch) {
                                        return None;
                                    }
                                    guard.apply_session_closed(sid, event_gen, diag, was_auth)
                                });
                                if let Some(ev) = disconnect_event {
                                    let _ = disconnect_r.send(ev);
                                }
                            }
                        }
                        "inventory-chunk" => {
                            if let Some(req_id) = val.get("request").and_then(Value::as_str) {
                                let is_pending = pending_r
                                    .lock()
                                    .ok()
                                    .is_some_and(|map| map.contains_key(req_id));
                                if is_pending {
                                    let idx = val
                                        .get("index")
                                        .and_then(Value::as_u64)
                                        .and_then(|v| usize::try_from(v).ok());
                                    let data = val.get("data").and_then(Value::as_str);
                                    if let Ok(mut cm) = chunks_r.lock() {
                                        cm.entry(req_id.to_string()).or_default().push(idx, data);
                                    }
                                }
                            }
                        }
                        "license-generation" | "guard" | "dpapi-ready" => {}
                        _ => {}
                    }
                    continue;
                }
                if val.get("ok").is_none() {
                    continue;
                }
                if let Some(req_id) = val.get("request").and_then(Value::as_str).map(str::to_string)
                {
                    let mut val = val;
                    let removed_acc = chunks_r.lock().ok().and_then(|mut cm| cm.remove(&req_id));
                    if let Some(acc) = removed_acc {
                        val["_observedInventoryChunks"] = Value::from(acc.count as u64);
                        let expected_chunks = val
                            .get("inventoryChunkCount")
                            .and_then(Value::as_u64)
                            .and_then(|v| usize::try_from(v).ok());
                        let expected_bytes = val
                            .get("inventoryBytes")
                            .and_then(Value::as_u64)
                            .and_then(|v| usize::try_from(v).ok());
                        if let (Some(ec), Some(eb)) = (expected_chunks, expected_bytes) {
                            match acc.finish(ec, eb) {
                                Ok(json_str) => {
                                    val["_reassembledInventoryJson"] = Value::String(json_str);
                                }
                                Err(err) => {
                                    val["_inventoryIntegrityError"] = Value::String(err);
                                }
                            }
                        }
                    }
                    let is_ok = val.get("ok").and_then(Value::as_bool) == Some(true);
                    let pending_rpc = pending_r.lock().ok().and_then(|mut map| map.remove(&req_id));
                    if let Some(PendingRpc { tx, op }) = pending_rpc {
                        if let Some(tx) = tx {
                            #[cfg(test)]
                            {
                                let maybe_barrier = after_remove_barrier_r
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .take();
                                if let Some((removed_tx, resume_rx)) = maybe_barrier {
                                    let _ = removed_tx.send(());
                                    let _ = resume_rx.await;
                                }
                            }
                            let is_compensable = is_ok
                                && matches!(
                                    op,
                                    PendingOp::Connect { .. }
                                        | PendingOp::AcquireGame { .. }
                                        | PendingOp::AcquireTicket { .. }
                                );
                            if is_compensable {
                                // Send an armed RAII `DeliveredRpc` guard:
                                // - if `tx.send` returns `Err(undelivered)` OR if the caller drops
                                //   `rx` AFTER `tx.send(Ok(()))` before adopting, `DeliveredRpc::drop`
                                //   automatically fires late compensation and NEVER publishes stale
                                //   state into `mirror_r`.
                                let delivered = DeliveredRpc::armed(
                                    val,
                                    op,
                                    LateCompensationCtx {
                                        mirror: Arc::clone(&mirror_r),
                                        pending: Arc::clone(&pending_r),
                                        stdin: Arc::clone(&stdin_late),
                                        runtime: runtime_r.clone(),
                                    },
                                    handle_epoch,
                                );
                                match tx.send(delivered) {
                                    Ok(()) => {
                                        #[cfg(test)]
                                        {
                                            if let Some(sig) = after_tx_send_ok_r
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner())
                                                .take()
                                            {
                                                let _ = sig.send(());
                                            }
                                        }
                                    }
                                    Err(undelivered) => {
                                        drop(undelivered);
                                    }
                                }
                            } else {
                                let val_for_mirror = is_ok.then(|| val.clone());
                                let mut mirror_guard = mirror_r.lock().ok();
                                if tx.send(DeliveredRpc::disarmed(val, handle_epoch)).is_ok() {
                                    if let (Some(ref mut guard), Some(ref mirror_val)) =
                                        (&mut mirror_guard, &val_for_mirror)
                                    {
                                        if guard.active_epoch == Some(handle_epoch) {
                                            apply_rpc_success_to_mirror(guard, &op, mirror_val);
                                        }
                                    }
                                }
                            }
                        } else if is_ok {
                            if let Ok(mut guard) = mirror_r.lock() {
                                if guard.active_epoch == Some(handle_epoch) {
                                    apply_rpc_success_to_mirror(&mut guard, &op, &val);
                                }
                            }
                        }
                    } else if is_ok {
                        // Late response after RPC timeout/cancellation: only compensate if this
                        // process epoch still owns the shared mirror.
                        let still_active = mirror_r
                            .lock()
                            .is_ok_and(|guard| guard.active_epoch == Some(handle_epoch));
                        if still_active {
                            spawn_late_compensation(
                                &val,
                                &mirror_r,
                                &pending_r,
                                &stdin_late,
                                &runtime_r,
                            );
                        }
                    }
                }
            }
            // Broker stdout reached EOF: fail-fast drain THIS handle's pending RPCs. Only mutate
            // shared `mirror` / `process_epoch` / disconnect broadcasts if THIS handle's unique
            // `handle_epoch` is still `mirror.active_epoch`.
            if let Ok(mut map) = pending_r.lock() {
                map.clear();
            }
            if let Ok(mut cm) = chunks_r.lock() {
                cm.clear();
            }
            let eof_events = if let Ok(mut guard) = mirror_r.lock() {
                eof_r.store(true, Ordering::Release);
                if guard.active_epoch == Some(handle_epoch) {
                    let next_pub = guard
                        .next_candidate_epoch
                        .max(handle_epoch.saturating_add(1));
                    process_epoch_r.fetch_max(next_pub, Ordering::AcqRel);
                    guard.apply_broker_eof()
                } else {
                    Vec::new()
                }
            } else {
                eof_r.store(true, Ordering::Release);
                Vec::new()
            };
            for ev in eof_events {
                let _ = disconnect_r.send(ev);
            }
        });

        let handle = Arc::new(LiveHandle {
            _job: job,
            child: child.map(AsyncMutex::new),
            stdin,
            pending,
            chunk_counts,
            eof,
            process_epoch: handle_epoch,
            #[cfg(test)]
            test_after_pending_remove_barrier,
            #[cfg(test)]
            test_after_tx_send_ok_signal,
        });

        tokio::time::timeout(ready_timeout, ready_rx)
            .await
            .map_err(|_| BrokerError::Io("timed out waiting for SteamBroker ready".into()))?
            .map_err(|_| BrokerError::Io("SteamBroker exited before ready".into()))?;

        if activate_on_ready {
            let mut guard = mirror
                .lock()
                .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?;
            if handle.eof.load(Ordering::Acquire) {
                return Err(BrokerError::Io(
                    "SteamBroker reached EOF immediately after ready".into(),
                ));
            }
            guard.active_epoch = Some(handle_epoch);
            process_epoch.fetch_max(handle_epoch, Ordering::AcqRel);
        }

        Ok(handle)
    }

    async fn spawn_child_handle(
        config: &LiveSpawnConfig,
        mirror: Arc<Mutex<MirrorState>>,
        allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
        disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
        process_epoch: Arc<AtomicU64>,
        activate_on_ready: bool,
    ) -> Result<Arc<LiveHandle>, BrokerError> {
        let job = PluginJobObject::new().map_err(|e| BrokerError::Io(e.to_string()))?;
        let mut cmd = Command::new(&config.exe_path);
        cmd.arg("--session-broker")
            .env("TBH_BINDINGS_FILE", &config.bindings_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if config.account_network_enabled {
            cmd.env("TBH_ACCOUNT_NETWORK", "1");
        }
        if let Some(lid) = config.login_id {
            cmd.env("STEAM_HUB_LOGIN_ID", lid.to_string());
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| BrokerError::Io(format!("spawn {}: {e}", config.exe_path.display())))?;

        #[cfg(windows)]
        {
            let raw_h = child.raw_handle().ok_or_else(|| {
                let _ = child.start_kill();
                BrokerError::Io("SteamBroker child missing OS process handle".into())
            })?;
            if let Err(e) = job.assign_raw_handle(raw_h as *mut std::ffi::c_void) {
                let _ = child.start_kill();
                return Err(BrokerError::Io(format!(
                    "assign SteamBroker to Job Object failed: {e}"
                )));
            }
        }

        let stdin_raw = child
            .stdin
            .take()
            .ok_or_else(|| BrokerError::Io("missing stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| BrokerError::Io("missing stdout".into()))?;

        Self::attach_live_streams_with_options(
            Some(job),
            Some(child),
            Box::new(stdin_raw),
            stdout,
            mirror,
            allowed_mirror,
            disconnect_tx,
            process_epoch,
            activate_on_ready,
            std::time::Duration::from_secs(10),
        )
        .await
    }

    pub async fn spawn_live(
        exe_path: PathBuf,
        bindings_file: PathBuf,
        login_id: Option<u32>,
        account_network_enabled: bool,
    ) -> Result<Self, BrokerError> {
        let config = LiveSpawnConfig {
            exe_path,
            bindings_file,
            login_id,
            account_network_enabled,
        };
        let mirror: Arc<Mutex<MirrorState>> = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let process_epoch = Arc::new(AtomicU64::new(1));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);

        let handle = Self::spawn_child_handle(
            &config,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
            true,
        )
        .await?;

        Ok(Self {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: Some(config),
                #[cfg(test)]
                test_respawn_hook: None,
                current: RwLock::new(handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror,
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        })
    }

    /// Returns `true` when the live `SteamBroker.exe` child's stdout has reached EOF
    /// (crash or unexpected exit) and requires `respawn_if_eof`. Always `false` in synthetic mode.
    pub fn is_eof(&self) -> bool {
        match self.backend.as_ref() {
            Backend::Synthetic(_) => false,
            Backend::Live(live) => live.current_handle().eof.load(Ordering::Acquire),
        }
    }

    /// Respawns the live `SteamBroker.exe` child if and only if its stdout reached EOF and
    /// `shutdown()` has not been called. Re-registers all previously hot-registered games on the
    /// fresh child BEFORE publishing it so `steam-core`'s presence recovery supervisor can
    /// immediately rebuild CM sessions & presence.
    pub async fn respawn_if_eof(&self) -> Result<bool, BrokerError> {
        let Backend::Live(live) = self.backend.as_ref() else {
            return Ok(false);
        };
        if live.shutting_down.load(Ordering::Acquire)
            || !live.current_handle().eof.load(Ordering::Acquire)
        {
            return Ok(false);
        }
        let _lifecycle = live.lifecycle_lock.lock().await;
        if live.shutting_down.load(Ordering::Acquire) {
            return Ok(false);
        }
        let old_handle = live.current_handle();
        if !old_handle.eof.load(Ordering::Acquire) {
            return Ok(false);
        }

        // Ensure the previous dead child & Job Object are fully cleaned up before spawning a new one.
        old_handle.shutdown_gracefully().await;

        let new_handle = if let Some(ref cfg) = live.config {
            Self::spawn_child_handle(
                cfg,
                Arc::clone(&live.mirror),
                Arc::clone(&live.allowed_mirror),
                self.disconnect_tx.clone(),
                Arc::clone(&live.process_epoch),
                false,
            )
            .await?
        } else {
            #[cfg(test)]
            {
                if let Some(ref hook) = live.test_respawn_hook {
                    hook(
                        Arc::clone(&live.mirror),
                        Arc::clone(&live.allowed_mirror),
                        self.disconnect_tx.clone(),
                        Arc::clone(&live.process_epoch),
                    )
                    .await?
                } else {
                    return Err(BrokerError::Io("no respawn configuration available".into()));
                }
            }
            #[cfg(not(test))]
            {
                return Err(BrokerError::Io("no respawn configuration available".into()));
            }
        };

        // Re-register every previously registered game on the fresh broker BEFORE activating/publishing it.
        let games_to_restore: Vec<(u32, String, Vec<String>)> = {
            let guard = live
                .registered_games
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .map(|(app_id, (identity, owners))| {
                    (*app_id, identity.clone(), owners.iter().cloned().collect())
                })
                .collect()
        };
        for (app_id, identity, owners) in games_to_restore {
            for owner_id in owners {
                let resp = match Self::call_live(
                    &new_handle,
                    json!({
                        "op": "register-game",
                        "clientId": owner_id,
                        "appId": app_id,
                        "identity": identity,
                    }),
                    PendingOp::Generic,
                )
                .await
                {
                    Ok(v) => v,
                    Err(err) => {
                        if let Ok(mut guard) = live.mirror.lock() {
                            if guard.active_epoch == Some(new_handle.process_epoch) {
                                guard.active_epoch = None;
                            }
                            let next_pub = guard
                                .next_candidate_epoch
                                .max(new_handle.process_epoch.saturating_add(1));
                            live.process_epoch.fetch_max(next_pub, Ordering::AcqRel);
                        }
                        new_handle.shutdown_gracefully().await;
                        return Err(err);
                    }
                };
                Self::sync_allowed_mirror(&live.allowed_mirror, &resp);
            }
        }

        // Activate the fresh handle under `mirror.lock()` (mutually exclusive with its EOF handler).
        {
            let mut guard = live
                .mirror
                .lock()
                .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?;
            if new_handle.eof.load(Ordering::Acquire) {
                if guard.active_epoch == Some(new_handle.process_epoch) {
                    guard.active_epoch = None;
                }
                let next_pub = guard
                    .next_candidate_epoch
                    .max(new_handle.process_epoch.saturating_add(1));
                live.process_epoch.fetch_max(next_pub, Ordering::AcqRel);
                return Err(BrokerError::Io(
                    "respawned SteamBroker reached EOF before activation".into(),
                ));
            }
            guard.active_epoch = Some(new_handle.process_epoch);
            live.process_epoch
                .fetch_max(new_handle.process_epoch, Ordering::AcqRel);
        }

        *live.current.write().unwrap_or_else(|e| e.into_inner()) = new_handle;
        Ok(true)
    }

    /// Gracefully closes broker stdin so `SessionBroker.Run()` executes its `finally` block
    /// (ticket disposal + Steam CM LogOff + clean exit), falling back to Job termination on timeout.
    pub async fn shutdown(&self) {
        if let Backend::Live(live) = self.backend.as_ref() {
            live.shutting_down.store(true, Ordering::Release);
            let _lifecycle = live.lifecycle_lock.lock().await;
            let handle = live.current_handle();
            handle.shutdown_gracefully().await;
        }
    }

    async fn call_live(
        handle: &LiveHandle,
        payload: Value,
        op: PendingOp,
    ) -> Result<Value, BrokerError> {
        Self::call_live_with_timeout(handle, payload, op, Duration::from_secs(45)).await
    }

    async fn call_live_with_timeout(
        handle: &LiveHandle,
        payload: Value,
        op: PendingOp,
        timeout: Duration,
    ) -> Result<Value, BrokerError> {
        Self::call_live_with_timeout_guarded(handle, payload, op, timeout)
            .await?
            .into_value_adopted()
    }

    async fn call_live_with_timeout_guarded(
        handle: &LiveHandle,
        payload: Value,
        op: PendingOp,
        timeout: Duration,
    ) -> Result<DeliveredRpc, BrokerError> {
        if handle.eof.load(Ordering::Acquire) {
            return Err(BrokerError::Io(
                "broker stdout EOF (respawn required)".into(),
            ));
        }
        if timeout.is_zero() {
            return Err(BrokerError::Io(
                "broker request operation deadline exceeded".into(),
            ));
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut payload = payload;
        let req_id = Uuid::new_v4().to_string();
        payload["request"] = Value::String(req_id.clone());
        let (tx, rx) = oneshot::channel();
        {
            let mut map = handle
                .pending
                .lock()
                .map_err(|_| BrokerError::Io("pending lock poisoned".into()))?;
            map.insert(req_id.clone(), PendingRpc { tx: Some(tx), op });
        }
        let mut guard = PendingGuard {
            pending: &handle.pending,
            chunk_counts: &handle.chunk_counts,
            req_id: req_id.clone(),
            active: true,
        };
        {
            let mut stdin_guard = tokio::time::timeout_at(deadline, handle.stdin.lock())
                .await
                .map_err(|_| {
                    BrokerError::Io(format!("broker request {req_id} timed out on stdin lock"))
                })?;
            let now = tokio::time::Instant::now();
            let rem = deadline.saturating_duration_since(now);
            if rem < Duration::from_millis(50) {
                return Err(BrokerError::Io(format!(
                    "broker request {req_id} timed out before stdin write"
                )));
            }
            // Drop cross-process wall-clock `deadlineUnixMs` and rely on freshly-computed monotonic
            // relative `timeoutMs` so Windows NTP clock adjustments never cause false TIMEOUTs.
            if let Some(obj) = payload.as_object_mut() {
                obj.remove("deadlineUnixMs");
            }
            if let Some(orig_ms) = payload.get("timeoutMs").and_then(Value::as_u64) {
                let fresh_ms = (rem.as_millis() as u64).min(orig_ms).max(1);
                payload["timeoutMs"] = Value::from(fresh_ms);
            }
            let Some(ref mut stdin) = *stdin_guard else {
                return Err(BrokerError::Io("broker stdin closed".into()));
            };
            let line = format!("{}\n", payload);
            // NEVER tie shared stdin teardown to a single caller's tight remaining deadline:
            // closing `*stdin_guard` tears down SteamBroker and disconnects ALL 211 live CM
            // sessions. Use an independent generous pipe transport timeout for write + flush.
            const STDIN_IO_TIMEOUT: Duration = Duration::from_secs(10);
            match tokio::time::timeout(STDIN_IO_TIMEOUT, stdin.write_all(line.as_bytes())).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    *stdin_guard = None;
                    if let Ok(mut map) = handle.pending.lock() {
                        map.clear();
                    }
                    return Err(BrokerError::Io(e.to_string()));
                }
                Err(_) => {
                    *stdin_guard = None;
                    if let Ok(mut map) = handle.pending.lock() {
                        map.clear();
                    }
                    return Err(BrokerError::Io(format!(
                        "broker request {req_id} timed out on stdin write"
                    )));
                }
            }
            match tokio::time::timeout(STDIN_IO_TIMEOUT, stdin.flush()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    *stdin_guard = None;
                    if let Ok(mut map) = handle.pending.lock() {
                        map.clear();
                    }
                    return Err(BrokerError::Io(e.to_string()));
                }
                Err(_) => {
                    *stdin_guard = None;
                    if let Ok(mut map) = handle.pending.lock() {
                        map.clear();
                    }
                    return Err(BrokerError::Io(format!(
                        "broker request {req_id} timed out on stdin flush"
                    )));
                }
            }
        }
        let delivered = tokio::time::timeout_at(deadline, rx)
            .await
            .map_err(|_| BrokerError::Io(format!("broker request {req_id} timed out")))?
            .map_err(|_| BrokerError::Io("broker channel closed".into()))?;
        guard.disarm();
        if delivered.val().get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(parse_remote_failure(delivered.val()));
        }
        Ok(delivered)
    }

    /// Hot-registers a new game `(app_id, identity)` owned by `owner_id` without dropping CM sessions.
    pub async fn register_game(
        &self,
        owner_id: &str,
        app_id: u32,
        identity: &str,
    ) -> Result<(), BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                if let Some(existing) = st.allowed.get_mut(&app_id) {
                    if existing.identity != identity {
                        return Err(BrokerError::ConflictingGameIdentity(app_id));
                    }
                    existing.owners.insert(owner_id.to_string());
                    return Ok(());
                }
                let mut owners = BTreeSet::new();
                owners.insert(owner_id.to_string());
                st.allowed.insert(
                    app_id,
                    SyntheticGameEntry {
                        identity: identity.to_string(),
                        owners,
                    },
                );
                Ok(())
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let resp = Self::call_live(
                    &handle,
                    json!({
                        "op": "register-game",
                        "clientId": owner_id,
                        "appId": app_id,
                        "identity": identity,
                    }),
                    PendingOp::Generic,
                )
                .await?;
                Self::sync_allowed_mirror(&live.allowed_mirror, &resp);
                if let Ok(mut reg) = live.registered_games.lock() {
                    let entry = reg
                        .entry(app_id)
                        .or_insert_with(|| (identity.to_string(), BTreeSet::new()));
                    entry.0 = identity.to_string();
                    entry.1.insert(owner_id.to_string());
                }
                Ok(())
            }
        }
    }

    /// Hot-unregisters a game `app_id` for `owner_id`; removes the app only when its last owner leaves.
    pub async fn unregister_game(&self, owner_id: &str, app_id: u32) -> Result<(), BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                let mut remove_app = false;
                if let Some(existing) = st.allowed.get_mut(&app_id) {
                    existing.owners.remove(owner_id);
                    if existing.owners.is_empty() {
                        remove_app = true;
                    }
                }
                if remove_app {
                    st.allowed.remove(&app_id);
                    let mut released_leases = Vec::new();
                    for sess in st.sessions.values_mut() {
                        let before = sess.active_app_ids();
                        sess.leases.retain(|(_, a)| *a != app_id);
                        sess.tickets.retain(|k, t| {
                            if t.app_id == app_id {
                                released_leases.push(k.clone());
                                false
                            } else {
                                true
                            }
                        });
                        if before != sess.active_app_ids() {
                            sess.games_played_updates += 1;
                        }
                    }
                    for lease in released_leases {
                        st.mark_lease_state(&lease, SyntheticLeaseState::Released);
                    }
                }
                Ok(())
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let resp = Self::call_live(
                    &handle,
                    json!({
                        "op": "unregister-game",
                        "clientId": owner_id,
                        "appId": app_id,
                    }),
                    PendingOp::Generic,
                )
                .await?;
                Self::sync_allowed_mirror(&live.allowed_mirror, &resp);
                if let Ok(mut reg) = live.registered_games.lock() {
                    let mut remove = false;
                    if let Some((_, owners)) = reg.get_mut(&app_id) {
                        owners.remove(owner_id);
                        if owners.is_empty() {
                            remove = true;
                        }
                    }
                    if remove {
                        reg.remove(&app_id);
                    }
                }
                Ok(())
            }
        }
    }

    fn sync_allowed_mirror(allowed_mirror: &Arc<Mutex<BTreeMap<u32, String>>>, resp: &Value) {
        if let Some(arr) = resp.get("allowedGames").and_then(Value::as_array) {
            if let Ok(mut guard) = allowed_mirror.lock() {
                guard.clear();
                for g in arr {
                    if let Some(id) = g.get("AppId").and_then(Value::as_u64) {
                        let ident = g.get("Identity").and_then(Value::as_str).unwrap_or("");
                        guard.insert(id as u32, ident.to_string());
                    }
                }
            }
        }
    }

    pub fn registered_games(&self) -> BTreeMap<u32, String> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => state
                .lock()
                .unwrap()
                .allowed
                .iter()
                .map(|(k, v)| (*k, v.identity.clone()))
                .collect(),
            Backend::Live(live) => live.allowed_mirror.lock().unwrap().clone(),
        }
    }

    pub async fn acquire_game(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
        network_revision: i64,
    ) -> Result<PresenceAcquireResult, BrokerError> {
        self.acquire_game_with_deadline(
            client_id,
            steam_id,
            app_id,
            identity,
            network_revision,
            Duration::from_secs(45),
        )
        .await
    }

    pub async fn acquire_game_with_deadline(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
        network_revision: i64,
        timeout: Duration,
    ) -> Result<PresenceAcquireResult, BrokerError> {
        if timeout < Duration::from_millis(500) {
            return Err(BrokerError::Io(
                "broker request acquire-game operation deadline exceeded".into(),
            ));
        }
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                st.validate_game(app_id, identity)?;
                let existed = st
                    .sessions
                    .get(steam_id)
                    .is_some_and(|s| s.connected);
                let session = st
                    .sessions
                    .entry(steam_id.to_string())
                    .or_insert_with(|| SyntheticSession {
                        connected: true,
                        generation: Uuid::new_v4().to_string(),
                        route: None,
                        leases: BTreeSet::new(),
                        tickets: HashMap::new(),
                        games_played_updates: 0,
                        cm_connect_count: 1,
                        cm_connect_attempts: 1,
                        cm_reuse_count: 0,
                        cm_close_count: 0,
                        last_close_reason: None,
                    });
                if !session.connected {
                    session.connected = true;
                    session.generation = Uuid::new_v4().to_string();
                    session.cm_connect_count += 1;
                    session.cm_connect_attempts += 1;
                }
                let before = session.active_app_ids();
                session.leases.insert((client_id.to_string(), app_id));
                let after = session.active_app_ids();
                if before != after {
                    session.games_played_updates += 1;
                }
                Ok(PresenceAcquireResult {
                    session_generation: session.generation.clone(),
                    active_app_ids: after,
                    reused_session: existed,
                })
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let native_timeout_ms = compute_native_timeout_ms(timeout, 45_000);
                let deadline_unix_ms = compute_deadline_unix_ms(timeout);
                let delivered = Self::call_live_with_timeout_guarded(
                    &handle,
                    json!({
                        "op": "acquire-game",
                        "clientId": client_id,
                        "steamId": steam_id,
                        "appId": app_id,
                        "identity": identity,
                        "networkRevision": network_revision,
                        "timeoutMs": native_timeout_ms,
                        "deadlineUnixMs": deadline_unix_ms,
                    }),
                    PendingOp::AcquireGame {
                        steam_id: steam_id.to_string(),
                        client_id: client_id.to_string(),
                        app_id,
                    },
                    timeout,
                )
                .await?;
                let resp = delivered.into_value_adopted()?;
                let active = parse_active_apps(&resp);
                let gen_id = non_empty_str(resp.get("sessionGeneration")).unwrap_or_else(|| {
                    live.mirror
                        .lock()
                        .map(|m| m.session_generation(steam_id))
                        .unwrap_or_default()
                });
                Ok(PresenceAcquireResult {
                    session_generation: gen_id,
                    active_app_ids: active,
                    reused_session: true,
                })
            }
        }
    }

    pub async fn release_game(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        network_revision: i64,
    ) -> Result<Vec<u32>, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                let mut released_leases = Vec::new();
                let after = {
                    let Some(sess) = st.sessions.get_mut(steam_id) else {
                        return Ok(Vec::new());
                    };
                    let before = sess.active_app_ids();
                    sess.leases.remove(&(client_id.to_string(), app_id));
                    sess.tickets.retain(|k, t| {
                        if t.client_id == client_id && t.app_id == app_id {
                            released_leases.push(k.clone());
                            false
                        } else {
                            true
                        }
                    });
                    let after = sess.active_app_ids();
                    if before != after {
                        sess.games_played_updates += 1;
                    }
                    after
                };
                for lease in released_leases {
                    st.mark_lease_state(&lease, SyntheticLeaseState::Released);
                }
                Ok(after)
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let resp = Self::call_live(
                    &handle,
                    json!({
                        "op": "release-game",
                        "clientId": client_id,
                        "steamId": steam_id,
                        "appId": app_id,
                        "networkRevision": network_revision,
                    }),
                    PendingOp::ReleaseGame {
                        steam_id: steam_id.to_string(),
                        client_id: client_id.to_string(),
                        app_id,
                        expected_lease_seq: None,
                    },
                )
                .await?;
                Ok(parse_active_apps(&resp))
            }
        }
    }

    pub async fn acquire_ticket(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
        ensure_free_license: bool,
        network_revision: i64,
    ) -> Result<TicketAcquireResult, BrokerError> {
        self.acquire_ticket_with_deadline(
            client_id,
            steam_id,
            app_id,
            identity,
            ensure_free_license,
            network_revision,
            Duration::from_secs(45),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_ticket_with_deadline(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
        ensure_free_license: bool,
        network_revision: i64,
        timeout: Duration,
    ) -> Result<TicketAcquireResult, BrokerError> {
        let (res, mut guard) = self
            .acquire_ticket_guarded_with_deadline(
                client_id,
                steam_id,
                app_id,
                identity,
                ensure_free_license,
                network_revision,
                timeout,
            )
            .await?;
        guard.disarm()?;
        Ok(res)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_ticket_guarded_with_deadline(
        &self,
        client_id: &str,
        steam_id: &str,
        app_id: u32,
        identity: &str,
        ensure_free_license: bool,
        network_revision: i64,
        timeout: Duration,
    ) -> Result<(TicketAcquireResult, TicketAcquireLeaseGuard), BrokerError> {
        if timeout < Duration::from_secs(1) {
            return Err(BrokerError::Io(
                "broker request ticket operation deadline exceeded".into(),
            ));
        }
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                st.validate_game(app_id, identity)?;
                let (lease, after, gen_id) = {
                    let session = st
                        .sessions
                        .entry(steam_id.to_string())
                        .or_insert_with(|| SyntheticSession {
                            connected: true,
                            generation: Uuid::new_v4().to_string(),
                            route: None,
                            leases: BTreeSet::new(),
                            tickets: HashMap::new(),
                            games_played_updates: 0,
                            cm_connect_count: 1,
                            cm_connect_attempts: 1,
                            cm_reuse_count: 0,
                            cm_close_count: 0,
                            last_close_reason: None,
                        });
                    if !session.connected {
                        session.connected = true;
                        session.generation = Uuid::new_v4().to_string();
                        session.cm_connect_count += 1;
                        session.cm_connect_attempts += 1;
                    }
                    let before = session.active_app_ids();
                    session.leases.insert((client_id.to_string(), app_id));
                    let after = session.active_app_ids();
                    if before != after {
                        session.games_played_updates += 1;
                    }
                    let lease = Uuid::new_v4().to_string();
                    session.tickets.insert(
                        lease.clone(),
                        SyntheticTicket {
                            client_id: client_id.to_string(),
                            app_id,
                        },
                    );
                    (lease, after, session.generation.clone())
                };
                let issuing_epoch = st.process_epoch;
                st.register_lease(
                    lease.clone(),
                    steam_id.to_string(),
                    client_id.to_string(),
                    gen_id,
                );
                let lease_guard = TicketAcquireLeaseGuard {
                    inner: Some(TicketLeaseGuardInner::Synthetic {
                        state: Arc::clone(state),
                        client_id: client_id.to_string(),
                        steam_id: steam_id.to_string(),
                        lease: lease.clone(),
                    }),
                };
                Ok((
                    TicketAcquireResult {
                        lease,
                        app_id,
                        identity: identity.to_string(),
                        active_app_ids: after,
                        ticket_b64: format!("SYNTHETIC_TICKET_{steam_id}_{app_id}_{identity}"),
                        process_epoch: issuing_epoch,
                    },
                    lease_guard,
                ))
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let issuing_epoch = handle.process_epoch;
                let native_timeout_ms = compute_native_timeout_ms(timeout, 40_000);
                let deadline_unix_ms = compute_deadline_unix_ms(timeout);
                let mut delivered = Self::call_live_with_timeout_guarded(
                    &handle,
                    json!({
                        "op": "ticket",
                        "clientId": client_id,
                        "steamId": steam_id,
                        "appId": app_id,
                        "identity": identity,
                        "ensureFreeLicense": ensure_free_license,
                        "networkRevision": network_revision,
                        "timeoutMs": native_timeout_ms,
                        "deadlineUnixMs": deadline_unix_ms,
                    }),
                    PendingOp::AcquireTicket {
                        steam_id: steam_id.to_string(),
                    },
                    timeout,
                )
                .await?;
                let still_active = live
                    .mirror
                    .lock()
                    .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?
                    .active_epoch
                    == Some(issuing_epoch);
                if !still_active {
                    delivered.compensation = None;
                    return Err(BrokerError::Disconnected);
                }
                let lease = delivered
                    .val()
                    .get("lease")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let data = delivered
                    .val()
                    .get("data")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let active = parse_active_apps(delivered.val());
                let lease_guard = TicketAcquireLeaseGuard {
                    inner: Some(TicketLeaseGuardInner::Live(delivered)),
                };
                Ok((
                    TicketAcquireResult {
                        lease,
                        app_id,
                        identity: identity.to_string(),
                        active_app_ids: active,
                        ticket_b64: data,
                        process_epoch: issuing_epoch,
                    },
                    lease_guard,
                ))
            }
        }
    }

    /// Owner-scoped, revision-independent, idempotent ticket release:
    /// verifies `(client_id, steam_id)` owns `lease` before revoking; returns `Ok(())`
    /// idempotently if already released by the same owner or if the owning session/generation
    /// already closed, while strictly rejecting cross-owner releases.
    pub async fn release_ticket(
        &self,
        client_id: &str,
        steam_id: &str,
        lease: &str,
        network_revision: i64,
    ) -> Result<(), BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                let Some(rec) = st.lease_ledger.get(lease).cloned() else {
                    return Err(BrokerError::UnknownLease(lease.to_string()));
                };
                if rec.client_id != client_id || rec.steam_id != steam_id {
                    return Err(BrokerError::UnknownLease(lease.to_string()));
                }
                match rec.state {
                    SyntheticLeaseState::Active => {
                        if let Some(sess) = st.sessions.get_mut(steam_id) {
                            if sess.generation == rec.generation {
                                sess.tickets.remove(lease);
                            }
                        }
                        st.mark_lease_state(lease, SyntheticLeaseState::Released);
                        Ok(())
                    }
                    SyntheticLeaseState::Released | SyntheticLeaseState::SessionClosed => Ok(()),
                }
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let session_gen = live
                    .mirror
                    .lock()
                    .ok()
                    .map(|m| m.session_generation(steam_id))
                    .filter(|s| !s.is_empty());
                let cmd = build_release_ticket_cmd(
                    client_id,
                    steam_id,
                    lease,
                    session_gen.as_deref(),
                    network_revision,
                );
                match Self::call_live(
                    &handle,
                    cmd,
                    PendingOp::ReleaseTicket {
                        steam_id: steam_id.to_string(),
                    },
                )
                .await
                {
                    Ok(_) => Ok(()),
                    Err(BrokerError::RemoteFailure { ref name, .. })
                        if name == "TICKET_LEASE_OWNER_MISMATCH"
                            || name == "UNKNOWN_TICKET_LEASE" =>
                    {
                        Err(BrokerError::UnknownLease(lease.to_string()))
                    }
                    Err(err) => Err(err),
                }
            }
        }
    }

    /// Authoritative broker-side release of ALL presence + ticket leases held by `client_id`.
    pub async fn release_client(&self, client_id: &str) -> Result<ClientReleaseResult, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                let mut affected_accounts = 0usize;
                let mut released_tickets = 0usize;
                let mut released_leases = Vec::new();
                for session in st.sessions.values_mut() {
                    let before = session.active_app_ids();
                    let had_lease = session.leases.iter().any(|(c, _)| c == client_id);
                    session.leases.retain(|(c, _)| c != client_id);
                    let before_t = session.tickets.len();
                    session.tickets.retain(|k, t| {
                        if t.client_id == client_id {
                            released_leases.push(k.clone());
                            false
                        } else {
                            true
                        }
                    });
                    let removed_t = before_t - session.tickets.len();
                    released_tickets += removed_t;
                    let after = session.active_app_ids();
                    if before != after {
                        session.games_played_updates += 1;
                    }
                    if had_lease || removed_t > 0 {
                        affected_accounts += 1;
                    }
                }
                for lease in released_leases {
                    st.mark_lease_state(&lease, SyntheticLeaseState::Released);
                }
                Ok(ClientReleaseResult {
                    affected_accounts,
                    released_tickets,
                })
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                let resp = Self::call_live(
                    &handle,
                    json!({
                        "op": "release-client-all",
                        "clientId": client_id,
                    }),
                    PendingOp::ReleaseClientAll,
                )
                .await?;
                let affected = resp
                    .get("affectedAccounts")
                    .and_then(Value::as_u64)
                    .unwrap_or(0) as usize;
                let released_tickets = resp
                    .get("releasedTickets")
                    .and_then(Value::as_u64)
                    .unwrap_or(0) as usize;
                Ok(ClientReleaseResult {
                    affected_accounts: affected,
                    released_tickets,
                })
            }
        }
    }

    pub async fn connect_live(
        &self,
        steam_id: &str,
        account: &str,
        refresh_token: &str,
        endpoint: &str,
        network: Option<Value>,
    ) -> Result<(String, bool), BrokerError> {
        self.connect_live_with_route(steam_id, account, refresh_token, endpoint, network, None)
            .await
    }

    /// Connects or reuses a shared CM session ONLY when `(account, networkRevision, endpoint,
    /// route_fp, localProxyUri, networkMode)` match the active session.
    pub async fn connect_live_with_route(
        &self,
        steam_id: &str,
        account: &str,
        refresh_token: &str,
        endpoint: &str,
        network: Option<Value>,
        route_fp: Option<&str>,
    ) -> Result<(String, bool), BrokerError> {
        self.connect_live_with_route_deadline(
            steam_id,
            account,
            refresh_token,
            endpoint,
            network,
            route_fp,
            Duration::from_secs(35),
        )
        .await
    }

    /// Connects or reuses a shared CM session with an explicit operation-level deadline
    /// propagated to `SessionBroker.cs` via `timeoutMs` so connect+logon stay strictly bounded.
    #[allow(clippy::too_many_arguments)]
    pub async fn connect_live_with_route_deadline(
        &self,
        steam_id: &str,
        account: &str,
        refresh_token: &str,
        endpoint: &str,
        network: Option<Value>,
        route_fp: Option<&str>,
        timeout: Duration,
    ) -> Result<(String, bool), BrokerError> {
        let route = RouteMatchKey::from_connect_args(account, endpoint, network.as_ref(), route_fp);
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                if let Some(existing) = st.sessions.get_mut(steam_id) {
                    if existing.connected && existing.route.as_ref() == Some(&route) {
                        existing.cm_reuse_count += 1;
                        return Ok((existing.generation.clone(), true));
                    }
                    let old_gen = existing.generation.clone();
                    let prev_connects = existing.cm_connect_count;
                    let prev_attempts = existing.cm_connect_attempts;
                    let prev_reuses = existing.cm_reuse_count;
                    let prev_closes = existing.cm_close_count + u64::from(existing.connected);
                    let prev_updates = existing.games_played_updates;
                    st.mark_generation_closed(steam_id, &old_gen);
                    let gen_id = Uuid::new_v4().to_string();
                    st.sessions.insert(
                        steam_id.to_string(),
                        SyntheticSession {
                            connected: true,
                            generation: gen_id.clone(),
                            route: Some(route),
                            leases: BTreeSet::new(),
                            tickets: HashMap::new(),
                            games_played_updates: prev_updates,
                            cm_connect_count: prev_connects + 1,
                            cm_connect_attempts: prev_attempts + 1,
                            cm_reuse_count: prev_reuses,
                            cm_close_count: prev_closes,
                            last_close_reason: None,
                        },
                    );
                    return Ok((gen_id, false));
                }
                let gen_id = Uuid::new_v4().to_string();
                st.sessions.insert(
                    steam_id.to_string(),
                    SyntheticSession {
                        connected: true,
                        generation: gen_id.clone(),
                        route: Some(route),
                        leases: BTreeSet::new(),
                        tickets: HashMap::new(),
                        games_played_updates: 0,
                        cm_connect_count: 1,
                        cm_connect_attempts: 1,
                        cm_reuse_count: 0,
                        cm_close_count: 0,
                        last_close_reason: None,
                    },
                );
                Ok((gen_id, false))
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                if handle.eof.load(Ordering::Acquire) {
                    return Err(BrokerError::Io(
                        "broker stdout EOF (respawn required)".into(),
                    ));
                }
                if let Ok(mut guard) = live.mirror.lock() {
                    if let Some(gen_id) = guard.try_reuse_fast_path(steam_id, &route) {
                        return Ok((gen_id, true));
                    }
                    guard.record_connect_attempt(steam_id);
                }
                if timeout < Duration::from_secs(1) {
                    return Err(BrokerError::Io(
                        "broker request connect operation deadline exceeded".into(),
                    ));
                }
                let native_timeout_ms = compute_native_timeout_ms(timeout, 30_000);
                let deadline_unix_ms = compute_deadline_unix_ms(timeout);
                let mut cmd = json!({
                    "op": "connect",
                    "clientId": "steam-core",
                    "steamId": steam_id,
                    "account": account,
                    "refreshToken": refresh_token,
                    "endpoint": endpoint,
                    "timeoutMs": native_timeout_ms,
                    "deadlineUnixMs": deadline_unix_ms,
                });
                if let Some(ref fp) = route.route_fingerprint {
                    cmd["proxyFingerprint"] = Value::String(fp.clone());
                }
                if let Some(net) = network {
                    cmd["network"] = net;
                }
                let delivered = Self::call_live_with_timeout_guarded(
                    &handle,
                    cmd,
                    PendingOp::Connect {
                        steam_id: steam_id.to_string(),
                        route,
                    },
                    timeout,
                )
                .await?;
                let resp = delivered.into_value_adopted()?;
                let gen_id = resp
                    .get("sessionGeneration")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let reused = resp
                    .get("reused")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                Ok((gen_id, reused))
            }
        }
    }

    /// Disconnects a specific CM `session_generation` for `steam_id` (generation-scoped, so a
    /// newer session generation is never torn down). Used when a stale in-flight connect ACK
    /// arrives after the account's proxy binding already migrated away.
    pub async fn disconnect_generation(
        &self,
        steam_id: &str,
        session_generation: &str,
        timeout: Duration,
    ) -> Result<bool, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let mut st = state.lock().unwrap();
                let should_close = st.sessions.get(steam_id).is_some_and(|s| {
                    s.connected
                        && (session_generation.is_empty() || s.generation == session_generation)
                });
                if !should_close {
                    return Ok(false);
                }
                let old_gen = st
                    .sessions
                    .get(steam_id)
                    .map(|s| s.generation.clone())
                    .unwrap_or_default();
                st.mark_generation_closed(steam_id, &old_gen);
                if let Some(sess) = st.sessions.get_mut(steam_id) {
                    sess.connected = false;
                    sess.leases.clear();
                    sess.tickets.clear();
                    sess.cm_close_count += 1;
                    sess.last_close_reason = Some("disconnect_command".to_string());
                }
                Ok(true)
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                if handle.eof.load(Ordering::Acquire) {
                    return Ok(false);
                }
                let mut cmd = json!({
                    "op": "disconnect",
                    "clientId": "steam-core",
                    "steamId": steam_id,
                });
                if !session_generation.is_empty() {
                    cmd["sessionGeneration"] = Value::String(session_generation.to_string());
                }
                let resp =
                    Self::call_live_with_timeout(&handle, cmd, PendingOp::Generic, timeout).await?;
                let disconnected = resp
                    .get("disconnected")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if disconnected && !session_generation.is_empty() {
                    if let Ok(mut guard) = live.mirror.lock() {
                        if guard.active_epoch == Some(handle.process_epoch) {
                            guard.mark_generation_disconnected(steam_id, session_generation);
                        }
                    }
                }
                Ok(disconnected)
            }
        }
    }

    /// Fetches a fresh Steam Web `accessToken` over the ALREADY-CONNECTED shared CM session
    /// (`SessionBroker.cs` `op == "web"`), validating `connected && account == active` and matching
    /// `network_revision`. Strictly read-only on the active CM session — NEVER spawns a duplicate CM login.
    pub async fn fetch_web_access_token(
        &self,
        steam_id: &str,
        account: &str,
        network_revision: i64,
    ) -> Result<String, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let st = state.lock().unwrap();
                let Some(sess) = st.sessions.get(steam_id) else {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "SESSION_NOT_CONNECTED".into(),
                        endpoint: None,
                        proxy_fingerprint: None,
                        session_generation: None,
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("SessionNotConnected".into()),
                        cause_kind: None,
                        reason: Some("no active connected CM session for web token".into()),
                    });
                };
                let sess_fp = sess.route.as_ref().and_then(|r| r.route_fingerprint.clone());
                let sess_gen = (!sess.generation.is_empty()).then(|| sess.generation.clone());
                if !sess.connected || sess.generation.is_empty() {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "SESSION_NOT_CONNECTED".into(),
                        endpoint: sess.route.as_ref().map(|r| r.endpoint.clone()),
                        proxy_fingerprint: sess_fp,
                        session_generation: sess_gen,
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("SessionNotConnected".into()),
                        cause_kind: None,
                        reason: Some("CM session is disconnected".into()),
                    });
                }
                let Some(ref route) = sess.route else {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "SESSION_ACCOUNT_MISMATCH".into(),
                        endpoint: None,
                        proxy_fingerprint: None,
                        session_generation: sess_gen,
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("SessionAccountMismatch".into()),
                        cause_kind: None,
                        reason: Some("active CM session has no bound account route".into()),
                    });
                };
                if route.account != account {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "SESSION_ACCOUNT_MISMATCH".into(),
                        endpoint: Some(route.endpoint.clone()),
                        proxy_fingerprint: sess_fp,
                        session_generation: sess_gen,
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("SessionAccountMismatch".into()),
                        cause_kind: None,
                        reason: Some("active CM session account does not match requested account".into()),
                    });
                }
                if route.network_revision != network_revision {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "SESSION_REVISION_MISMATCH".into(),
                        endpoint: Some(route.endpoint.clone()),
                        proxy_fingerprint: sess_fp,
                        session_generation: sess_gen,
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("SessionRevisionMismatch".into()),
                        cause_kind: None,
                        reason: Some(format!(
                            "active CM session revision {} != requested {}",
                            route.network_revision, network_revision
                        )),
                    });
                }
                Ok(format!("SYNTHETIC_WEB_TOKEN_{steam_id}_{}", sess.generation))
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                if handle.eof.load(Ordering::Acquire) {
                    return Err(BrokerError::Io(
                        "broker stdout EOF (respawn required)".into(),
                    ));
                }
                let gen_id = live
                    .mirror
                    .lock()
                    .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?
                    .active_web_session_context(steam_id, account, network_revision)?;
                let resp = Self::call_live(
                    &handle,
                    json!({
                        "op": "web",
                        "clientId": "steam-core",
                        "steamId": steam_id,
                        "account": account,
                        "sessionGeneration": gen_id,
                        "networkRevision": network_revision,
                    }),
                    PendingOp::Generic,
                )
                .await?;
                let token = resp
                    .get("accessToken")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "EMPTY_WEB_ACCESS_TOKEN".into(),
                        endpoint: None,
                        proxy_fingerprint: None,
                        session_generation: Some(gen_id.clone()),
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("EmptyWebAccessToken".into()),
                        cause_kind: None,
                        reason: Some("broker returned empty accessToken".into()),
                    })?;
                if token.len() > 8192
                    || token
                        .bytes()
                        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b == b';')
                {
                    return Err(BrokerError::RemoteFailure {
                        stage: "web".into(),
                        result: 0,
                        name: "MALFORMED_WEB_ACCESS_TOKEN".into(),
                        endpoint: None,
                        proxy_fingerprint: None,
                        session_generation: Some(gen_id),
                        user_initiated: None,
                        logged_off_result: None,
                        error_kind: Some("MalformedWebAccessToken".into()),
                        cause_kind: None,
                        reason: Some("broker returned malformed accessToken".into()),
                    });
                }
                Ok(token.to_string())
            }
        }
    }

    pub async fn tbh_readonly_probe(
        &self,
        client_id: &str,
        steam_id: &str,
        account: &str,
        network_revision: i64,
    ) -> Result<TbhReadonlyProbeResult, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(_) => Ok(TbhReadonlyProbeResult {
                sub_proof_ok: true,
                sub_mask: Some(0),
                inventory_ok: true,
                inventory_bytes: 2,
            }),
            Backend::Live(live) => {
                let handle = live.current_handle();
                let gen_id = live
                    .mirror
                    .lock()
                    .map(|m| m.session_generation(steam_id))
                    .unwrap_or_default();
                let r_sub = Self::call_live(
                    &handle,
                    json!({
                        "op": "subscription-proof",
                        "clientId": client_id,
                        "account": account,
                        "steamId": steam_id,
                        "appId": platform_ipc::APP_ID_TBH,
                        "identity": platform_ipc::IDENTITY_TBH,
                        "sessionGeneration": gen_id,
                        "networkRevision": network_revision,
                    }),
                    PendingOp::Generic,
                )
                .await;
                let (sub_proof_ok, sub_mask) = match r_sub {
                    Ok(v) => (
                        true,
                        v.get("proof")
                            .and_then(|p| p.get("mask"))
                            .and_then(Value::as_i64),
                    ),
                    Err(_) => (false, None),
                };
                let r_inv = Self::call_live(
                    &handle,
                    json!({
                        "op": "inventory-details",
                        "clientId": client_id,
                        "account": account,
                        "steamId": steam_id,
                        "appId": platform_ipc::APP_ID_TBH,
                        "identity": platform_ipc::IDENTITY_TBH,
                        "sessionGeneration": gen_id,
                        "networkRevision": network_revision,
                    }),
                    PendingOp::Generic,
                )
                .await;
                let (inventory_ok, inventory_bytes) = match r_inv {
                    Ok(v) => {
                        let expected_chunks = v
                            .get("inventoryChunkCount")
                            .and_then(Value::as_u64);
                        let observed_chunks = v
                            .get("_observedInventoryChunks")
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        match (
                            expected_chunks,
                            v.get("inventoryBytes").and_then(Value::as_u64),
                        ) {
                            (Some(ec), Some(bytes)) if ec == observed_chunks => (true, bytes),
                            _ => (false, 0),
                        }
                    }
                    Err(_) => (false, 0),
                };
                Ok(TbhReadonlyProbeResult {
                    sub_proof_ok,
                    sub_mask,
                    inventory_ok,
                    inventory_bytes,
                })
            }
        }
    }

    /// Generic read-only Steam CM inventory query (`CInventory_GetInventory` via `inventory-details`).
    /// Reassembles and integrity-verifies chunked UTF-8 JSON payloads for any registered `(app_id, identity)`.
    pub async fn query_steam_inventory(
        &self,
        client_id: &str,
        steam_id: &str,
        account: &str,
        app_id: u32,
        identity: &str,
        network_revision: i64,
    ) -> Result<SteamInventorySnapshot, BrokerError> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => {
                let g = state.lock().unwrap();
                match g.allowed.get(&app_id) {
                    Some(reg) if reg.identity == identity => {}
                    _ => return Err(BrokerError::DisallowedGame(app_id, identity.to_string())),
                }
                Ok(SteamInventorySnapshot {
                    app_id,
                    etag: Some("synthetic".into()),
                    item_json: "[]".into(),
                    removed_item_ids: Vec::new(),
                    inventory_bytes: 2,
                    observed_at_ms: 0,
                    source: "synthetic-cm-inventory-v1".into(),
                })
            }
            Backend::Live(live) => {
                let handle = live.current_handle();
                if handle.eof.load(Ordering::Acquire) {
                    return Err(BrokerError::Io(
                        "broker stdout EOF (respawn required)".into(),
                    ));
                }
                let gen_id = live
                    .mirror
                    .lock()
                    .map_err(|_| BrokerError::Io("mirror lock poisoned".into()))?
                    .active_web_session_context(steam_id, account, network_revision)?;
                let v = Self::call_live(
                    &handle,
                    json!({
                        "op": "inventory-details",
                        "clientId": client_id,
                        "account": account,
                        "steamId": steam_id,
                        "appId": app_id,
                        "identity": identity,
                        "sessionGeneration": gen_id,
                        "networkRevision": network_revision,
                    }),
                    PendingOp::Generic,
                )
                .await?;
                if let Some(err) = v.get("_inventoryIntegrityError").and_then(Value::as_str) {
                    return Err(BrokerError::Io(format!("inventory integrity error: {err}")));
                }
                let expected_chunks = v
                    .get("inventoryChunkCount")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        BrokerError::Io("inventory-details response missing inventoryChunkCount".into())
                    })?;
                let inventory_bytes = v
                    .get("inventoryBytes")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        BrokerError::Io("inventory-details response missing inventoryBytes".into())
                    })?;
                let observed_chunks = v
                    .get("_observedInventoryChunks")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if expected_chunks != observed_chunks {
                    return Err(BrokerError::Io(format!(
                        "inventory chunk count mismatch: expected={expected_chunks}, observed={observed_chunks}"
                    )));
                }
                let item_json = if expected_chunks == 0 && inventory_bytes == 0 {
                    String::new()
                } else {
                    v.get("_reassembledInventoryJson")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .ok_or_else(|| {
                            BrokerError::Io(
                                "inventory-details missing reassembled payload".into(),
                            )
                        })?
                };
                let removed_item_ids = v
                    .get("removedItemIds")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(SteamInventorySnapshot {
                    app_id,
                    etag: non_empty_str(v.get("etag")),
                    item_json,
                    removed_item_ids,
                    inventory_bytes,
                    observed_at_ms: v
                        .get("observedAt")
                        .and_then(Value::as_i64)
                        .unwrap_or(0),
                    source: non_empty_str(v.get("source"))
                        .unwrap_or_else(|| "steam-cm-inventory-get-v1".into()),
                })
            }
        }
    }

    pub fn snapshot_sessions(&self) -> Vec<SessionStatusSnapshot> {
        match self.backend.as_ref() {
            Backend::Synthetic(state) => state
                .lock()
                .unwrap()
                .sessions
                .iter()
                .map(|(sid, s)| SessionStatusSnapshot {
                    steam_id: sid.clone(),
                    connected: s.connected,
                    session_generation: s.generation.clone(),
                    active_app_ids: s.active_app_ids(),
                    active_ticket_count: s.tickets.len(),
                    games_played_updates: s.games_played_updates,
                    cm_connect_count: s.cm_connect_count,
                    cm_connect_attempts: s.cm_connect_attempts,
                    cm_reuse_count: s.cm_reuse_count,
                    cm_close_count: s.cm_close_count,
                    network_revision: s.route.as_ref().map_or(0, |r| r.network_revision),
                    endpoint: s.route.as_ref().map(|r| r.endpoint.clone()),
                    route_fingerprint: s.route.as_ref().and_then(|r| r.route_fingerprint.clone()),
                    last_close_reason: s.last_close_reason.clone(),
                    last_close_stage: None,
                    last_close_user_initiated: None,
                    last_logged_off_result: None,
                    last_error_kind: None,
                    last_cause_kind: None,
                })
                .collect(),
            Backend::Live(live) => live
                .mirror
                .lock()
                .map(|m| m.snapshots())
                .unwrap_or_default(),
        }
    }
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_remote_failure(resp: &Value) -> BrokerError {
    BrokerError::RemoteFailure {
        stage: non_empty_str(resp.get("stage")).unwrap_or_else(|| "unknown".to_string()),
        result: resp.get("result").and_then(Value::as_i64).unwrap_or(0),
        name: resp
            .get("resultName")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        endpoint: non_empty_str(resp.get("endpoint")),
        proxy_fingerprint: non_empty_str(resp.get("proxyFingerprint")),
        session_generation: non_empty_str(resp.get("sessionGeneration")),
        user_initiated: resp.get("userInitiated").and_then(Value::as_bool),
        logged_off_result: resp.get("loggedOffResult").and_then(Value::as_i64),
        error_kind: non_empty_str(resp.get("errorKind")),
        cause_kind: non_empty_str(resp.get("causeKind")),
        reason: non_empty_str(resp.get("reason")),
    }
}

fn build_release_ticket_cmd(
    client_id: &str,
    steam_id: &str,
    lease: &str,
    session_generation: Option<&str>,
    network_revision: i64,
) -> Value {
    let mut cmd = json!({
        "op": "release",
        "clientId": client_id,
        "steamId": steam_id,
        "lease": lease,
        "networkRevision": network_revision,
    });
    if let Some(gen_id) = session_generation.filter(|s| !s.is_empty()) {
        cmd["sessionGeneration"] = Value::String(gen_id.to_string());
    }
    cmd
}

/// Only builds a compensatory release command for an explicit late ticket issuance reply
/// (`op == "ticket"`, or legacy reply with non-empty `data` and no `op == "release"` / `alreadyReleased`).
/// Never triggers on `op == "release"` or `alreadyReleased` replies (prevents release self-loop).
fn build_late_ticket_release_cmd(val: &Value, fallback_revision: i64) -> Option<Value> {
    let op = non_empty_str(val.get("op"));
    let is_ticket_issue = match op.as_deref() {
        Some("ticket") => true,
        Some(_) => false,
        None => {
            non_empty_str(val.get("data")).is_some()
                && val.get("alreadyReleased").is_none()
        }
    };
    if !is_ticket_issue {
        return None;
    }
    let lease = non_empty_str(val.get("lease"))?;
    let sid = non_empty_str(val.get("steamId"))?;
    let cid = non_empty_str(val.get("clientId"))?;
    let session_gen = non_empty_str(val.get("sessionGeneration"));
    let revision = val
        .get("networkRevision")
        .and_then(Value::as_i64)
        .unwrap_or(fallback_revision);
    let mut cmd = build_release_ticket_cmd(&cid, &sid, &lease, session_gen.as_deref(), revision);
    cmd["request"] = Value::String(Uuid::new_v4().to_string());
    Some(cmd)
}

fn compute_native_timeout_ms(timeout: Duration, cap_ms: u64) -> u64 {
    let budget_ms = timeout.as_millis() as u64;
    budget_ms
        .saturating_sub(1_000)
        .max(budget_ms / 2)
        .clamp(500, cap_ms)
        .min(budget_ms)
}

fn compute_deadline_unix_ms(rem: Duration) -> i64 {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    now_ms.saturating_add(rem.as_millis().min(i64::MAX as u128) as i64)
}

fn build_late_acquire_game_release_cmd(
    val: &Value,
    mirror: &mut MirrorState,
    fallback_revision: i64,
) -> Option<(String, PendingOp, Value)> {
    if non_empty_str(val.get("op")).as_deref() != Some("acquire-game") {
        return None;
    }
    let lease_seq = val.get("leaseSeq").and_then(Value::as_u64)?;
    if lease_seq == 0 {
        return None;
    }
    let sid = non_empty_str(val.get("steamId"))?;
    let cid = non_empty_str(val.get("clientId"))?;
    let app_id = val.get("appId").and_then(Value::as_u64)? as u32;
    if app_id == 0 {
        return None;
    }
    let session_gen = non_empty_str(val.get("sessionGeneration"));
    let gen_key = session_gen.clone().unwrap_or_default();
    let key = (sid.clone(), gen_key, cid.clone(), app_id);
    if let Some(ref g) = session_gen {
        if mirror.find_closed_generation(&sid, g).is_some() {
            mirror.orphaned_game_leases.remove(&key);
            return None;
        }
    }
    let created = val.get("created").and_then(Value::as_bool).unwrap_or(false);
    // Conditional compensation mirroring `orphaned_connect_generations`:
    // - Fresh `acquire-game` (`created == true`) undelivered/dropped without adoption -> record
    //   in `orphaned_game_leases` and send compensatory `release-game` with `expectedLeaseSeq`.
    // - Duplicate `acquire-game` (`created == false`) undelivered/dropped -> ONLY reclaim when
    //   already tracked in `orphaned_game_leases` (meaning the initial fresh acquire was never
    //   adopted by any live owner); otherwise stay NO-OP so a live owner's presence & active
    //   tickets are never disturbed.
    let effective_seq = if created {
        if mirror.orphaned_game_leases.len() > 2048
            && !mirror.orphaned_game_leases.contains_key(&key)
        {
            mirror.orphaned_game_leases.clear();
        }
        let entry = mirror.orphaned_game_leases.entry(key).or_insert(lease_seq);
        if lease_seq > *entry {
            *entry = lease_seq;
        }
        *entry
    } else {
        let tracked_seq = mirror.orphaned_game_leases.get_mut(&key)?;
        if lease_seq > *tracked_seq {
            *tracked_seq = lease_seq;
        }
        *tracked_seq
    };
    let revision = val
        .get("networkRevision")
        .and_then(Value::as_i64)
        .unwrap_or(fallback_revision);
    let req_id = Uuid::new_v4().to_string();
    let mut cmd = json!({
        "request": req_id,
        "op": "release-game",
        "clientId": cid,
        "steamId": sid,
        "appId": app_id,
        "networkRevision": revision,
        "expectedLeaseSeq": effective_seq,
        "preserveTickets": true,
    });
    if let Some(gen_id) = session_gen {
        cmd["sessionGeneration"] = Value::String(gen_id);
    }
    Some((
        req_id,
        PendingOp::ReleaseGame {
            steam_id: sid,
            client_id: cid,
            app_id,
            expected_lease_seq: Some(effective_seq),
        },
        cmd,
    ))
}

fn spawn_late_compensation(
    val: &Value,
    mirror_r: &Arc<Mutex<MirrorState>>,
    pending_r: &Arc<Mutex<HashMap<String, PendingRpc>>>,
    stdin_late: &Arc<AsyncMutex<Option<BoxedStdin>>>,
    runtime: &tokio::runtime::Handle,
) {
    // 1. Explicit ticket issuance -> register & send one tracked `release` RPC.
    // 2. Explicit `acquire-game` -> register & send one generation-scoped `release-game` RPC.
    // 3. Undelivered fresh `connect` (or reused `connect` on a still-orphaned generation) ->
    //    register & send one generation+takeoverSeq-scoped `disconnect` RPC.
    let fallback_rev = val
        .get("steamId")
        .and_then(Value::as_str)
        .and_then(|sid| mirror_r.lock().ok().map(|m| m.session_revision(sid)))
        .unwrap_or(0);
    let compensatory = if let Some(rel_cmd) = build_late_ticket_release_cmd(val, fallback_rev) {
        let comp_req_id = rel_cmd["request"].as_str().unwrap_or("").to_string();
        let comp_sid = rel_cmd["steamId"].as_str().unwrap_or("").to_string();
        Some((
            comp_req_id,
            PendingOp::ReleaseTicket { steam_id: comp_sid },
            rel_cmd,
        ))
    } else if let Some(res) = mirror_r
        .lock()
        .ok()
        .and_then(|mut m| build_late_acquire_game_release_cmd(val, &mut m, fallback_rev))
    {
        Some(res)
    } else if let Some((comp_req_id, disc_cmd)) = mirror_r
        .lock()
        .ok()
        .and_then(|mut m| build_late_connect_disconnect_cmd(val, &mut m))
    {
        Some((comp_req_id, PendingOp::Generic, disc_cmd))
    } else {
        None
    };
    if let Some((comp_req_id, comp_op, comp_cmd)) = compensatory {
        if !comp_req_id.is_empty() {
            if let Ok(mut map) = pending_r.lock() {
                map.insert(
                    comp_req_id.clone(),
                    PendingRpc {
                        tx: None,
                        op: comp_op,
                    },
                );
            }
        }
        let stdin_c = Arc::clone(stdin_late);
        let pending_c = Arc::clone(pending_r);
        runtime.spawn(async move {
            let line = format!("{comp_cmd}\n");
            let mut guard = stdin_c.lock().await;
            let write_ok = if let Some(ref mut s) = *guard {
                s.write_all(line.as_bytes()).await.is_ok() && s.flush().await.is_ok()
            } else {
                false
            };
            if !write_ok && !comp_req_id.is_empty() {
                if let Ok(mut map) = pending_c.lock() {
                    map.remove(&comp_req_id);
                }
            }
        });
    }
}

/// Builds a generation+takeoverSeq-scoped compensatory `disconnect` command when an unmatched
/// or undelivered late `op == "connect"` reply arrives for a newly created (`reused == false`)
/// orphaned generation OR a cancelled reused retry (`reused == true`) whose generation is still
/// tracked in `orphaned_connect_generations` (never adopted by any live caller).
fn build_late_connect_disconnect_cmd(
    val: &Value,
    mirror: &mut MirrorState,
) -> Option<(String, Value)> {
    let op = non_empty_str(val.get("op"));
    let is_connect = match op.as_deref() {
        Some("connect") => true,
        Some(_) => false,
        None => {
            val.get("reused").is_some()
                && non_empty_str(val.get("sessionGeneration")).is_some()
                && val.get("lease").is_none()
        }
    };
    if !is_connect {
        return None;
    }
    let sid = non_empty_str(val.get("steamId"))?;
    let gen_id = non_empty_str(val.get("sessionGeneration"))?;
    let reused = val.get("reused").and_then(Value::as_bool).unwrap_or(false);
    let takeover_seq = val
        .get("takeoverSeq")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if mirror.find_closed_generation(&sid, &gen_id).is_some() {
        mirror
            .orphaned_connect_generations
            .remove(&(sid, gen_id));
        return None;
    }
    if mirror
        .sessions
        .get(&sid)
        .is_some_and(|e| e.snapshot.connected && e.snapshot.session_generation == gen_id)
    {
        mirror
            .orphaned_connect_generations
            .remove(&(sid, gen_id));
        return None;
    }
    let key = (sid.clone(), gen_id.clone());
    let effective_seq = if !reused {
        if mirror.orphaned_connect_generations.len() > 1024
            && !mirror.orphaned_connect_generations.contains_key(&key)
        {
            mirror.orphaned_connect_generations.clear();
        }
        let entry = mirror
            .orphaned_connect_generations
            .entry(key)
            .or_insert(takeover_seq);
        if takeover_seq > *entry {
            *entry = takeover_seq;
        }
        *entry
    } else {
        // Never tear down a reused healthy session owned by another live caller; ONLY reclaim
        // when this generation is still tracked as orphaned (initial fresh connect was never adopted).
        let tracked_seq = mirror.orphaned_connect_generations.get_mut(&key)?;
        if takeover_seq > *tracked_seq {
            *tracked_seq = takeover_seq;
        }
        *tracked_seq
    };
    let req_id = Uuid::new_v4().to_string();
    let cmd = json!({
        "request": req_id,
        "op": "disconnect",
        "clientId": "steam-core",
        "steamId": sid,
        "sessionGeneration": gen_id,
        "expectedTakeoverSeq": effective_seq,
    });
    Some((req_id, cmd))
}

fn apply_rpc_success_to_mirror(mirror: &mut MirrorState, op: &PendingOp, resp: &Value) {
    let active_ticket_count = resp
        .get("activeTicketCount")
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let resp_gen = resp.get("sessionGeneration").and_then(Value::as_str);
    match op {
        PendingOp::Generic => {}
        PendingOp::Connect { steam_id, route } => {
            let gen_id = resp_gen.unwrap_or("");
            let reused = resp.get("reused").and_then(Value::as_bool).unwrap_or(false);
            let active = parse_active_apps(resp);
            mirror.apply_connect_ack(steam_id, route, gen_id, reused, active, active_ticket_count);
        }
        PendingOp::AcquireGame {
            steam_id,
            client_id,
            app_id,
        } => {
            let gen_key = resp_gen.unwrap_or("").to_string();
            if gen_key.is_empty() {
                mirror.orphaned_game_leases.retain(|(sid, _, cid, app), _| {
                    !(sid == steam_id && cid == client_id && app == app_id)
                });
            } else {
                mirror.orphaned_game_leases.remove(&(
                    steam_id.clone(),
                    gen_key,
                    client_id.clone(),
                    *app_id,
                ));
            }
            mirror.apply_presence_update(
                steam_id,
                resp_gen,
                parse_active_apps(resp),
                active_ticket_count,
                true,
            );
        }
        PendingOp::ReleaseGame {
            steam_id,
            client_id,
            app_id,
            expected_lease_seq,
        } => {
            let released = resp.get("released").and_then(Value::as_bool);
            match expected_lease_seq {
                None => {
                    let gen_key = resp_gen.unwrap_or("").to_string();
                    if gen_key.is_empty() {
                        mirror.orphaned_game_leases.retain(|(sid, _, cid, app), _| {
                            !(sid == steam_id && cid == client_id && app == app_id)
                        });
                    } else {
                        mirror.orphaned_game_leases.remove(&(
                            steam_id.clone(),
                            gen_key,
                            client_id.clone(),
                            *app_id,
                        ));
                    }
                }
                Some(exp_seq) if released == Some(true) => {
                    let gen_key = resp_gen.unwrap_or("").to_string();
                    let key = (steam_id.clone(), gen_key, client_id.clone(), *app_id);
                    if mirror
                        .orphaned_game_leases
                        .get(&key)
                        .is_some_and(|&tracked| tracked <= *exp_seq)
                    {
                        mirror.orphaned_game_leases.remove(&key);
                    }
                }
                Some(_) => {}
            }
            mirror.apply_presence_update(
                steam_id,
                resp_gen,
                parse_active_apps(resp),
                active_ticket_count,
                false,
            );
        }
        PendingOp::AcquireTicket { steam_id } => {
            mirror.apply_ticket_acquired(
                steam_id,
                resp_gen,
                parse_active_apps(resp),
                active_ticket_count,
            );
        }
        PendingOp::ReleaseTicket { steam_id } => {
            let already_released = resp
                .get("alreadyReleased")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            mirror.apply_ticket_released(steam_id, resp_gen, already_released, active_ticket_count);
        }
        PendingOp::ReleaseClientAll => {
            if let Some(updated) = resp.get("updatedSessions").and_then(Value::as_array) {
                mirror.apply_client_released(updated);
            }
        }
    }
}

fn parse_active_apps(val: &Value) -> Vec<u32> {
    val.get("activeAppIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_u64().map(|n| n as u32))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_ipc::{APP_ID_A3, IDENTITY_A3};

    #[tokio::test]
    async fn hot_register_conflict_reject_and_owner_scoped_ticket_release() {
        let broker = SharedSteamBroker::synthetic();
        let sid = "76561198000000001";

        let a3 = broker
            .acquire_game("worker-a3-g1", sid, APP_ID_A3, IDENTITY_A3, 1)
            .await
            .unwrap();
        assert_eq!(a3.active_app_ids, vec![APP_ID_A3]);

        // Unregistered future game A4 rejected fail-closed
        assert!(broker
            .acquire_game("worker-a4-g2", sid, 9_001_234, "a4-srv", 1)
            .await
            .is_err());

        // Hot-register A4 + verify conflicting identity override is rejected
        broker
            .register_game("worker-a4-g2", 9_001_234, "a4-srv")
            .await
            .unwrap();
        assert!(matches!(
            broker
                .register_game("evil-g3", 9_001_234, "evil-override")
                .await,
            Err(BrokerError::ConflictingGameIdentity(9_001_234))
        ));

        // Ticket lease owned by worker-a4-g2 CANNOT be released by worker-a3-g1
        let tkt = broker
            .acquire_ticket("worker-a4-g2", sid, 9_001_234, "a4-srv", false, 1)
            .await
            .unwrap();
        assert!(matches!(
            broker
                .release_ticket("worker-a3-g1", sid, &tkt.lease, 1)
                .await,
            Err(BrokerError::UnknownLease(_))
        ));
        broker
            .release_ticket("worker-a4-g2", sid, &tkt.lease, 1)
            .await
            .unwrap();

        // Unplug A4 -> release client + unregister game -> A3 untouched!
        broker.release_client("worker-a4-g2").await.unwrap();
        broker
            .unregister_game("worker-a4-g2", 9_001_234)
            .await
            .unwrap();
        let snaps = broker.snapshot_sessions();
        assert_eq!(snaps[0].session_generation, a3.session_generation);
        assert_eq!(snaps[0].cm_connect_count, 1);
        assert_eq!(snaps[0].active_app_ids, vec![APP_ID_A3]);
        assert!(broker
            .acquire_game("worker-a4-g2", sid, 9_001_234, "a4-srv", 1)
            .await
            .is_err());
    }

    #[test]
    fn structured_remote_failure_preserves_diagnostic_fields_and_display() {
        let raw = json!({
            "ok": false,
            "stage": "connect",
            "result": 6,
            "resultName": "LoggedInElsewhere",
            "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-hk-01",
            "sessionGeneration": "gen-abc-1",
            "userInitiated": false,
            "loggedOffResult": 6,
            "errorKind": "SessionDisconnectedException",
            "causeKind": "WebSocketException",
            "reason": "logged-off:LoggedInElsewhere"
        });
        let err = parse_remote_failure(&raw);
        match &err {
            BrokerError::RemoteFailure {
                stage,
                result,
                name,
                endpoint,
                proxy_fingerprint,
                session_generation,
                user_initiated,
                logged_off_result,
                error_kind,
                cause_kind,
                reason,
            } => {
                assert_eq!(stage, "connect");
                assert_eq!(*result, 6);
                assert_eq!(name, "LoggedInElsewhere");
                assert_eq!(endpoint.as_deref(), Some("ext1-hkg1.steamserver.net:443"));
                assert_eq!(proxy_fingerprint.as_deref(), Some("fp-hk-01"));
                assert_eq!(session_generation.as_deref(), Some("gen-abc-1"));
                assert_eq!(*user_initiated, Some(false));
                assert_eq!(*logged_off_result, Some(6));
                assert_eq!(error_kind.as_deref(), Some("SessionDisconnectedException"));
                assert_eq!(cause_kind.as_deref(), Some("WebSocketException"));
                assert_eq!(reason.as_deref(), Some("logged-off:LoggedInElsewhere"));
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
        let msg = err.to_string();
        assert!(msg.contains("stage=connect"));
        assert!(msg.contains("result=6"));
        assert!(msg.contains("endpoint=ext1-hkg1.steamserver.net:443"));
        assert!(msg.contains("proxyFingerprint=fp-hk-01"));
        assert!(msg.contains("sessionGeneration=gen-abc-1"));
        assert!(msg.contains("userInitiated=false"));
        assert!(msg.contains("loggedOffResult=6"));
        assert!(msg.contains("errorKind=SessionDisconnectedException"));
        assert!(msg.contains("causeKind=WebSocketException"));
        assert!(msg.contains("reason=logged-off:LoggedInElsewhere"));
    }

    #[test]
    fn mirror_state_generation_ordered_connect_close_prevents_late_ack_resurrection() {
        let mut mirror = MirrorState::default();
        let sid = "76561198000000010";
        let route1 = RouteMatchKey::from_connect_args(
            "acct1",
            "ext1-hkg1.steamserver.net:443",
            Some(&json!({ "revision": 2, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:50001/" } })),
            Some("fp-a"),
        );

        // Close event arrives BEFORE connect ACK for gen-1
        let close_ev = json!({
            "kind": "session-state",
            "steamId": sid,
            "sessionGeneration": "gen-1",
            "state": "closed",
            "stage": "connected",
            "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-a",
            "userInitiated": false,
            "loggedOffResult": 6,
            "errorKind": "SessionDisconnectedException",
            "reason": "logged-off:LoggedInElsewhere",
            "wasAuthenticated": true
        });
        let diag = CloseDiagnostics::from_session_state_event(&close_ev);
        let broadcast_ev = mirror
            .apply_session_closed(sid, Some("gen-1"), diag, Some(true))
            .expect("must emit disconnect event");
        assert_eq!(broadcast_ev.steam_id, sid);
        assert_eq!(broadcast_ev.session_generation, "gen-1");
        assert_eq!(broadcast_ev.proxy_fingerprint.as_deref(), Some("fp-a"));
        assert_eq!(broadcast_ev.reason, "logged-off:LoggedInElsewhere");
        assert_eq!(broadcast_ev.logged_off_result, Some(6));

        // Now late connect ACK for gen-1 arrives: MUST NOT flip connected back to true!
        let open = mirror.apply_connect_ack(sid, &route1, "gen-1", false, vec![APP_ID_A3], Some(1));
        assert!(!open, "late ACK for already-closed generation must stay closed");
        let snap = mirror.snapshots().into_iter().next().unwrap();
        assert!(!snap.connected);
        assert_eq!(snap.session_generation, "gen-1");
        assert!(snap.active_app_ids.is_empty());
        assert_eq!(snap.active_ticket_count, 0);
        assert_eq!(snap.last_close_reason.as_deref(), Some("logged-off:LoggedInElsewhere"));
        assert_eq!(snap.last_logged_off_result, Some(6));

        // New generation gen-2 connects cleanly
        let open2 = mirror.apply_connect_ack(sid, &route1, "gen-2", false, vec![], Some(0));
        assert!(open2);
        let snap2 = mirror.snapshots().into_iter().next().unwrap();
        assert!(snap2.connected);
        assert_eq!(snap2.session_generation, "gen-2");
        assert_eq!(snap2.cm_connect_count, 2);

        // Stale close event for gen-1 MUST NOT clobber gen-2!
        let stale_diag = CloseDiagnostics {
            reason: "disconnected:remote_or_transport".into(),
            stage: Some("connected".into()),
            endpoint: Some("ext1-hkg1.steamserver.net:443".into()),
            proxy_fingerprint: Some("fp-a".into()),
            user_initiated: Some(false),
            logged_off_result: None,
            error_kind: Some("SessionDisconnectedException".into()),
            cause_kind: None,
        };
        assert!(
            mirror
                .apply_session_closed(sid, Some("gen-1"), stale_diag, Some(true))
                .is_none(),
            "stale close for superseded generation must not broadcast or close gen-2"
        );
        let snap3 = mirror.snapshots().into_iter().next().unwrap();
        assert!(snap3.connected);
        assert_eq!(snap3.session_generation, "gen-2");
    }

    #[tokio::test]
    async fn route_change_prevents_session_reuse_in_mirror_and_synthetic() {
        let sid = "76561198000000011";
        let net_v1 = json!({ "revision": 1, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:51001/" } });
        let net_v2_rev = json!({ "revision": 2, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:51001/" } });
        let net_v1_uri = json!({ "revision": 1, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:51002/" } });

        // 1. Live MirrorState fast-path reuse check
        let mut mirror = MirrorState::default();
        let r_base = RouteMatchKey::from_connect_args(
            "acct1",
            "ext1-hkg1.steamserver.net:443",
            Some(&net_v1),
            Some("fp-1"),
        );
        assert!(mirror.apply_connect_ack(sid, &r_base, "gen-a", false, vec![], Some(0)));
        assert_eq!(mirror.try_reuse_fast_path(sid, &r_base).as_deref(), Some("gen-a"));

        // Changing revision, endpoint, route_fp, or proxy URI MUST block fast-path reuse
        let r_diff_rev = RouteMatchKey::from_connect_args(
            "acct1",
            "ext1-hkg1.steamserver.net:443",
            Some(&net_v2_rev),
            Some("fp-1"),
        );
        let r_diff_ep = RouteMatchKey::from_connect_args(
            "acct1",
            "cmp2-sgp1.steamserver.net:443",
            Some(&net_v1),
            Some("fp-1"),
        );
        let r_diff_fp = RouteMatchKey::from_connect_args(
            "acct1",
            "ext1-hkg1.steamserver.net:443",
            Some(&net_v1),
            Some("fp-2"),
        );
        let r_diff_uri = RouteMatchKey::from_connect_args(
            "acct1",
            "ext1-hkg1.steamserver.net:443",
            Some(&net_v1_uri),
            Some("fp-1"),
        );
        assert!(mirror.try_reuse_fast_path(sid, &r_diff_rev).is_none());
        assert!(mirror.try_reuse_fast_path(sid, &r_diff_ep).is_none());
        assert!(mirror.try_reuse_fast_path(sid, &r_diff_fp).is_none());
        assert!(mirror.try_reuse_fast_path(sid, &r_diff_uri).is_none());

        // 2. SharedSteamBroker::connect_live_with_route (synthetic)
        let broker = SharedSteamBroker::synthetic();
        let (g1, reused1) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "ext1-hkg1.steamserver.net:443",
                Some(net_v1.clone()),
                Some("fp-1"),
            )
            .await
            .unwrap();
        assert!(!reused1);

        // Identical route reuses session
        let (g1_again, reused2) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "ext1-hkg1.steamserver.net:443",
                Some(net_v1.clone()),
                Some("fp-1"),
            )
            .await
            .unwrap();
        assert!(reused2);
        assert_eq!(g1_again, g1);

        // Route fingerprint change forces new session generation
        let (g2, reused3) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "ext1-hkg1.steamserver.net:443",
                Some(net_v1.clone()),
                Some("fp-2"),
            )
            .await
            .unwrap();
        assert!(!reused3);
        assert_ne!(g2, g1);

        // Endpoint change forces new session generation
        let (g3, reused4) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "cmp2-sgp1.steamserver.net:443",
                Some(net_v1.clone()),
                Some("fp-2"),
            )
            .await
            .unwrap();
        assert!(!reused4);
        assert_ne!(g3, g2);

        // Revision change forces new session generation
        let (g4, reused5) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "cmp2-sgp1.steamserver.net:443",
                Some(net_v2_rev),
                Some("fp-2"),
            )
            .await
            .unwrap();
        assert!(!reused5);
        assert_ne!(g4, g3);

        let snap = broker.snapshot_sessions().into_iter().next().unwrap();
        assert_eq!(snap.cm_connect_count, 4);
        assert_eq!(snap.cm_reuse_count, 1);
        assert_eq!(snap.network_revision, 2);
        assert_eq!(snap.endpoint.as_deref(), Some("cmp2-sgp1.steamserver.net:443"));
        assert_eq!(snap.route_fingerprint.as_deref(), Some("fp-2"));
    }

    #[tokio::test]
    async fn revision_drifted_and_idempotent_ticket_release_with_disconnect_broadcast() {
        let broker = SharedSteamBroker::synthetic();
        let mut rx = broker.subscribe_disconnects();
        let sid = "76561198000000012";

        let (g1, _) = broker
            .connect_live_with_route(
                sid,
                "acct1",
                "tok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 5, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:52001/" } })),
                Some("fp-5"),
            )
            .await
            .unwrap();

        let t1 = broker
            .acquire_ticket("worker-a3-g1", sid, APP_ID_A3, IDENTITY_A3, false, 5)
            .await
            .unwrap();
        let t2 = broker
            .acquire_ticket("worker-a3-g1", sid, APP_ID_A3, IDENTITY_A3, false, 5)
            .await
            .unwrap();

        // Cross-owner release MUST fail even with matching revision
        assert!(matches!(
            broker.release_ticket("worker-other", sid, &t1.lease, 5).await,
            Err(BrokerError::UnknownLease(_))
        ));

        // Owner release with DRIFTED revision (0 instead of 5) MUST succeed
        broker
            .release_ticket("worker-a3-g1", sid, &t1.lease, 0)
            .await
            .unwrap();
        // Repeat owner release MUST succeed idempotently without disturbing t2
        broker
            .release_ticket("worker-a3-g1", sid, &t1.lease, 99)
            .await
            .unwrap();
        assert_eq!(broker.snapshot_sessions()[0].active_ticket_count, 1);

        // Cross-owner release AFTER t1 was already released MUST STILL fail
        assert!(matches!(
            broker.release_ticket("worker-other", sid, &t1.lease, 5).await,
            Err(BrokerError::UnknownLease(_))
        ));

        // Disconnect broadcasts BrokerDisconnectEvent and closes t2's generation
        assert!(broker.simulate_disconnect(sid, "disconnected:remote_or_transport"));
        let ev = rx.try_recv().expect("must receive disconnect event");
        assert_eq!(ev.steam_id, sid);
        assert_eq!(ev.session_generation, g1);
        assert_eq!(ev.reason, "disconnected:remote_or_transport");

        // Owner release of t2 after session closed MUST succeed idempotently
        broker
            .release_ticket("worker-a3-g1", sid, &t2.lease, 0)
            .await
            .unwrap();
        // Cross-owner release of t2 after session closed MUST STILL fail
        assert!(matches!(
            broker.release_ticket("worker-other", sid, &t2.lease, 0).await,
            Err(BrokerError::UnknownLease(_))
        ));
    }

    #[test]
    fn late_ticket_compensatory_release_preserves_owner_generation_and_revision() {
        let late_resp = json!({
            "request": "11111111-1111-1111-1111-111111111111",
            "op": "ticket",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-1",
            "sessionGeneration": "gen-9",
            "networkRevision": 4,
            "data": "dGlja2V0LWRhdGE="
        });
        let cmd = build_late_ticket_release_cmd(&late_resp, 0).expect("must build release cmd");
        assert_eq!(cmd["op"], "release");
        assert_eq!(cmd["clientId"], "worker-a3-g1");
        assert_eq!(cmd["steamId"], "76561198000000012");
        assert_eq!(cmd["lease"], "lease-late-1");
        assert_eq!(cmd["sessionGeneration"], "gen-9");
        assert_eq!(cmd["networkRevision"], 4);
        assert!(!cmd["request"].as_str().unwrap_or("").is_empty());

        // Release replies (`op == "release"` or `alreadyReleased` or missing `data`) MUST NOT trigger release!
        let release_reply = json!({
            "request": "22222222-2222-2222-2222-222222222222",
            "op": "release",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-1",
            "alreadyReleased": false,
            "reason": "released",
            "sessionGeneration": "gen-9"
        });
        assert!(build_late_ticket_release_cmd(&release_reply, 4).is_none());
        let already_rel_reply = json!({
            "request": "33333333-3333-3333-3333-333333333333",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-1",
            "alreadyReleased": true,
            "reason": "already_released",
            "sessionGeneration": "gen-9"
        });
        assert!(build_late_ticket_release_cmd(&already_rel_reply, 4).is_none());

        // Also check mirror idempotent release doesn't double-decrement active_ticket_count
        let mut mirror = MirrorState::default();
        let route = RouteMatchKey::from_connect_args("acct1", "ext1-hkg1.steamserver.net:443", None, None);
        mirror.apply_connect_ack("76561198000000012", &route, "gen-9", false, vec![], Some(2));
        mirror.apply_ticket_released("76561198000000012", Some("gen-9"), false, None);
        assert_eq!(mirror.snapshots()[0].active_ticket_count, 1);
        mirror.apply_ticket_released("76561198000000012", Some("gen-9"), true, None);
        assert_eq!(mirror.snapshots()[0].active_ticket_count, 1);
    }

    #[tokio::test]
    async fn late_ticket_release_does_not_self_loop_on_released_and_already_released_replies() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let _handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            allowed_mirror,
            disconnect_tx,
            process_epoch,
        )
        .await
        .unwrap();

        let mut stdin_lines = BufReader::new(server_stdin).lines();

        // 1. Feed an unmatched late ticket issuance reply -> MUST emit exactly ONE release command.
        let late_ticket = json!({
            "request": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "op": "ticket",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-loop-test",
            "sessionGeneration": "gen-loop-1",
            "networkRevision": 5,
            "data": "YmFzZTY0dGlja2V0"
        });
        server_stdout
            .write_all(format!("{late_ticket}\n").as_bytes())
            .await
            .unwrap();

        let first_cmd_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .expect("expected compensatory release write")
            .unwrap()
            .expect("stdin open");
        let first_cmd: Value = serde_json::from_str(&first_cmd_line).unwrap();
        assert_eq!(first_cmd["op"], "release");
        assert_eq!(first_cmd["lease"], "lease-late-loop-test");
        assert_eq!(first_cmd["clientId"], "worker-a3-g1");
        let comp_req_id = first_cmd["request"].as_str().unwrap().to_string();

        // 2. Feed back BOTH the tracked `released` reply AND an unmatched `alreadyReleased` reply
        //    (both with and without `op: "release"`). Reader MUST produce ZERO additional writes!
        let released_reply = json!({
            "request": comp_req_id,
            "op": "release",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-loop-test",
            "alreadyReleased": false,
            "reason": "released",
            "sessionGeneration": "gen-loop-1",
            "activeTicketCount": 0
        });
        let already_released_with_op = json!({
            "request": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            "op": "release",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-loop-test",
            "alreadyReleased": true,
            "reason": "already_released",
            "sessionGeneration": "gen-loop-1",
            "activeTicketCount": 0
        });
        let already_released_no_op = json!({
            "request": "cccccccc-cccc-cccc-cccc-cccccccccccc",
            "ok": true,
            "steamId": "76561198000000012",
            "clientId": "worker-a3-g1",
            "lease": "lease-late-loop-test",
            "alreadyReleased": true,
            "reason": "already_released",
            "sessionGeneration": "gen-loop-1",
            "activeTicketCount": 0
        });
        for reply in [&released_reply, &already_released_with_op, &already_released_no_op] {
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }

        let extra = tokio::time::timeout(Duration::from_millis(250), stdin_lines.next_line()).await;
        assert!(
            extra.is_err(),
            "release and alreadyReleased replies MUST produce 0 additional writes, got: {extra:?}"
        );
    }

    #[tokio::test]
    async fn late_connect_success_issues_tracked_generation_scoped_disconnect_and_ignores_reused() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let _handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            allowed_mirror,
            disconnect_tx,
            process_epoch,
        )
        .await
        .unwrap();
        let mut stdin_lines = BufReader::new(server_stdin).lines();

        // 1. Late unmatched fresh connect (`reused == false`) -> MUST emit 1 generation-scoped disconnect.
        let late_connect = json!({
            "request": "dddddddd-dddd-dddd-dddd-dddddddddddd",
            "op": "connect",
            "ok": true,
            "reused": false,
            "steamId": "76561198000000019",
            "sessionGeneration": "gen-orphan-1",
            "networkRevision": 2,
            "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-19"
        });
        server_stdout
            .write_all(format!("{late_connect}\n").as_bytes())
            .await
            .unwrap();

        let disc_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .expect("expected compensatory disconnect write")
            .unwrap()
            .expect("stdin open");
        let disc_cmd: Value = serde_json::from_str(&disc_line).unwrap();
        assert_eq!(disc_cmd["op"], "disconnect");
        assert_eq!(disc_cmd["steamId"], "76561198000000019");
        assert_eq!(disc_cmd["sessionGeneration"], "gen-orphan-1");

        // Feed disconnect reply + late reused connect reply -> MUST produce 0 additional writes!
        let disc_reply = json!({
            "request": disc_cmd["request"],
            "op": "disconnect",
            "steamId": "76561198000000019",
            "ok": true
        });
        let late_reused = json!({
            "request": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
            "op": "connect",
            "ok": true,
            "reused": true,
            "steamId": "76561198000000019",
            "sessionGeneration": "gen-healthy-2",
            "networkRevision": 2
        });
        for reply in [&disc_reply, &late_reused] {
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
        let extra = tokio::time::timeout(Duration::from_millis(250), stdin_lines.next_line()).await;
        assert!(extra.is_err(), "no extra disconnect expected: {extra:?}");
    }

    #[tokio::test]
    async fn synthetic_fetch_web_access_token_validates_connected_account_and_revision() {
        let broker = SharedSteamBroker::synthetic();
        let sid = "76561198000000077";

        // Disconnected session MUST be rejected fail-closed without connecting
        assert!(matches!(
            broker.fetch_web_access_token(sid, "acct77", 2).await,
            Err(BrokerError::RemoteFailure { ref name, .. }) if name == "SESSION_NOT_CONNECTED"
        ));
        assert!(broker.snapshot_sessions().is_empty());

        let (gen_id, reused) = broker
            .connect_live_with_route(
                sid,
                "acct77",
                "rtok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 2, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:53001/" } })),
                Some("fp-77"),
            )
            .await
            .unwrap();
        assert!(!reused);

        // Wrong account or revision MUST be rejected
        assert!(matches!(
            broker.fetch_web_access_token(sid, "wrong_acct", 2).await,
            Err(BrokerError::RemoteFailure { ref name, .. }) if name == "SESSION_ACCOUNT_MISMATCH"
        ));
        assert!(matches!(
            broker.fetch_web_access_token(sid, "acct77", 1).await,
            Err(BrokerError::RemoteFailure { ref name, .. }) if name == "SESSION_REVISION_MISMATCH"
        ));

        // Exact match returns web access token without bumping cm_connect_count
        let token = broker
            .fetch_web_access_token(sid, "acct77", 2)
            .await
            .unwrap();
        assert!(token.contains(&gen_id));
        assert_eq!(broker.snapshot_sessions()[0].cm_connect_count, 1);

        // After disconnect, fetch_web_access_token fails closed without reconnecting
        assert!(broker.simulate_disconnect(sid, "network_drop"));
        assert!(matches!(
            broker.fetch_web_access_token(sid, "acct77", 2).await,
            Err(BrokerError::RemoteFailure { ref name, .. }) if name == "SESSION_NOT_CONNECTED"
        ));
        assert_eq!(broker.snapshot_sessions()[0].cm_connect_count, 1);
    }

    #[tokio::test]
    async fn live_protocol_web_token_eof_disconnect_broadcast_and_respawn_reregisters_games() {
        use std::sync::atomic::AtomicUsize;

        let sid = "76561198000000088";
        let spawn_count = Arc::new(AtomicUsize::new(0));
        let recorded_ops: Arc<Mutex<Vec<(usize, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let kill_tx_slot: Arc<Mutex<Option<oneshot::Sender<()>>>> = Arc::new(Mutex::new(None));

        let spawn_mock_handle = {
            let spawn_count = Arc::clone(&spawn_count);
            let recorded_ops = Arc::clone(&recorded_ops);
            let kill_tx_slot = Arc::clone(&kill_tx_slot);
            move |mirror: Arc<Mutex<MirrorState>>,
                  allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
                  disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
                  process_epoch: Arc<AtomicU64>| {
                let spawn_count = Arc::clone(&spawn_count);
                let recorded_ops = Arc::clone(&recorded_ops);
                let kill_tx_slot = Arc::clone(&kill_tx_slot);
                async move {
                    let instance_idx = spawn_count.fetch_add(1, Ordering::SeqCst) + 1;
                    let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
                    let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
                    let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
                    *kill_tx_slot.lock().unwrap() = Some(kill_tx);

                    let ops_log = Arc::clone(&recorded_ops);
                    tokio::spawn(async move {
                        let ready = json!({
                            "kind": "steam-hub-broker-ready-v1",
                            "allowedGames": [
                                { "AppId": APP_ID_A3, "Identity": IDENTITY_A3 }
                            ]
                        });
                        let _ = server_stdout
                            .write_all(format!("{ready}\n").as_bytes())
                            .await;
                        let mut lines = BufReader::new(server_stdin).lines();
                        let mut allowed: BTreeMap<u32, String> =
                            BTreeMap::from([(APP_ID_A3, IDENTITY_A3.to_string())]);
                        loop {
                            let line_opt = tokio::select! {
                                _ = &mut kill_rx => break,
                                res = lines.next_line() => match res {
                                    Ok(l) => l,
                                    Err(_) => break,
                                }
                            };
                            let Some(line) = line_opt else {
                                break;
                            };
                            let Ok(req) = serde_json::from_str::<Value>(&line) else {
                                continue;
                            };
                            ops_log.lock().unwrap().push((instance_idx, req.clone()));
                            let req_id = req["request"].as_str().unwrap_or("");
                            let op = req["op"].as_str().unwrap_or("");
                            let resp = match op {
                                "register-game" => {
                                    let aid = req["appId"].as_u64().unwrap_or(0) as u32;
                                    let ident = req["identity"].as_str().unwrap_or("").to_string();
                                    allowed.insert(aid, ident);
                                    let arr: Vec<Value> = allowed
                                        .iter()
                                        .map(|(k, v)| json!({ "AppId": k, "Identity": v }))
                                        .collect();
                                    json!({ "request": req_id, "ok": true, "allowedGames": arr })
                                }
                                "connect" => json!({
                                    "request": req_id,
                                    "ok": true,
                                    "reused": false,
                                    "sessionGeneration": format!("gen-inst-{instance_idx}"),
                                    "networkRevision": req.pointer("/network/revision").and_then(Value::as_i64).unwrap_or(0),
                                    "activeAppIds": [],
                                    "activeTicketCount": 0
                                }),
                                "web" => json!({
                                    "request": req_id,
                                    "ok": true,
                                    "account": req["account"],
                                    "sessionGeneration": req["sessionGeneration"],
                                    "networkRevision": req["networkRevision"],
                                    "accessToken": format!("web_tok_inst_{instance_idx}")
                                }),
                                _ => json!({ "request": req_id, "ok": false, "stage": op, "result": 0, "resultName": "UNEXPECTED_OP" }),
                            };
                            let _ = server_stdout
                                .write_all(format!("{resp}\n").as_bytes())
                                .await;
                        }
                        // Dropping server_stdout closes stdout -> triggers broker EOF.
                    });

                    SharedSteamBroker::attach_live_streams(
                        None,
                        None,
                        Box::new(client_stdin),
                        client_stdout,
                        mirror,
                        allowed_mirror,
                        disconnect_tx,
                        process_epoch,
                    )
                    .await
                }
            }
        };

        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let process_epoch = Arc::new(AtomicU64::new(1));
        let (disconnect_tx, mut disconnect_rx) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let first_handle = spawn_mock_handle(
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();

        let respawn_hook: TestRespawnHook = Arc::new(move |m, a, dtx, ep| {
            Box::pin(spawn_mock_handle(m, a, dtx, ep))
        });
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: Some(respawn_hook),
                current: RwLock::new(first_handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror,
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };

        assert_eq!(broker.process_epoch(), 1);
        assert!(!broker.is_eof());
        assert!(!broker.respawn_if_eof().await.unwrap());

        // Hot-register a custom game and connect a session
        broker
            .register_game("worker-custom-1", 9_001_555, "custom-srv")
            .await
            .unwrap();
        assert_eq!(
            broker.registered_games().get(&9_001_555).map(String::as_str),
            Some("custom-srv")
        );

        let (gen1, reused1) = broker
            .connect_live_with_route(
                sid,
                "acct88",
                "refresh_tok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 3, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54001/" } })),
                Some("fp-88"),
            )
            .await
            .unwrap();
        assert_eq!(gen1, "gen-inst-1");
        assert!(!reused1);

        // Fetch web access token on active CM session -> must send op="web" with active sessionGeneration
        let tok = broker
            .fetch_web_access_token(sid, "acct88", 3)
            .await
            .unwrap();
        assert_eq!(tok, "web_tok_inst_1");

        // Verify exact wire payload of op="web" and NO extra "connect" op was emitted
        {
            let ops = recorded_ops.lock().unwrap();
            let web_ops: Vec<&Value> = ops
                .iter()
                .filter(|(inst, v)| *inst == 1 && v["op"] == "web")
                .map(|(_, v)| v)
                .collect();
            assert_eq!(web_ops.len(), 1);
            assert_eq!(web_ops[0]["steamId"], sid);
            assert_eq!(web_ops[0]["account"], "acct88");
            assert_eq!(web_ops[0]["sessionGeneration"], "gen-inst-1");
            assert_eq!(web_ops[0]["networkRevision"], 3);
            let connect_count = ops
                .iter()
                .filter(|(inst, v)| *inst == 1 && v["op"] == "connect")
                .count();
            assert_eq!(connect_count, 1, "fetch_web_access_token must never spawn a duplicate connect");
        }

        // Simulate broker crash / stdout EOF
        if let Some(tx) = kill_tx_slot.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let eof_ev = tokio::time::timeout(std::time::Duration::from_secs(2), disconnect_rx.recv())
            .await
            .expect("timed out waiting for broker_eof disconnect event")
            .expect("disconnect channel closed");
        assert_eq!(eof_ev.steam_id, sid);
        assert_eq!(eof_ev.session_generation, "gen-inst-1");
        assert_eq!(eof_ev.reason, "broker_eof");
        assert_eq!(eof_ev.stage.as_deref(), Some("eof"));

        // Wait briefly for eof_r.store(true) immediately following broadcast
        for _ in 0..50 {
            if broker.is_eof() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(broker.is_eof(), "broker must report is_eof()==true after stdout closes");
        assert_eq!(
            broker.process_epoch(),
            2,
            "process_epoch must advance on broker EOF"
        );
        assert_eq!(eof_ev.proxy_fingerprint.as_deref(), Some("fp-88"));
        let snap = broker.snapshot_sessions().into_iter().next().unwrap();
        assert!(!snap.connected);
        assert_eq!(snap.last_close_reason.as_deref(), Some("broker_eof"));

        // Calls while EOF fail fast
        assert!(matches!(
            broker.fetch_web_access_token(sid, "acct88", 3).await,
            Err(BrokerError::Io(_))
        ));

        // respawn_if_eof() spawns instance 2 AND re-registers game 9_001_555 automatically!
        assert!(broker.respawn_if_eof().await.unwrap());
        assert!(!broker.is_eof());
        assert!(!broker.respawn_if_eof().await.unwrap());
        assert_eq!(spawn_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            broker.registered_games().get(&9_001_555).map(String::as_str),
            Some("custom-srv"),
            "respawn_if_eof must re-register previously registered games on the fresh broker"
        );
        {
            let ops = recorded_ops.lock().unwrap();
            assert!(
                ops.iter().any(|(inst, v)| *inst == 2
                    && v["op"] == "register-game"
                    && v["appId"] == 9_001_555
                    && v["clientId"] == "worker-custom-1"),
                "instance 2 must receive replayed register-game command"
            );
        }

        // Reconnect & fetch web token on respawned broker instance 2
        let (gen2, reused2) = broker
            .connect_live_with_route(
                sid,
                "acct88",
                "refresh_tok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 3, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54001/" } })),
                Some("fp-88"),
            )
            .await
            .unwrap();
        assert_eq!(gen2, "gen-inst-2");
        assert!(!reused2);
        let tok2 = broker
            .fetch_web_access_token(sid, "acct88", 3)
            .await
            .unwrap();
        assert_eq!(tok2, "web_tok_inst_2");

        broker.shutdown().await;
    }

    #[tokio::test]
    async fn ticket_acquire_result_carries_immutable_issuing_handle_epoch_across_respawn() {
        use std::sync::atomic::AtomicUsize;

        let sid = "76561198000000091";
        let spawn_count = Arc::new(AtomicUsize::new(0));
        let kill_tx_slot: Arc<Mutex<Option<oneshot::Sender<()>>>> = Arc::new(Mutex::new(None));

        let spawn_mock_handle = {
            let spawn_count = Arc::clone(&spawn_count);
            let kill_tx_slot = Arc::clone(&kill_tx_slot);
            move |mirror: Arc<Mutex<MirrorState>>,
                  allowed_mirror: Arc<Mutex<BTreeMap<u32, String>>>,
                  disconnect_tx: broadcast::Sender<BrokerDisconnectEvent>,
                  process_epoch: Arc<AtomicU64>| {
                let spawn_count = Arc::clone(&spawn_count);
                let kill_tx_slot = Arc::clone(&kill_tx_slot);
                async move {
                    let instance_idx = spawn_count.fetch_add(1, Ordering::SeqCst) + 1;
                    let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
                    let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
                    let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
                    *kill_tx_slot.lock().unwrap() = Some(kill_tx);

                    tokio::spawn(async move {
                        let ready = json!({
                            "kind": "steam-hub-broker-ready-v1",
                            "allowedGames": [{ "AppId": APP_ID_A3, "Identity": IDENTITY_A3 }]
                        });
                        let _ = server_stdout.write_all(format!("{ready}\n").as_bytes()).await;
                        let mut lines = BufReader::new(server_stdin).lines();
                        loop {
                            let line_opt = tokio::select! {
                                _ = &mut kill_rx => break,
                                res = lines.next_line() => match res {
                                    Ok(l) => l,
                                    Err(_) => break,
                                }
                            };
                            let Some(line) = line_opt else { break };
                            let Ok(req) = serde_json::from_str::<Value>(&line) else { continue };
                            let req_id = req["request"].as_str().unwrap_or("");
                            let resp = match req["op"].as_str().unwrap_or("") {
                                "connect" => json!({
                                    "request": req_id, "op": "connect", "ok": true, "reused": false,
                                    "steamId": sid, "sessionGeneration": format!("gen-ep-{instance_idx}"),
                                    "takeoverSeq": 0, "networkRevision": 1, "activeAppIds": [], "activeTicketCount": 0
                                }),
                                "ticket" => json!({
                                    "request": req_id, "op": "ticket", "ok": true, "steamId": sid,
                                    "clientId": req["clientId"], "appId": APP_ID_A3, "identity": IDENTITY_A3,
                                    "lease": format!("lease-inst-{instance_idx}"),
                                    "sessionGeneration": format!("gen-ep-{instance_idx}"),
                                    "networkRevision": 1, "activeAppIds": [APP_ID_A3],
                                    "activeTicketCount": 1, "data": "VElDS0VU"
                                }),
                                _ => json!({ "request": req_id, "ok": true }),
                            };
                            let _ = server_stdout.write_all(format!("{resp}\n").as_bytes()).await;
                        }
                    });

                    SharedSteamBroker::attach_live_streams(
                        None,
                        None,
                        Box::new(client_stdin),
                        client_stdout,
                        mirror,
                        allowed_mirror,
                        disconnect_tx,
                        process_epoch,
                    )
                    .await
                }
            }
        };

        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let process_epoch = Arc::new(AtomicU64::new(1));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let first_handle = spawn_mock_handle(
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let respawn_hook: TestRespawnHook = Arc::new(move |m, a, dtx, ep| {
            Box::pin(spawn_mock_handle(m, a, dtx, ep))
        });
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: Some(respawn_hook),
                current: RwLock::new(first_handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror,
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };

        // Pre-sample stale epoch 1 before respawn; ticket issued on instance 1 has epoch 1.
        let pre_sampled_epoch = broker.process_epoch();
        assert_eq!(pre_sampled_epoch, 1);
        let t1 = broker
            .acquire_ticket("worker-a", sid, APP_ID_A3, IDENTITY_A3, false, 1)
            .await
            .unwrap();
        assert_eq!(t1.process_epoch, 1);
        assert_eq!(t1.lease, "lease-inst-1");

        // Kill instance 1 -> EOF advances process_epoch to 2 -> respawn binds immutable epoch 2 to handle 2.
        if let Some(tx) = kill_tx_slot.lock().unwrap().take() {
            let _ = tx.send(());
        }
        for _ in 0..50 {
            if broker.is_eof() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(broker.respawn_if_eof().await.unwrap());
        assert_eq!(broker.process_epoch(), 2);

        // Even though caller had pre_sampled_epoch == 1, TicketAcquireResult MUST report epoch 2!
        let t2 = broker
            .acquire_ticket("worker-a", sid, APP_ID_A3, IDENTITY_A3, false, 1)
            .await
            .unwrap();
        assert_eq!(t2.lease, "lease-inst-2");
        assert_eq!(t2.process_epoch, 2);
        assert_ne!(t2.process_epoch, pre_sampled_epoch);
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn deadline_bounds_stdin_lock_and_ticket_timeout_ms_and_fails_fast() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror,
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000092";

        // 1. Exhausted budget (<1s) fails fast without writing anything to stdin!
        let err_fast = broker
            .acquire_ticket_with_deadline(
                "worker-a",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                false,
                1,
                Duration::from_millis(200),
            )
            .await
            .unwrap_err();
        assert!(err_fast.to_string().contains("deadline exceeded"));
        assert!(
            tokio::time::timeout(Duration::from_millis(80), stdin_lines.next_line())
                .await
                .is_err(),
            "exhausted ticket deadline MUST NOT dispatch RPC to broker stdin"
        );

        // 2. Contended stdin lock is bounded by the RPC deadline (never hangs unbounded).
        let held_stdin = handle.stdin.lock().await;
        let start = std::time::Instant::now();
        let err_lock = broker
            .acquire_ticket_with_deadline(
                "worker-a",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                false,
                1,
                Duration::from_millis(1_100),
            )
            .await
            .unwrap_err();
        let elapsed = start.elapsed();
        assert!(
            err_lock.to_string().contains("timed out on stdin lock"),
            "expected stdin lock timeout, got: {err_lock}"
        );
        assert!(elapsed < Duration::from_secs(3), "stdin lock wait overran budget: {elapsed:?}");
        drop(held_stdin);

        // 3. Valid budget passes capped `timeoutMs <= budget` on `op == "ticket"`.
        let req_task = tokio::spawn({
            let broker = broker.clone();
            async move {
                broker
                    .acquire_ticket_with_deadline(
                        "worker-a",
                        sid,
                        APP_ID_A3,
                        IDENTITY_A3,
                        false,
                        1,
                        Duration::from_secs(5),
                    )
                    .await
            }
        });
        let line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let cmd: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(cmd["op"], "ticket");
        let tms = cmd["timeoutMs"].as_u64().expect("ticket must carry timeoutMs");
        assert!((500..=5_000).contains(&tms), "timeoutMs out of range: {tms}");
        let reply = json!({
            "request": cmd["request"], "op": "ticket", "ok": true, "steamId": sid,
            "clientId": "worker-a", "appId": APP_ID_A3, "identity": IDENTITY_A3,
            "lease": "lease-t-5s", "sessionGeneration": "gen-1", "networkRevision": 1,
            "activeAppIds": [APP_ID_A3], "activeTicketCount": 1, "data": "VElDS0VU"
        });
        server_stdout
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .unwrap();
        let res = req_task.await.unwrap().unwrap();
        assert_eq!(res.lease, "lease-t-5s");
    }

    #[tokio::test]
    async fn undelivered_tx_send_err_triggers_late_ticket_release_and_late_connect_disconnect() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000093";

        // Part A: `pending.remove` -> caller drops rx -> `tx.send` Err -> compensatory `release` fires!
        {
            let (removed_tx, removed_rx) = oneshot::channel::<()>();
            let (resume_tx, resume_rx) = oneshot::channel::<()>();
            *handle.test_after_pending_remove_barrier.lock().unwrap() =
                Some((removed_tx, resume_rx));

            let caller = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_ticket("worker-drop", sid, APP_ID_A3, IDENTITY_A3, false, 1)
                        .await
                }
            });

            let req_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            let ticket_reply = json!({
                "request": req_val["request"], "op": "ticket", "ok": true, "steamId": sid,
                "clientId": "worker-drop", "appId": APP_ID_A3, "identity": IDENTITY_A3,
                "lease": "lease-undelivered-1", "sessionGeneration": "gen-drop-1",
                "networkRevision": 1, "activeAppIds": [APP_ID_A3],
                "activeTicketCount": 1, "data": "VElDS0VU"
            });
            server_stdout
                .write_all(format!("{ticket_reply}\n").as_bytes())
                .await
                .unwrap();

            // Wait until reader has ALREADY removed `req_id` from `pending`!
            tokio::time::timeout(Duration::from_secs(2), removed_rx)
                .await
                .unwrap()
                .unwrap();
            // Now cancel/drop the caller so `tx.send(val)` returns `Err(undelivered_val)`!
            caller.abort();
            let _ = caller.await;
            let _ = resume_tx.send(());

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected compensatory release on tx.send Err")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release");
            assert_eq!(comp_cmd["lease"], "lease-undelivered-1");
            assert_eq!(comp_cmd["clientId"], "worker-drop");
        }

        // Part B: `pending.remove` on fresh connect -> caller drops rx -> `tx.send` Err ->
        // mirror MUST NOT publish connected=true AND compensatory `disconnect` with expectedTakeoverSeq=0 fires!
        {
            let (removed_tx, removed_rx) = oneshot::channel::<()>();
            let (resume_tx, resume_rx) = oneshot::channel::<()>();
            *handle.test_after_pending_remove_barrier.lock().unwrap() =
                Some((removed_tx, resume_rx));

            let caller = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .connect_live_with_route(
                            sid,
                            "acct93",
                            "rtok",
                            "ext1-hkg1.steamserver.net:443",
                            Some(json!({ "revision": 2 })),
                            Some("fp-93"),
                        )
                        .await
                }
            });

            let req_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            let conn_reply = json!({
                "request": req_val["request"], "op": "connect", "ok": true, "reused": false,
                "steamId": sid, "sessionGeneration": "gen-undelivered-2", "takeoverSeq": 0,
                "networkRevision": 2, "endpoint": "ext1-hkg1.steamserver.net:443",
                "proxyFingerprint": "fp-93", "activeAppIds": [], "activeTicketCount": 0
            });
            server_stdout
                .write_all(format!("{conn_reply}\n").as_bytes())
                .await
                .unwrap();

            tokio::time::timeout(Duration::from_secs(2), removed_rx)
                .await
                .unwrap()
                .unwrap();
            caller.abort();
            let _ = caller.await;
            let _ = resume_tx.send(());

            let disc_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected compensatory disconnect on undelivered connect")
                .unwrap()
                .unwrap();
            let disc_cmd: Value = serde_json::from_str(&disc_line).unwrap();
            assert_eq!(disc_cmd["op"], "disconnect");
            assert_eq!(disc_cmd["steamId"], sid);
            assert_eq!(disc_cmd["sessionGeneration"], "gen-undelivered-2");
            assert_eq!(disc_cmd["expectedTakeoverSeq"], 0);
            assert!(
                !broker
                    .snapshot_sessions()
                    .iter()
                    .any(|s| s.steam_id == sid && s.connected),
                "undelivered connect MUST NOT be published as connected in mirror"
            );
        }
    }

    #[tokio::test]
    async fn late_connect_compensatory_disconnect_preserves_reused_session_via_takeover_seq() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror,
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000094";
        let net = json!({ "revision": 3, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54094/" } });

        // 1. First connect times out on Rust side while still running in Native's queue.
        let c1_err = broker
            .connect_live_with_route_deadline(
                sid,
                "acct94",
                "rtok",
                "ext1-hkg1.steamserver.net:443",
                Some(net.clone()),
                Some("fp-94"),
                Duration::from_millis(1_050),
            )
            .await
            .unwrap_err();
        assert!(c1_err.to_string().contains("timed out"));

        let c1_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let c1_req: Value = serde_json::from_str(&c1_line).unwrap();

        // 2. Retry connect queues behind c1 on Native's per-account queue.
        let retry_task = tokio::spawn({
            let broker = broker.clone();
            let net = net.clone();
            async move {
                broker
                    .connect_live_with_route_deadline(
                        sid,
                        "acct94",
                        "rtok",
                        "ext1-hkg1.steamserver.net:443",
                        Some(net),
                        Some("fp-94"),
                        Duration::from_secs(5),
                    )
                    .await
            }
        });
        let c2_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let c2_req: Value = serde_json::from_str(&c2_line).unwrap();

        // 3. Native completes c1 (fresh, takeoverSeq=0) -> triggers Rust's delayed compensatory disconnect!
        let mut native_alive = true;
        let native_gen = "gen-takeover-94";
        let mut native_takeover_seq: i64 = 0;

        let c1_reply = json!({
            "request": c1_req["request"], "op": "connect", "ok": true, "reused": false,
            "steamId": sid, "sessionGeneration": native_gen, "takeoverSeq": native_takeover_seq,
            "networkRevision": 3, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-94", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{c1_reply}\n").as_bytes())
            .await
            .unwrap();

        // 4. Native immediately runs queued c2 on the same generation -> reused=true increments takeoverSeq to 1!
        native_takeover_seq += 1;
        let c2_reply = json!({
            "request": c2_req["request"], "op": "connect", "ok": true, "reused": true,
            "steamId": sid, "sessionGeneration": native_gen, "takeoverSeq": native_takeover_seq,
            "networkRevision": 3, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-94", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{c2_reply}\n").as_bytes())
            .await
            .unwrap();

        let (gen_retried, reused_retried) = retry_task.await.unwrap().unwrap();
        assert_eq!(gen_retried, native_gen);
        assert!(reused_retried);

        // 5. Rust's compensatory disconnect arrives carrying `expectedTakeoverSeq: 0`.
        let disc_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .expect("expected compensatory disconnect from c1")
            .unwrap()
            .unwrap();
        let disc_cmd: Value = serde_json::from_str(&disc_line).unwrap();
        assert_eq!(disc_cmd["op"], "disconnect");
        assert_eq!(disc_cmd["sessionGeneration"], native_gen);
        assert_eq!(disc_cmd["expectedTakeoverSeq"], 0);

        // Mirror `SessionBroker.ShouldDisconnectSession`: generation matches, but takeoverSeq (1 != 0) rejects close!
        let expected_seq = disc_cmd["expectedTakeoverSeq"].as_i64();
        let should_disconnect = disc_cmd["sessionGeneration"].as_str() == Some(native_gen)
            && expected_seq.is_none_or(|exp| exp == native_takeover_seq);
        if should_disconnect {
            native_alive = false;
        }
        assert!(
            native_alive,
            "reused session (takeoverSeq=1) MUST survive delayed compensatory disconnect (expectedTakeoverSeq=0)"
        );
        let snap = broker
            .snapshot_sessions()
            .into_iter()
            .find(|s| s.steam_id == sid)
            .unwrap();
        assert!(snap.connected);
        assert_eq!(snap.session_generation, native_gen);
    }

    #[tokio::test]
    async fn post_tx_send_ok_receiver_drop_automatically_compensates_ticket_acquire_game_and_connect()
    {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000095";

        // Part A: `ticket` — deterministic pause AFTER `tx.send(Ok(()))` succeeded, BEFORE caller polls `rx`.
        {
            let mut fut = Box::pin(broker.acquire_ticket_with_deadline(
                "worker-post-send",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                false,
                4,
                Duration::from_secs(5),
            ));
            let req_line = tokio::select! {
                res = &mut fut => panic!("ticket future unexpectedly completed early: {res:?}"),
                line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    line.unwrap().unwrap().unwrap()
                }
            };
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            assert_eq!(req_val["op"], "ticket");

            let (sent_tx, sent_rx) = oneshot::channel::<()>();
            *handle.test_after_tx_send_ok_signal.lock().unwrap() = Some(sent_tx);

            let reply = json!({
                "request": req_val["request"], "op": "ticket", "ok": true, "steamId": sid,
                "clientId": "worker-post-send", "appId": APP_ID_A3, "identity": IDENTITY_A3,
                "lease": "lease-post-send-ok", "sessionGeneration": "gen-95",
                "networkRevision": 4, "activeAppIds": [APP_ID_A3],
                "activeTicketCount": 1, "data": "VElDS0VU"
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            // Wait until reader confirms `tx.send(Ok(()))` has ALREADY succeeded while `fut` is unpolled.
            tokio::time::timeout(Duration::from_secs(2), sent_rx)
                .await
                .expect("reader must complete tx.send(Ok)")
                .unwrap();

            // Drop `fut` without polling it -> `DeliveredRpc::drop` inside `oneshot::Receiver` MUST fire `release`!
            drop(fut);

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected automatic late release after post-tx.send(Ok) drop")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release");
            assert_eq!(comp_cmd["lease"], "lease-post-send-ok");
            assert_eq!(comp_cmd["clientId"], "worker-post-send");
            assert_eq!(comp_cmd["steamId"], sid);
            assert_eq!(comp_cmd["sessionGeneration"], "gen-95");
            assert_eq!(comp_cmd["networkRevision"], 4);
        }

        // Part B: `acquire-game` — propagates `timeoutMs` AND post-`tx.send(Ok)` drop fires `release-game`!
        {
            let mut fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-post-game",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                4,
                Duration::from_secs(5),
            ));
            let req_line = tokio::select! {
                res = &mut fut => panic!("acquire-game future unexpectedly completed early: {res:?}"),
                line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    line.unwrap().unwrap().unwrap()
                }
            };
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            assert_eq!(req_val["op"], "acquire-game");
            let tms = req_val["timeoutMs"]
                .as_u64()
                .expect("acquire-game must propagate timeoutMs");
            assert!((500..=5_000).contains(&tms), "timeoutMs out of range: {tms}");

            let (sent_tx, sent_rx) = oneshot::channel::<()>();
            *handle.test_after_tx_send_ok_signal.lock().unwrap() = Some(sent_tx);

            let reply = json!({
                "request": req_val["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-post-game", "appId": APP_ID_A3,
                "created": true, "leaseSeq": 1,
                "sessionGeneration": "gen-95", "networkRevision": 4,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 0
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            tokio::time::timeout(Duration::from_secs(2), sent_rx)
                .await
                .expect("reader must complete tx.send(Ok) for acquire-game")
                .unwrap();

            drop(fut);

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected automatic late release-game after post-tx.send(Ok) drop")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release-game");
            assert_eq!(comp_cmd["clientId"], "worker-post-game");
            assert_eq!(comp_cmd["steamId"], sid);
            assert_eq!(comp_cmd["appId"], APP_ID_A3);
            assert_eq!(comp_cmd["sessionGeneration"], "gen-95");
            assert_eq!(comp_cmd["networkRevision"], 4);
            assert_eq!(comp_cmd["expectedLeaseSeq"], 1);
            assert_eq!(comp_cmd["preserveTickets"], true);
        }

        // Part C: `connect` — post-`tx.send(Ok)` drop fires `disconnect` with `expectedTakeoverSeq=0`
        // and does NOT publish `connected=true` into mirror!
        {
            let mut fut = Box::pin(broker.connect_live_with_route_deadline(
                sid,
                "acct95",
                "rtok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 4 })),
                Some("fp-95"),
                Duration::from_secs(5),
            ));
            let req_line = tokio::select! {
                res = &mut fut => panic!("connect future unexpectedly completed early: {res:?}"),
                line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    line.unwrap().unwrap().unwrap()
                }
            };
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            assert_eq!(req_val["op"], "connect");

            let (sent_tx, sent_rx) = oneshot::channel::<()>();
            *handle.test_after_tx_send_ok_signal.lock().unwrap() = Some(sent_tx);

            let reply = json!({
                "request": req_val["request"], "op": "connect", "ok": true, "reused": false,
                "steamId": sid, "sessionGeneration": "gen-post-send-95", "takeoverSeq": 0,
                "networkRevision": 4, "endpoint": "ext1-hkg1.steamserver.net:443",
                "proxyFingerprint": "fp-95", "activeAppIds": [], "activeTicketCount": 0
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            tokio::time::timeout(Duration::from_secs(2), sent_rx)
                .await
                .expect("reader must complete tx.send(Ok) for connect")
                .unwrap();

            drop(fut);

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected automatic late disconnect after post-tx.send(Ok) connect drop")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "disconnect");
            assert_eq!(comp_cmd["steamId"], sid);
            assert_eq!(comp_cmd["sessionGeneration"], "gen-post-send-95");
            assert_eq!(comp_cmd["expectedTakeoverSeq"], 0);
            assert!(
                !broker
                    .snapshot_sessions()
                    .iter()
                    .any(|s| s.steam_id == sid && s.connected),
                "unadopted post-tx.send(Ok) connect MUST NOT publish connected=true in mirror"
            );
        }

        // Part D: `acquire_ticket_guarded_with_deadline` dropped BEFORE `.disarm()` fires `release`!
        {
            let task = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_ticket_guarded_with_deadline(
                            "worker-guard-drop",
                            sid,
                            APP_ID_A3,
                            IDENTITY_A3,
                            false,
                            4,
                            Duration::from_secs(5),
                        )
                        .await
                }
            });
            let req_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            let reply = json!({
                "request": req_val["request"], "op": "ticket", "ok": true, "steamId": sid,
                "clientId": "worker-guard-drop", "appId": APP_ID_A3, "identity": IDENTITY_A3,
                "lease": "lease-guard-drop-1", "sessionGeneration": "gen-95",
                "networkRevision": 4, "activeAppIds": [APP_ID_A3],
                "activeTicketCount": 1, "data": "VElDS0VU"
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            let (res, lease_guard) = task.await.unwrap().unwrap();
            assert_eq!(res.lease, "lease-guard-drop-1");
            // Drop guard WITHOUT calling `.disarm()` (simulating Core cancellation/revocation before register_ticket_lease).
            drop(lease_guard);

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected automatic late release when TicketAcquireLeaseGuard dropped armed")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release");
            assert_eq!(comp_cmd["lease"], "lease-guard-drop-1");
            assert_eq!(comp_cmd["clientId"], "worker-guard-drop");
        }
    }

    #[tokio::test]
    async fn orphaned_connect_reclaimed_when_both_initial_and_reused_retry_are_cancelled() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000096";
        let net = json!({ "revision": 5, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54096/" } });

        // 1. Initial connect c1 is cancelled/dropped before reply arrives.
        let mut fut1 = Box::pin(broker.connect_live_with_route_deadline(
            sid,
            "acct96",
            "rtok",
            "ext1-hkg1.steamserver.net:443",
            Some(net.clone()),
            Some("fp-96"),
            Duration::from_secs(5),
        ));
        let c1_line = tokio::select! {
            _ = &mut fut1 => panic!("c1 should wait"),
            line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                line.unwrap().unwrap().unwrap()
            }
        };
        let c1_req: Value = serde_json::from_str(&c1_line).unwrap();
        drop(fut1);

        // 2. Retry connect c2 queues behind c1 and is ALSO cancelled/dropped before reply arrives!
        let mut fut2 = Box::pin(broker.connect_live_with_route_deadline(
            sid,
            "acct96",
            "rtok",
            "ext1-hkg1.steamserver.net:443",
            Some(net.clone()),
            Some("fp-96"),
            Duration::from_secs(5),
        ));
        let c2_line = tokio::select! {
            _ = &mut fut2 => panic!("c2 should wait"),
            line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                line.unwrap().unwrap().unwrap()
            }
        };
        let c2_req: Value = serde_json::from_str(&c2_line).unwrap();
        drop(fut2);

        // 3. Native completes c1 (reused=false, takeoverSeq=0) and immediately runs c2 (reused=true, takeoverSeq=1)
        //    BEFORE Rust's first disconnect(expectedTakeoverSeq=0) arrives at Native.
        let mut native_alive = true;
        let native_gen = "gen-orphan-both-96";
        let mut native_takeover_seq: u64 = 0;

        let c1_reply = json!({
            "request": c1_req["request"], "op": "connect", "ok": true, "reused": false,
            "steamId": sid, "sessionGeneration": native_gen, "takeoverSeq": native_takeover_seq,
            "networkRevision": 5, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-96", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{c1_reply}\n").as_bytes())
            .await
            .unwrap();

        native_takeover_seq += 1;
        let c2_reply = json!({
            "request": c2_req["request"], "op": "connect", "ok": true, "reused": true,
            "steamId": sid, "sessionGeneration": native_gen, "takeoverSeq": native_takeover_seq,
            "networkRevision": 5, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-96", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{c2_reply}\n").as_bytes())
            .await
            .unwrap();

        // 4. First compensatory disconnect has expectedTakeoverSeq=0 -> Native rejects (1 != 0).
        let d1_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .expect("expected first disconnect for c1")
            .unwrap()
            .unwrap();
        let d1_cmd: Value = serde_json::from_str(&d1_line).unwrap();
        assert_eq!(d1_cmd["op"], "disconnect");
        assert_eq!(d1_cmd["sessionGeneration"], native_gen);
        assert_eq!(d1_cmd["expectedTakeoverSeq"], 0);
        if d1_cmd["expectedTakeoverSeq"].as_u64() == Some(native_takeover_seq) {
            native_alive = false;
        }
        assert!(native_alive, "seq=0 disconnect must not match seq=1");

        // 5. Second compensatory disconnect from cancelled reused c2 carries updated expectedTakeoverSeq=1 ->
        //    Native matches (1 == 1) and RECLAIMS the orphaned session!
        let d2_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .expect("expected second disconnect for cancelled reused retry c2")
            .unwrap()
            .unwrap();
        let d2_cmd: Value = serde_json::from_str(&d2_line).unwrap();
        assert_eq!(d2_cmd["op"], "disconnect");
        assert_eq!(d2_cmd["sessionGeneration"], native_gen);
        assert_eq!(d2_cmd["expectedTakeoverSeq"], 1);
        if d2_cmd["sessionGeneration"].as_str() == Some(native_gen)
            && d2_cmd["expectedTakeoverSeq"].as_u64() == Some(native_takeover_seq)
        {
            native_alive = false;
        }
        assert!(
            !native_alive,
            "orphaned Native session MUST be reclaimed via updated expectedTakeoverSeq=1 when both initial and reused retry were cancelled"
        );

        // 6. Verify adopting a generation clears it from `orphaned_connect_generations` so a subsequent
        //    cancelled reused connect NEVER disconnects a live adopted session.
        let adopted_gen = "gen-adopted-96";
        let c3_task = tokio::spawn({
            let broker = broker.clone();
            let net = net.clone();
            async move {
                broker
                    .connect_live_with_route_deadline(
                        sid,
                        "acct96",
                        "rtok",
                        "ext1-hkg1.steamserver.net:443",
                        Some(net),
                        Some("fp-96"),
                        Duration::from_secs(5),
                    )
                    .await
            }
        });
        let c3_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let c3_req: Value = serde_json::from_str(&c3_line).unwrap();
        let c3_reply = json!({
            "request": c3_req["request"], "op": "connect", "ok": true, "reused": false,
            "steamId": sid, "sessionGeneration": adopted_gen, "takeoverSeq": 0,
            "networkRevision": 5, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-96", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{c3_reply}\n").as_bytes())
            .await
            .unwrap();
        let (g3, r3) = c3_task.await.unwrap().unwrap();
        assert_eq!(g3, adopted_gen);
        assert!(!r3);
        assert!(
            !mirror
                .lock()
                .unwrap()
                .orphaned_connect_generations
                .contains_key(&(sid.to_string(), adopted_gen.to_string()))
        );

        // Unmatched reused=true reply on the adopted session must NOT emit disconnect!
        let stray_reused = json!({
            "request": "99999999-9999-9999-9999-999999999999", "op": "connect", "ok": true, "reused": true,
            "steamId": sid, "sessionGeneration": adopted_gen, "takeoverSeq": 1,
            "networkRevision": 5, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-96", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout
            .write_all(format!("{stray_reused}\n").as_bytes())
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(120), stdin_lines.next_line())
                .await
                .is_err(),
            "late reused reply for an adopted session MUST NOT emit disconnect"
        );
    }

    #[tokio::test]
    async fn deadline_unix_ms_propagated_and_expired_after_stdin_lock_refuses_write() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000097";

        // 1. Verify `connect`, `acquire-game`, and `ticket` all propagate absolute `deadlineUnixMs`
        //    alongside `timeoutMs`.
        let now_ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        };

        {
            let before = now_ms();
            let mut fut = Box::pin(broker.connect_live_with_route_deadline(
                sid,
                "acct97",
                "rtok",
                "ext1-hkg1.steamserver.net:443",
                Some(json!({ "revision": 1 })),
                Some("fp-97"),
                Duration::from_secs(6),
            ));
            let line = tokio::select! {
                _ = &mut fut => panic!("connect should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req: Value = serde_json::from_str(&line).unwrap();
            assert!(
                req.get("deadlineUnixMs").is_none(),
                "connect must omit wall-clock deadlineUnixMs and rely on monotonic timeoutMs"
            );
            assert!(req["timeoutMs"].as_u64().unwrap_or(0) >= 500);
            let _ = before;
            let reply = json!({
                "request": req["request"], "op": "connect", "ok": true, "reused": false,
                "steamId": sid, "sessionGeneration": "gen-97", "takeoverSeq": 0,
                "networkRevision": 1, "endpoint": "ext1-hkg1.steamserver.net:443",
                "proxyFingerprint": "fp-97", "activeAppIds": [], "activeTicketCount": 0
            });
            server_stdout.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            fut.await.unwrap();
        }

        {
            let before = now_ms();
            let mut fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-97",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                1,
                Duration::from_secs(6),
            ));
            let line = tokio::select! {
                _ = &mut fut => panic!("acquire-game should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req: Value = serde_json::from_str(&line).unwrap();
            assert!(
                req.get("deadlineUnixMs").is_none(),
                "acquire-game must omit wall-clock deadlineUnixMs and rely on monotonic timeoutMs"
            );
            assert!(req["timeoutMs"].as_u64().unwrap_or(0) >= 500);
            let _ = before;
            let reply = json!({
                "request": req["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-97", "appId": APP_ID_A3, "created": true, "leaseSeq": 1,
                "sessionGeneration": "gen-97", "networkRevision": 1,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 0
            });
            server_stdout.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            fut.await.unwrap();
        }

        {
            let before = now_ms();
            let mut fut = Box::pin(broker.acquire_ticket_with_deadline(
                "worker-97",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                false,
                1,
                Duration::from_secs(6),
            ));
            let line = tokio::select! {
                _ = &mut fut => panic!("ticket should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req: Value = serde_json::from_str(&line).unwrap();
            assert!(
                req.get("deadlineUnixMs").is_none(),
                "ticket must omit wall-clock deadlineUnixMs and rely on monotonic timeoutMs"
            );
            assert!(req["timeoutMs"].as_u64().unwrap_or(0) >= 500);
            let _ = before;
            let reply = json!({
                "request": req["request"], "op": "ticket", "ok": true, "steamId": sid,
                "clientId": "worker-97", "appId": APP_ID_A3, "identity": IDENTITY_A3,
                "lease": "lease-97", "sessionGeneration": "gen-97", "networkRevision": 1,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 1, "data": "VElDS0VU"
            });
            server_stdout.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            fut.await.unwrap();
        }

        // 2. Hold `handle.stdin.lock()` past deadline -> caller MUST time out and write ZERO bytes to stdin!
        {
            let held_stdin = handle.stdin.lock().await;
            let expired_task = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_game_with_deadline(
                            "worker-97-expired",
                            sid,
                            APP_ID_A3,
                            IDENTITY_A3,
                            1,
                            Duration::from_millis(550),
                        )
                        .await
                }
            });
            tokio::time::sleep(Duration::from_millis(650)).await;
            drop(held_stdin);

            let err = expired_task
                .await
                .unwrap()
                .expect_err("call expired while waiting on stdin.lock must fail");
            assert!(
                err.to_string().contains("timed out"),
                "expected timeout error, got: {err}"
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(120), stdin_lines.next_line())
                    .await
                    .is_err(),
                "expired call MUST NOT write any command bytes to broker stdin"
            );
        }
    }

    #[tokio::test]
    async fn conditional_late_acquire_game_compensation_preserves_existing_presence_and_tickets() {
        let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_lines = BufReader::new(server_stdin).lines();
        let sid = "76561198000000098";

        // Model Native `Session.AcquireGame` & `Session.ReleaseGame` semantics faithfully.
        struct NativePresenceSim {
            active_lease_seq: HashMap<(String, u32), u64>,
            lease_counter: HashMap<(String, u32), u64>,
            active_tickets: HashMap<String, (String, u32)>,
        }
        impl NativePresenceSim {
            fn acquire_game(&mut self, cid: &str, app: u32) -> (bool, u64) {
                let key = (cid.to_string(), app);
                let created = !self.active_lease_seq.contains_key(&key);
                let seq = self.lease_counter.get(&key).copied().unwrap_or(0) + 1;
                self.lease_counter.insert(key.clone(), seq);
                self.active_lease_seq.insert(key, seq);
                (created, seq)
            }
            fn release_game(
                &mut self,
                cid: &str,
                app: u32,
                expected_lease_seq: Option<u64>,
                preserve_tickets: bool,
            ) -> bool {
                let key = (cid.to_string(), app);
                if let Some(exp) = expected_lease_seq {
                    if self.active_lease_seq.get(&key).copied() != Some(exp) {
                        return false;
                    }
                }
                self.active_lease_seq.remove(&key);
                if !preserve_tickets {
                    self.active_tickets
                        .retain(|_, (c, a)| !(c == cid && *a == app));
                }
                true
            }
        }

        let mut native = NativePresenceSim {
            active_lease_seq: HashMap::new(),
            lease_counter: HashMap::new(),
            active_tickets: HashMap::new(),
        };

        // Case (a): Duplicate `acquire-game` cancelled -> `created == false` -> NO `release-game` sent;
        //           pre-existing presence AND active ticket are BOTH preserved!
        {
            let (c1, seq1) = native.acquire_game("worker-a", APP_ID_A3);
            assert!(c1 && seq1 == 1);
            native
                .active_tickets
                .insert("tkt-existing-a".into(), ("worker-a".into(), APP_ID_A3));

            let mut dup_fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-a",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line = tokio::select! {
                _ = &mut dup_fut => panic!("dup acquire-game should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req: Value = serde_json::from_str(&line).unwrap();
            drop(dup_fut); // Caller cancels!

            let (created_dup, seq_dup) = native.acquire_game("worker-a", APP_ID_A3);
            assert!(!created_dup && seq_dup == 2);
            let reply = json!({
                "request": req["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-a", "appId": APP_ID_A3,
                "created": created_dup, "leaseSeq": seq_dup,
                "sessionGeneration": "gen-98", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 1
            });
            server_stdout.write_all(format!("{reply}\n").as_bytes()).await.unwrap();

            assert!(
                tokio::time::timeout(Duration::from_millis(150), stdin_lines.next_line())
                    .await
                    .is_err(),
                "duplicate acquire-game (created=false) MUST NOT send compensatory release-game"
            );
            assert!(native.active_lease_seq.contains_key(&("worker-a".into(), APP_ID_A3)));
            assert!(native.active_tickets.contains_key("tkt-existing-a"));
        }

        // Case (b): Fresh `acquire-game` cancelled (`created=true, leaseSeq=1`) + retry takes over
        //           (`created=false, leaseSeq=2`) -> late compensation carries `expectedLeaseSeq: 1`
        //           and Native rejects it (`2 != 1`), preserving BOTH presence & active ticket!
        {
            let mut fresh_fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-b",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line1 = tokio::select! {
                _ = &mut fresh_fut => panic!("fresh acquire should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req1: Value = serde_json::from_str(&line1).unwrap();
            drop(fresh_fut); // Caller cancels fresh acquire!

            let retry_task = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_game_with_deadline(
                            "worker-b",
                            sid,
                            APP_ID_A3,
                            IDENTITY_A3,
                            2,
                            Duration::from_secs(5),
                        )
                        .await
                }
            });
            let line2 = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req2: Value = serde_json::from_str(&line2).unwrap();

            // Native executes req1 (created=true, seq=1), then req2 (created=false, seq=2) before compensation arrives!
            let (c1, seq1) = native.acquire_game("worker-b", APP_ID_A3);
            assert!(c1 && seq1 == 1);
            let (c2, seq2) = native.acquire_game("worker-b", APP_ID_A3);
            assert!(!c2 && seq2 == 2);
            native
                .active_tickets
                .insert("tkt-worker-b".into(), ("worker-b".into(), APP_ID_A3));

            let reply1 = json!({
                "request": req1["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-b", "appId": APP_ID_A3,
                "created": c1, "leaseSeq": seq1,
                "sessionGeneration": "gen-98", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 2
            });
            let reply2 = json!({
                "request": req2["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-b", "appId": APP_ID_A3,
                "created": c2, "leaseSeq": seq2,
                "sessionGeneration": "gen-98", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 2
            });
            server_stdout.write_all(format!("{reply1}\n").as_bytes()).await.unwrap();
            server_stdout.write_all(format!("{reply2}\n").as_bytes()).await.unwrap();

            retry_task.await.unwrap().unwrap();

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected compensatory release-game for cancelled fresh req1")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release-game");
            assert_eq!(comp_cmd["clientId"], "worker-b");
            assert_eq!(comp_cmd["expectedLeaseSeq"], 1);
            assert_eq!(comp_cmd["preserveTickets"], true);

            let released = native.release_game(
                "worker-b",
                APP_ID_A3,
                comp_cmd["expectedLeaseSeq"].as_u64(),
                comp_cmd["preserveTickets"].as_bool().unwrap_or(false),
            );
            assert!(
                !released,
                "late compensation with expectedLeaseSeq=1 MUST be rejected after retry took over at leaseSeq=2"
            );
            assert_eq!(
                native.active_lease_seq.get(&("worker-b".into(), APP_ID_A3)).copied(),
                Some(2)
            );
            assert!(native.active_tickets.contains_key("tkt-worker-b"));
        }

        // Case (c): Fresh `acquire-game` cancelled alone (`created=true, leaseSeq=1`) ->
        //           compensatory `release-game` with `expectedLeaseSeq: 1, preserveTickets: true`
        //           revokes presence while preserving an independent active ticket!
        {
            native
                .active_tickets
                .insert("tkt-indep-c".into(), ("worker-c".into(), APP_ID_A3));

            let mut solo_fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-c",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line = tokio::select! {
                _ = &mut solo_fut => panic!("solo acquire should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req: Value = serde_json::from_str(&line).unwrap();
            drop(solo_fut); // Cancelled alone!

            let (c1, seq1) = native.acquire_game("worker-c", APP_ID_A3);
            assert!(c1 && seq1 == 1);
            let reply = json!({
                "request": req["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-c", "appId": APP_ID_A3,
                "created": c1, "leaseSeq": seq1,
                "sessionGeneration": "gen-98", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 3
            });
            server_stdout.write_all(format!("{reply}\n").as_bytes()).await.unwrap();

            let comp_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected compensatory release-game for solo cancelled fresh acquire")
                .unwrap()
                .unwrap();
            let comp_cmd: Value = serde_json::from_str(&comp_line).unwrap();
            assert_eq!(comp_cmd["op"], "release-game");
            assert_eq!(comp_cmd["clientId"], "worker-c");
            assert_eq!(comp_cmd["expectedLeaseSeq"], 1);
            assert_eq!(comp_cmd["preserveTickets"], true);

            let released = native.release_game(
                "worker-c",
                APP_ID_A3,
                comp_cmd["expectedLeaseSeq"].as_u64(),
                comp_cmd["preserveTickets"].as_bool().unwrap_or(false),
            );
            assert!(released, "solo fresh acquire compensation MUST revoke presence");
            assert!(!native.active_lease_seq.contains_key(&("worker-c".into(), APP_ID_A3)));
            assert!(
                native.active_tickets.contains_key("tkt-indep-c"),
                "preserveTickets=true MUST keep independent active ticket alive"
            );
        }
    }

    #[tokio::test]
    async fn delivered_rpc_adopt_refuses_ghost_session_after_broker_eof() {
        let sid = "76561198000000099";
        let net = json!({ "revision": 7, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54099/" } });

        // Part A: Connect ACK sent into oneshot -> Broker EOF processed -> caller polls & calls adopt()
        //         MUST fail with BrokerError::Disconnected and mirror MUST have NO connected session!
        {
            let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
            let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
            let mirror = Arc::new(Mutex::new(MirrorState::default()));
            let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
            let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
            let process_epoch = Arc::new(AtomicU64::new(1));

            let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
            server_stdout
                .write_all(format!("{ready}\n").as_bytes())
                .await
                .unwrap();

            let handle = SharedSteamBroker::attach_live_streams(
                None,
                None,
                Box::new(client_stdin),
                client_stdout,
                Arc::clone(&mirror),
                Arc::clone(&allowed_mirror),
                disconnect_tx.clone(),
                Arc::clone(&process_epoch),
            )
            .await
            .unwrap();
            assert_eq!(mirror.lock().unwrap().active_epoch, Some(1));

            let broker = SharedSteamBroker {
                backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                    config: None,
                    test_respawn_hook: None,
                    current: RwLock::new(Arc::clone(&handle)),
                    lifecycle_lock: AsyncMutex::new(()),
                    shutting_down: AtomicBool::new(false),
                    process_epoch: Arc::clone(&process_epoch),
                    mirror: Arc::clone(&mirror),
                    allowed_mirror,
                    registered_games: Mutex::new(BTreeMap::new()),
                }))),
                disconnect_tx,
            };
            let mut stdin_lines = BufReader::new(server_stdin).lines();

            let mut conn_fut = Box::pin(broker.connect_live_with_route_deadline(
                sid,
                "acct99",
                "rtok",
                "ext1-hkg1.steamserver.net:443",
                Some(net.clone()),
                Some("fp-99"),
                Duration::from_secs(5),
            ));
            let req_line = tokio::select! {
                res = &mut conn_fut => panic!("connect future completed early: {res:?}"),
                line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    line.unwrap().unwrap().unwrap()
                }
            };
            let req_val: Value = serde_json::from_str(&req_line).unwrap();

            let (sent_tx, sent_rx) = oneshot::channel::<()>();
            *handle.test_after_tx_send_ok_signal.lock().unwrap() = Some(sent_tx);

            let reply = json!({
                "request": req_val["request"], "op": "connect", "ok": true, "reused": false,
                "steamId": sid, "sessionGeneration": "gen-ghost-99", "takeoverSeq": 0,
                "networkRevision": 7, "endpoint": "ext1-hkg1.steamserver.net:443",
                "proxyFingerprint": "fp-99", "activeAppIds": [], "activeTicketCount": 0
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            // 1. Deterministic barrier: wait until ACK is ALREADY inside the oneshot channel.
            tokio::time::timeout(Duration::from_secs(2), sent_rx)
                .await
                .expect("reader must complete tx.send(Ok)")
                .unwrap();

            // 2. Broker stdout hits EOF BEFORE caller polls `conn_fut` and calls `adopt()`.
            drop(server_stdout);
            for _ in 0..100 {
                if handle.eof.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(handle.eof.load(Ordering::Acquire));
            assert_eq!(mirror.lock().unwrap().active_epoch, None);
            assert_eq!(broker.process_epoch(), 2);

            // 3. Caller now polls `conn_fut` -> receives ACK from oneshot -> calls `adopt()` ->
            //    MUST fail with `BrokerError::Disconnected` and leave mirror strictly disconnected!
            let res = conn_fut.await;
            assert!(
                matches!(res, Err(BrokerError::Disconnected)),
                "adopt() after Broker EOF MUST return BrokerError::Disconnected, got: {res:?}"
            );
            assert!(
                !broker
                    .snapshot_sessions()
                    .iter()
                    .any(|s| s.steam_id == sid && s.connected),
                "mirror MUST have NO connected ghost session after Broker EOF"
            );
            assert_eq!(
                broker.connected_endpoint_matching_route(sid, "acct99", Some(&net), Some("fp-99")),
                None
            );
        }

        // Part B: Same barrier when a respawned broker ALREADY advanced `active_epoch` to `Some(2)`
        //         AND for `TicketAcquireLeaseGuard::disarm()` after EOF!
        {
            let (client_stdin, server_stdin) = tokio::io::duplex(16 * 1024);
            let (mut server_stdout, client_stdout) = tokio::io::duplex(16 * 1024);
            let mirror = Arc::new(Mutex::new(MirrorState::default()));
            let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
            let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
            let process_epoch = Arc::new(AtomicU64::new(1));

            let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
            server_stdout
                .write_all(format!("{ready}\n").as_bytes())
                .await
                .unwrap();

            let handle = SharedSteamBroker::attach_live_streams(
                None,
                None,
                Box::new(client_stdin),
                client_stdout,
                Arc::clone(&mirror),
                Arc::clone(&allowed_mirror),
                disconnect_tx.clone(),
                Arc::clone(&process_epoch),
            )
            .await
            .unwrap();
            let broker = SharedSteamBroker {
                backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                    config: None,
                    test_respawn_hook: None,
                    current: RwLock::new(Arc::clone(&handle)),
                    lifecycle_lock: AsyncMutex::new(()),
                    shutting_down: AtomicBool::new(false),
                    process_epoch: Arc::clone(&process_epoch),
                    mirror: Arc::clone(&mirror),
                    allowed_mirror,
                    registered_games: Mutex::new(BTreeMap::new()),
                }))),
                disconnect_tx,
            };
            let mut stdin_lines = BufReader::new(server_stdin).lines();

            let tkt_task = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_ticket_guarded_with_deadline(
                            "worker-99",
                            sid,
                            APP_ID_A3,
                            IDENTITY_A3,
                            false,
                            7,
                            Duration::from_secs(5),
                        )
                        .await
                }
            });
            let req_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req_val: Value = serde_json::from_str(&req_line).unwrap();
            let reply = json!({
                "request": req_val["request"], "op": "ticket", "ok": true, "steamId": sid,
                "clientId": "worker-99", "appId": APP_ID_A3, "identity": IDENTITY_A3,
                "lease": "lease-eof-99", "sessionGeneration": "gen-eof-99",
                "networkRevision": 7, "activeAppIds": [APP_ID_A3],
                "activeTicketCount": 1, "data": "VElDS0VU"
            });
            server_stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();

            let (_res, mut lease_guard) = tkt_task.await.unwrap().unwrap();

            // Broker EOFs and even respawns (`active_epoch = Some(2)`) BEFORE `lease_guard.disarm()`!
            drop(server_stdout);
            for _ in 0..100 {
                if handle.eof.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            mirror.lock().unwrap().active_epoch = Some(2);

            let disarm_err = lease_guard.disarm();
            assert!(
                matches!(disarm_err, Err(BrokerError::Disconnected)),
                "disarm()/adopt() across epoch respawn MUST return BrokerError::Disconnected, got: {disarm_err:?}"
            );
            assert!(
                !broker
                    .snapshot_sessions()
                    .iter()
                    .any(|s| s.steam_id == sid && (s.connected || s.active_ticket_count > 0)),
                "stale ticket adopt MUST NOT pollute mirror after EOF/respawn"
            );
        }
    }

    #[tokio::test]
    async fn orphaned_acquire_game_reclaims_on_cancelled_duplicate_retry_and_preserves_live_owners() {
        let (client_stdin, server_stdin) = tokio::io::duplex(32 * 1024);
        let (mut server_stdout, client_stdout) = tokio::io::duplex(32 * 1024);
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, _) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));

        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();

        let handle = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin),
            client_stdout,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();

        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(handle),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch,
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };

        let sid = "76561198000000101";
        let route = RouteMatchKey::from_connect_args(
            "acct101",
            "ext1-hkg1.steamserver.net:443",
            Some(&json!({ "revision": 2, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54101/" } })),
            Some("fp-101"),
        );
        mirror
            .lock()
            .unwrap()
            .apply_connect_ack(sid, &route, "gen-101", false, vec![], Some(0));

        let mut stdin_lines = BufReader::new(server_stdin).lines();

        struct NativePresenceSim {
            active_lease_seq: HashMap<(String, u32), u64>,
            lease_counter: HashMap<(String, u32), u64>,
            active_tickets: HashMap<String, (String, u32)>,
        }
        impl NativePresenceSim {
            fn acquire_game(&mut self, cid: &str, app: u32) -> (bool, u64) {
                let key = (cid.to_string(), app);
                let created = !self.active_lease_seq.contains_key(&key);
                let counter = self.lease_counter.entry(key.clone()).or_insert(0);
                *counter += 1;
                let seq = *counter;
                self.active_lease_seq.insert(key, seq);
                (created, seq)
            }
            fn release_game(
                &mut self,
                cid: &str,
                app: u32,
                expected_lease_seq: Option<u64>,
                preserve_tickets: bool,
            ) -> bool {
                let key = (cid.to_string(), app);
                if let Some(exp) = expected_lease_seq {
                    if self.active_lease_seq.get(&key).copied() != Some(exp) {
                        return false;
                    }
                }
                self.active_lease_seq.remove(&key);
                if !preserve_tickets {
                    self.active_tickets
                        .retain(|_, (c, a)| !(c == cid && *a == app));
                }
                true
            }
        }

        let mut native = NativePresenceSim {
            active_lease_seq: HashMap::new(),
            lease_counter: HashMap::new(),
            active_tickets: HashMap::new(),
        };

        // (a) Initial `acquire-game` (`created=true, leaseSeq=1`) cancelled AND queued duplicate
        //     retry (`created=false, leaseSeq=2`) ALSO cancelled -> presence MUST be reclaimed via
        //     updated `expectedLeaseSeq: 2` while independent active ticket is preserved!
        {
            native
                .active_tickets
                .insert("tkt-indep-d".into(), ("worker-d".into(), APP_ID_A3));

            let mut fut1 = Box::pin(broker.acquire_game_with_deadline(
                "worker-d",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line1 = tokio::select! {
                _ = &mut fut1 => panic!("req1 should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req1: Value = serde_json::from_str(&line1).unwrap();
            drop(fut1); // Cancel initial acquire!

            let mut fut2 = Box::pin(broker.acquire_game_with_deadline(
                "worker-d",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line2 = tokio::select! {
                _ = &mut fut2 => panic!("req2 should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req2: Value = serde_json::from_str(&line2).unwrap();
            drop(fut2); // Cancel queued duplicate retry too!

            // Native executes req1 (created=true, seq=1), then req2 (created=false, seq=2) before
            // compensation arrives.
            let (c1, seq1) = native.acquire_game("worker-d", APP_ID_A3);
            assert!(c1 && seq1 == 1);
            let (c2, seq2) = native.acquire_game("worker-d", APP_ID_A3);
            assert!(!c2 && seq2 == 2);

            let reply1 = json!({
                "request": req1["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-d", "appId": APP_ID_A3,
                "created": c1, "leaseSeq": seq1,
                "sessionGeneration": "gen-101", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 1
            });
            server_stdout
                .write_all(format!("{reply1}\n").as_bytes())
                .await
                .unwrap();

            let comp1_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected first compensatory release-game for seq=1")
                .unwrap()
                .unwrap();
            let comp1_cmd: Value = serde_json::from_str(&comp1_line).unwrap();
            assert_eq!(comp1_cmd["op"], "release-game");
            assert_eq!(comp1_cmd["expectedLeaseSeq"], 1);
            assert_eq!(comp1_cmd["preserveTickets"], true);
            let released1 = native.release_game(
                "worker-d",
                APP_ID_A3,
                comp1_cmd["expectedLeaseSeq"].as_u64(),
                comp1_cmd["preserveTickets"].as_bool().unwrap_or(false),
            );
            assert!(!released1, "seq=1 compensation is superseded by seq=2");
            let comp1_reply = json!({
                "request": comp1_cmd["request"], "op": "release-game", "ok": true, "released": false,
                "steamId": sid, "clientId": "worker-d", "appId": APP_ID_A3,
                "sessionGeneration": "gen-101", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 1
            });
            server_stdout
                .write_all(format!("{comp1_reply}\n").as_bytes())
                .await
                .unwrap();

            // Now reply2 (created=false, seq=2) arrives undelivered -> MUST look up orphan map,
            // advance expectedLeaseSeq to 2, and reclaim the orphaned presence!
            let reply2 = json!({
                "request": req2["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-d", "appId": APP_ID_A3,
                "created": c2, "leaseSeq": seq2,
                "sessionGeneration": "gen-101", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 1
            });
            server_stdout
                .write_all(format!("{reply2}\n").as_bytes())
                .await
                .unwrap();

            let comp2_line = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .expect("expected second compensatory release-game for orphaned duplicate retry seq=2")
                .unwrap()
                .unwrap();
            let comp2_cmd: Value = serde_json::from_str(&comp2_line).unwrap();
            assert_eq!(comp2_cmd["op"], "release-game");
            assert_eq!(comp2_cmd["clientId"], "worker-d");
            assert_eq!(comp2_cmd["expectedLeaseSeq"], 2);
            assert_eq!(comp2_cmd["preserveTickets"], true);

            let released2 = native.release_game(
                "worker-d",
                APP_ID_A3,
                comp2_cmd["expectedLeaseSeq"].as_u64(),
                comp2_cmd["preserveTickets"].as_bool().unwrap_or(false),
            );
            assert!(
                released2,
                "updated expectedLeaseSeq=2 compensation MUST reclaim orphaned presence"
            );
            assert!(!native
                .active_lease_seq
                .contains_key(&("worker-d".into(), APP_ID_A3)));
            assert!(
                native.active_tickets.contains_key("tkt-indep-d"),
                "preserveTickets=true MUST keep independent active ticket alive"
            );
        }

        // (b) Pre-existing live owner's duplicate `acquire-game` cancelled -> NOT in
        //     `orphaned_game_leases` -> strict NO-OP, preserving BOTH presence & active ticket!
        {
            let live_task = tokio::spawn({
                let broker = broker.clone();
                async move {
                    broker
                        .acquire_game_with_deadline(
                            "worker-e",
                            sid,
                            APP_ID_A3,
                            IDENTITY_A3,
                            2,
                            Duration::from_secs(5),
                        )
                        .await
                }
            });
            let line_live = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let req_live: Value = serde_json::from_str(&line_live).unwrap();
            let (c_live, seq_live) = native.acquire_game("worker-e", APP_ID_A3);
            assert!(c_live && seq_live == 1);
            native
                .active_tickets
                .insert("tkt-live-e".into(), ("worker-e".into(), APP_ID_A3));
            let reply_live = json!({
                "request": req_live["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-e", "appId": APP_ID_A3,
                "created": c_live, "leaseSeq": seq_live,
                "sessionGeneration": "gen-101", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 2
            });
            server_stdout
                .write_all(format!("{reply_live}\n").as_bytes())
                .await
                .unwrap();
            live_task.await.unwrap().unwrap();

            // Duplicate acquire for live owner is cancelled.
            let mut dup_fut = Box::pin(broker.acquire_game_with_deadline(
                "worker-e",
                sid,
                APP_ID_A3,
                IDENTITY_A3,
                2,
                Duration::from_secs(5),
            ));
            let line_dup = tokio::select! {
                _ = &mut dup_fut => panic!("dup acquire should wait"),
                l = tokio::time::timeout(Duration::from_secs(2), stdin_lines.next_line()) => {
                    l.unwrap().unwrap().unwrap()
                }
            };
            let req_dup: Value = serde_json::from_str(&line_dup).unwrap();
            drop(dup_fut);

            let (c_dup, seq_dup) = native.acquire_game("worker-e", APP_ID_A3);
            assert!(!c_dup && seq_dup == 2);
            let reply_dup = json!({
                "request": req_dup["request"], "op": "acquire-game", "ok": true, "steamId": sid,
                "clientId": "worker-e", "appId": APP_ID_A3,
                "created": c_dup, "leaseSeq": seq_dup,
                "sessionGeneration": "gen-101", "networkRevision": 2,
                "activeAppIds": [APP_ID_A3], "activeTicketCount": 2
            });
            server_stdout
                .write_all(format!("{reply_dup}\n").as_bytes())
                .await
                .unwrap();

            assert!(
                tokio::time::timeout(Duration::from_millis(150), stdin_lines.next_line())
                    .await
                    .is_err(),
                "live owner's cancelled duplicate acquire MUST be a strict NO-OP"
            );
            assert_eq!(
                native
                    .active_lease_seq
                    .get(&("worker-e".into(), APP_ID_A3))
                    .copied(),
                Some(2)
            );
            assert!(native.active_tickets.contains_key("tkt-live-e"));
        }
    }

    #[tokio::test]
    async fn failed_respawn_candidate_late_eof_does_not_clear_healthy_successor_active_epoch() {
        let mirror = Arc::new(Mutex::new(MirrorState::default()));
        let allowed_mirror = Arc::new(Mutex::new(BTreeMap::new()));
        let (disconnect_tx, mut disconnect_rx) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let process_epoch = Arc::new(AtomicU64::new(1));
        let sid = "76561198000000102";
        let net = json!({ "revision": 5, "mode": "proxy", "proxy": { "uri": "http://127.0.0.1:54102/" } });

        // 1. Initial healthy handle A attaches at epoch 1, then hits EOF -> active_epoch=None, process_epoch=2.
        let (client_stdin_a, _server_stdin_a) = tokio::io::duplex(8 * 1024);
        let (mut server_stdout_a, client_stdout_a) = tokio::io::duplex(8 * 1024);
        let ready = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
        server_stdout_a
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();
        let handle_a = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin_a),
            client_stdout_a,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        assert_eq!(handle_a.process_epoch, 1);
        assert_eq!(mirror.lock().unwrap().active_epoch, Some(1));

        drop(server_stdout_a);
        for _ in 0..100 {
            if handle_a.eof.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(handle_a.eof.load(Ordering::Acquire));
        assert_eq!(mirror.lock().unwrap().active_epoch, None);
        assert_eq!(process_epoch.load(Ordering::Acquire), 2);

        // 2. Failed respawn candidate B allocates unique epoch 2 and times out waiting for ready,
        //    while its stdout pipe (`server_stdout_b`) stays open until AFTER successor C attaches!
        let (client_stdin_b, _server_stdin_b) = tokio::io::duplex(8 * 1024);
        let (server_stdout_b, client_stdout_b) = tokio::io::duplex(8 * 1024);
        let err_b = SharedSteamBroker::attach_live_streams_with_options(
            None,
            None,
            Box::new(client_stdin_b),
            client_stdout_b,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
            false,
            Duration::from_millis(60),
        )
        .await
        .err()
        .expect("candidate B must fail ready timeout");
        assert!(err_b.to_string().contains("timed out"));
        assert_eq!(mirror.lock().unwrap().active_epoch, None);

        // 3. Healthy successor C spawns and gets unique monotonic epoch 3 (`3 != 2`), becomes ready,
        //    and sets `active_epoch = Some(3)` and `process_epoch = 3`.
        let (client_stdin_c, server_stdin_c) = tokio::io::duplex(16 * 1024);
        let (mut server_stdout_c, client_stdout_c) = tokio::io::duplex(16 * 1024);
        server_stdout_c
            .write_all(format!("{ready}\n").as_bytes())
            .await
            .unwrap();
        let handle_c = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(client_stdin_c),
            client_stdout_c,
            Arc::clone(&mirror),
            Arc::clone(&allowed_mirror),
            disconnect_tx.clone(),
            Arc::clone(&process_epoch),
        )
        .await
        .unwrap();
        assert_eq!(handle_c.process_epoch, 3);
        assert_eq!(mirror.lock().unwrap().active_epoch, Some(3));
        assert_eq!(process_epoch.load(Ordering::Acquire), 3);

        // 4. NOW failed candidate B's stdout finally hits EOF AFTER C is ready & attached!
        drop(server_stdout_b);
        tokio::time::sleep(Duration::from_millis(60)).await;

        // C's `active_epoch` and `process_epoch` MUST stay completely intact, with ZERO disconnect events!
        assert_eq!(
            mirror.lock().unwrap().active_epoch,
            Some(3),
            "late EOF from failed candidate B (epoch 2) MUST NOT clear healthy successor C's active_epoch (3)"
        );
        assert_eq!(process_epoch.load(Ordering::Acquire), 3);
        assert!(
            disconnect_rx.try_recv().is_err(),
            "late EOF from failed candidate B MUST NOT broadcast disconnect"
        );

        // 5. Connect ACK on healthy successor C MUST be adopted cleanly!
        let broker = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: None,
                current: RwLock::new(Arc::clone(&handle_c)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch: Arc::clone(&process_epoch),
                mirror: Arc::clone(&mirror),
                allowed_mirror,
                registered_games: Mutex::new(BTreeMap::new()),
            }))),
            disconnect_tx,
        };
        let mut stdin_c_lines = BufReader::new(server_stdin_c).lines();
        let conn_task = tokio::spawn({
            let broker = broker.clone();
            let net = net.clone();
            async move {
                broker
                    .connect_live_with_route_deadline(
                        sid,
                        "acct102",
                        "rtok",
                        "ext1-hkg1.steamserver.net:443",
                        Some(net),
                        Some("fp-102"),
                        Duration::from_secs(5),
                    )
                    .await
            }
        });
        let req_line = tokio::time::timeout(Duration::from_secs(2), stdin_c_lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let req_val: Value = serde_json::from_str(&req_line).unwrap();
        let reply = json!({
            "request": req_val["request"], "op": "connect", "ok": true, "reused": false,
            "steamId": sid, "sessionGeneration": "gen-c-102", "takeoverSeq": 0,
            "networkRevision": 5, "endpoint": "ext1-hkg1.steamserver.net:443",
            "proxyFingerprint": "fp-102", "activeAppIds": [], "activeTicketCount": 0
        });
        server_stdout_c
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .unwrap();

        let (gen_id, reused) = conn_task
            .await
            .unwrap()
            .expect("connect ACK on healthy successor C MUST adopt cleanly");
        assert_eq!(gen_id, "gen-c-102");
        assert!(!reused);
        assert!(broker
            .snapshot_sessions()
            .iter()
            .any(|s| s.steam_id == sid && s.connected && s.session_generation == "gen-c-102"));

        // 6. Also verify `respawn_if_eof` failing during `register-game` replay (candidate D)
        //    followed by healthy successor E: late EOF of D MUST NOT clear E's active_epoch!
        let mirror2 = Arc::new(Mutex::new(MirrorState::default()));
        let allowed2 = Arc::new(Mutex::new(BTreeMap::new()));
        let (disc_tx2, mut disc_rx2) = broadcast::channel(DISCONNECT_CHANNEL_CAPACITY);
        let epoch2 = Arc::new(AtomicU64::new(1));

        let (cs_a2, _ss_a2) = tokio::io::duplex(8 * 1024);
        let (mut so_a2, co_a2) = tokio::io::duplex(8 * 1024);
        so_a2.write_all(format!("{ready}\n").as_bytes()).await.unwrap();
        let h_a2 = SharedSteamBroker::attach_live_streams(
            None,
            None,
            Box::new(cs_a2),
            co_a2,
            Arc::clone(&mirror2),
            Arc::clone(&allowed2),
            disc_tx2.clone(),
            Arc::clone(&epoch2),
        )
        .await
        .unwrap();

        let d_stdout_holder: Arc<Mutex<Option<tokio::io::DuplexStream>>> =
            Arc::new(Mutex::new(None));
        let e_stdin_holder: Arc<Mutex<Option<tokio::io::DuplexStream>>> =
            Arc::new(Mutex::new(None));
        let e_stdout_holder: Arc<Mutex<Option<tokio::io::DuplexStream>>> =
            Arc::new(Mutex::new(None));
        let attempt_counter = Arc::new(AtomicU64::new(0));

        let respawn_hook: TestRespawnHook = {
            let d_stdout_holder = Arc::clone(&d_stdout_holder);
            let e_stdin_holder = Arc::clone(&e_stdin_holder);
            let e_stdout_holder = Arc::clone(&e_stdout_holder);
            let attempt_counter = Arc::clone(&attempt_counter);
            Arc::new(move |m, a, dtx, ep| {
                let attempt = attempt_counter.fetch_add(1, Ordering::AcqRel);
                let d_stdout_holder = Arc::clone(&d_stdout_holder);
                let e_stdin_holder = Arc::clone(&e_stdin_holder);
                let e_stdout_holder = Arc::clone(&e_stdout_holder);
                Box::pin(async move {
                    let ready_msg = json!({ "kind": "steam-hub-broker-ready-v1", "allowedGames": [] });
                    if attempt == 0 {
                        // Candidate D: becomes ready, replies error to `register-game`, keeps stdout open!
                        let (cs, ss) = tokio::io::duplex(16 * 1024);
                        let (mut so, co) = tokio::io::duplex(16 * 1024);
                        so.write_all(format!("{ready_msg}\n").as_bytes()).await.unwrap();
                        let h = SharedSteamBroker::attach_live_streams(
                            None, None, Box::new(cs), co, m, a, dtx, ep,
                        )
                        .await?;
                        let d_stdout_holder2 = Arc::clone(&d_stdout_holder);
                        tokio::spawn(async move {
                            let mut lines = BufReader::new(ss).lines();
                            if let Ok(Some(line)) = lines.next_line().await {
                                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                                    let err_reply = json!({
                                        "request": v["request"], "ok": false,
                                        "stage": "register-game", "result": 2, "name": "FAIL"
                                    });
                                    let _ = so.write_all(format!("{err_reply}\n").as_bytes()).await;
                                }
                            }
                            // Hold D's stdout open until test drops it AFTER E is active!
                            *d_stdout_holder2.lock().unwrap() = Some(so);
                        });
                        Ok(h)
                    } else {
                        // Candidate E: becomes ready, replies ok to `register-game`, stays healthy!
                        let (cs, ss) = tokio::io::duplex(16 * 1024);
                        let (mut so, co) = tokio::io::duplex(16 * 1024);
                        so.write_all(format!("{ready_msg}\n").as_bytes()).await.unwrap();
                        let h = SharedSteamBroker::attach_live_streams(
                            None, None, Box::new(cs), co, m, a, dtx, ep,
                        )
                        .await?;
                        let mut lines = BufReader::new(ss).lines();
                        // Spawn responder for register-game, then return streams to test.
                        let (done_tx, done_rx) = oneshot::channel();
                        tokio::spawn(async move {
                            if let Ok(Some(line)) = lines.next_line().await {
                                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                                    let ok_reply = json!({
                                        "request": v["request"], "ok": true,
                                        "allowedGames": [{ "AppId": 999999, "Identity": "test-game" }]
                                    });
                                    let _ = so.write_all(format!("{ok_reply}\n").as_bytes()).await;
                                }
                            }
                            let _ = done_tx.send((lines.into_inner().into_inner(), so));
                        });
                        tokio::spawn(async move {
                            if let Ok((ss_back, so_back)) = done_rx.await {
                                *e_stdin_holder.lock().unwrap() = Some(ss_back);
                                *e_stdout_holder.lock().unwrap() = Some(so_back);
                            }
                        });
                        Ok(h)
                    }
                })
            })
        };

        let mut reg_games = BTreeMap::new();
        let mut owners = BTreeSet::new();
        owners.insert("worker-reg".to_string());
        reg_games.insert(999999u32, ("test-game".to_string(), owners));

        let broker2 = SharedSteamBroker {
            backend: Arc::new(Backend::Live(Arc::new(LiveBackend {
                config: None,
                test_respawn_hook: Some(respawn_hook),
                current: RwLock::new(Arc::clone(&h_a2)),
                lifecycle_lock: AsyncMutex::new(()),
                shutting_down: AtomicBool::new(false),
                process_epoch: Arc::clone(&epoch2),
                mirror: Arc::clone(&mirror2),
                allowed_mirror: allowed2,
                registered_games: Mutex::new(reg_games),
            }))),
            disconnect_tx: disc_tx2,
        };

        // Kill A2 -> EOF -> attempt 1 (D) fails register-game -> attempt 2 (E) succeeds!
        drop(so_a2);
        for _ in 0..100 {
            if h_a2.eof.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(broker2.respawn_if_eof().await.is_err(), "candidate D must fail register-game");
        assert_eq!(mirror2.lock().unwrap().active_epoch, None);
        assert!(broker2.respawn_if_eof().await.unwrap(), "candidate E must succeed respawn");
        let e_epoch = broker2.process_epoch();
        assert_eq!(e_epoch, 3);
        assert_eq!(mirror2.lock().unwrap().active_epoch, Some(3));

        // Now drop D's stdout AFTER E is active!
        for _ in 0..50 {
            if d_stdout_holder.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(d_stdout_holder.lock().unwrap().take());
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert_eq!(
            mirror2.lock().unwrap().active_epoch,
            Some(3),
            "late EOF from register-game-failed candidate D MUST NOT clear E's active_epoch"
        );
        assert_eq!(broker2.process_epoch(), 3);
        assert!(disc_rx2.try_recv().is_err());
    }

    #[tokio::test]
    async fn empty_webapi_identity_registers_enforces_conflicts_and_acquires_presence_and_ticket() {
        let broker = SharedSteamBroker::synthetic();
        const APP_ID_BOS: u32 = 5_367_810;
        let sid = "76561198000000777";

        // Cannot overwrite existing non-empty A3 identity with empty identity.
        assert!(matches!(
            broker.register_game("worker-evil", APP_ID_A3, "").await,
            Err(BrokerError::ConflictingGameIdentity(APP_ID_A3))
        ));

        // Register BoS with empty identity (`GetAuthTicketForWebApi(null)`).
        broker
            .register_game("worker-bos-g1", APP_ID_BOS, "")
            .await
            .expect("empty identity registration succeeds");
        assert_eq!(
            broker.registered_games().get(&APP_ID_BOS).map(String::as_str),
            Some("")
        );

        // Conflicting non-empty identity for the same appId must be rejected.
        assert!(matches!(
            broker
                .register_game("worker-bos-bad", APP_ID_BOS, "spoofed")
                .await,
            Err(BrokerError::ConflictingGameIdentity(APP_ID_BOS))
        ));

        // Acquire presence & ticket with matching empty identity succeeds; non-empty rejected.
        assert!(matches!(
            broker
                .acquire_game("worker-bos-g1", sid, APP_ID_BOS, "non-empty", 1)
                .await,
            Err(BrokerError::DisallowedGame(APP_ID_BOS, _))
        ));
        let pres = broker
            .acquire_game("worker-bos-g1", sid, APP_ID_BOS, "", 1)
            .await
            .expect("acquire_game with empty identity succeeds");
        assert!(pres.active_app_ids.contains(&APP_ID_BOS));

        let tkt = broker
            .acquire_ticket("worker-bos-g1", sid, APP_ID_BOS, "", false, 1)
            .await
            .expect("acquire_ticket with empty identity succeeds");
        assert_eq!(tkt.app_id, APP_ID_BOS);
        assert_eq!(tkt.identity, "");
        assert!(!tkt.ticket_b64.is_empty());

        broker
            .release_ticket("worker-bos-g1", sid, &tkt.lease, 1)
            .await
            .expect("release_ticket succeeds");
        broker
            .unregister_game("worker-bos-g1", APP_ID_BOS)
            .await
            .expect("unregister_game succeeds");
        assert!(!broker.registered_games().contains_key(&APP_ID_BOS));
    }

    #[tokio::test]
    async fn inventory_chunk_accumulator_reassembles_and_rejects_corruption() {
        let mut acc = InventoryChunkAccumulator::default();
        let part0 = base64::engine::general_purpose::STANDARD.encode(b"[{\"id\":\"1\"},");
        let part1 = base64::engine::general_purpose::STANDARD.encode(b"{\"id\":\"2\"}]");
        // Out-of-order arrival still reassembles deterministically in index order.
        acc.push(Some(1), Some(&part1));
        acc.push(Some(0), Some(&part0));
        let joined = acc.finish(2, 23).expect("valid 2-chunk reassembly");
        assert_eq!(joined, "[{\"id\":\"1\"},{\"id\":\"2\"}]");

        // Duplicate index is rejected fail-closed.
        let mut dup = InventoryChunkAccumulator::default();
        dup.push(Some(0), Some(&part0));
        dup.push(Some(0), Some(&part0));
        assert!(dup.finish(2, 24).is_err());

        // Missing chunk or byte mismatch is rejected fail-closed.
        let mut gap = InventoryChunkAccumulator::default();
        gap.push(Some(0), Some(&part0));
        gap.push(Some(2), Some(&part1));
        assert!(gap.finish(2, 23).is_err());

        // Synthetic query_steam_inventory enforces registered (app_id, identity).
        let broker = SharedSteamBroker::synthetic();
        const APP_ID_BOS: u32 = 5_367_810;
        assert!(matches!(
            broker
                .query_steam_inventory("w-bos", "76561198000000101", "acct", APP_ID_BOS, "", 1)
                .await,
            Err(BrokerError::DisallowedGame(APP_ID_BOS, _))
        ));
        broker
            .register_game("w-bos", APP_ID_BOS, "")
            .await
            .unwrap();
        assert!(matches!(
            broker
                .query_steam_inventory("w-bos", "76561198000000101", "acct", APP_ID_BOS, "wrong", 1)
                .await,
            Err(BrokerError::DisallowedGame(APP_ID_BOS, _))
        ));
        let snap = broker
            .query_steam_inventory("w-bos", "76561198000000101", "acct", APP_ID_BOS, "", 1)
            .await
            .expect("registered BoS inventory query ok");
        assert_eq!(snap.app_id, APP_ID_BOS);
        assert_eq!(snap.item_json, "[]");
        assert_eq!(snap.inventory_bytes, 2);
    }
}
