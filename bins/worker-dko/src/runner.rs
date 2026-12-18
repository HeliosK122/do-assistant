//! Per-account async execution loop for Dungekon Online (`AppID 5639130`).
//!
//! Safety & Resilience Invariants:
//! - RAII `TicketLeaseGuard` guarantees no acquired Steam WebAPI ticket lease is ever leaked
//!   even on panic, task abort, or invalid-base64 decode failure; `drain_pending_ticket_releases`
//!   pops one item at a time so cancellation mid-batch never drops unprocessed leases.
//! - Presence and per-account proxy leases (`lease.healthy` verified) are acquired and refreshed
//!   inside the resilient loop (re-leased after proxy transport errors); `--allow-host-tun` is
//!   passed explicitly to `DkoBackendConfig`.
//! - Auth (`!has_token`) and character bootstrap (`ledger.is_none`) are decoupled so transient
//!   `/auth/terms`, `/char/select`, or `/char/create` failures recover cleanly without zombification.
//! - Before dispatching `POST /op (auction_upload)`, a pre-dispatch `BlockedUnknownRecord`
//!   write-intent fence is persisted atomically via Win32 `MoveFileExW` (fail-closed before wire
//!   on any I/O error) and cleared ONLY after a definite server outcome; while `blocked_unknown`
//!   is latched, both exports and gameplay `/sync` ticks pause so stale `seq`/hash segments are
//!   never submitted.

use crate::fence::{load_fence, save_fence, BlockedUnknownRecord, DkoAccountFence};
use crate::ipc_client::{sanitize_error_text, CoreIpcClient};
use crate::policy::{
    extract_auction_list_iids, parse_shop_license, plan_maintenance_intents_with_prices,
    select_steam_export_candidate, StageFarmTracker,
};
use crate::telemetry::{now_utc_ms_u64, CachedPriceSnapshot, DkoAccountSnap};
use dko_backend::{
    DkoBackendClient, DkoBackendConfig, DkoBackendError, LocalProxyEndpoint, OpOutcome,
    SelectResponse,
};
use dko_protocol::constants::{DEFAULT_TERMS_VER, SEG_TICKS, TICK_MS};
use dko_protocol::{NetClientState, Segment, StandingWire};
use dko_sim::{CombatPacer, DkoLedger};
use platform_ipc::{
    AssignedAccountInfo, DkoSimStepRequest, MarketEnqueueRequest, APP_ID_DKO,
};
use rand::RngCore;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

pub type PendingTicketReleases = Arc<StdMutex<VecDeque<(String, String)>>>;

/// RAII guard ensuring an acquired Steam WebAPI ticket lease is queued for release on `Drop`
/// unless explicitly disarmed after confirmed release.
struct TicketLeaseGuard {
    pending: PendingTicketReleases,
    steam_id: String,
    lease: Option<String>,
}

impl TicketLeaseGuard {
    fn new(pending: PendingTicketReleases, steam_id: String, lease: String) -> Self {
        Self {
            pending,
            steam_id,
            lease: Some(lease),
        }
    }

    fn lease_str(&self) -> &str {
        self.lease.as_deref().unwrap_or("")
    }

    fn disarm(&mut self) {
        self.lease = None;
    }
}

impl Drop for TicketLeaseGuard {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            queue_pending_ticket_release(&self.pending, &self.steam_id, &lease);
        }
    }
}

#[derive(Debug, Clone)]
pub struct DkoRunnerOptions {
    pub server_base_url: String,
    pub build: String,
    pub client_hash: String,
    pub worker_data_dir: Option<PathBuf>,
    pub allow_loopback: bool,
    pub allow_host_tun: bool,
    pub enable_live_session: bool,
    pub enable_live_gameplay: bool,
    pub enable_live_export: bool,
    pub enable_manual_trade_house: bool,
    pub trade_queues: Option<crate::trade_house::TradeOrderQueues>,
    pub allow_char_create: bool,
    pub default_class: String,
    pub min_export_value_minor: i64,
    pub market_currency: u32,
    pub synthetic_demo_market: bool,
    pub step_interval_ms: u64,
    pub max_cycles: Option<u64>,
    pub request_timeout_ms: u64,
    pub op_timeout_ms: u64,
}

fn now_unix_s() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn update_snap(
    snaps: &Arc<RwLock<BTreeMap<String, DkoAccountSnap>>>,
    steam_id: &str,
    f: impl FnOnce(&mut DkoAccountSnap),
) {
    let mut guard = snaps.write().unwrap_or_else(|e| e.into_inner());
    let entry = guard.entry(steam_id.to_string()).or_default();
    f(entry);
}

fn queue_pending_ticket_release(pending: &PendingTicketReleases, steam_id: &str, lease: &str) {
    if lease.trim().is_empty() {
        return;
    }
    let mut guard = pending.lock().unwrap_or_else(|e| e.into_inner());
    guard.push_back((steam_id.to_string(), lease.to_string()));
}

/// Cancel-safe pending ticket drainer: pops one lease at a time and protects it with a
/// `TicketLeaseGuard` across `.await` so `tokio::select!` / timeout cancellation never drops leases.
pub async fn drain_pending_ticket_releases(ipc: &CoreIpcClient, pending: &PendingTicketReleases) {
    let max_items = { pending.lock().unwrap_or_else(|e| e.into_inner()).len() };
    for _ in 0..max_items {
        let next = {
            pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front()
        };
        let Some((sid, lease)) = next else {
            break;
        };
        let mut guard = TicketLeaseGuard::new(Arc::clone(pending), sid.clone(), lease.clone());
        if ipc.release_ticket_with_retry(&sid, &lease).await {
            guard.disarm();
        }
    }
}

async fn sleep_or_stop(stop_rx: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    if *stop_rx.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = stop_rx.changed() => true,
        _ = tokio::time::sleep(dur) => *stop_rx.borrow(),
    }
}

fn random_rid_prefix() -> [u8; 6] {
    let mut buf = [0u8; 6];
    rand::thread_rng().fill_bytes(&mut buf);
    buf
}

const CHAR_SLOTS: usize = 7;
const FREE_CLASSES: [&str; 3] = ["knight", "ranger", "mage"];
const MAX_NAME_CREATE_ATTEMPTS: u32 = 12;

fn steam_id_mix(steam_id: &str, salt: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    for b in steam_id.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^ (h >> 33)
}

/// Generates an organic fantasy RPG hero name (`<= 14` ASCII chars, zero `NameFilter` hits)
/// deterministically derived from `(steam_id, attempt)` so `name_taken` retries cleanly.
pub(crate) fn make_organic_hero_name(steam_id: &str, attempt: u32) -> String {
    const PREFIXES: &[&str] = &[
        "Ald", "Bram", "Cael", "Dorn", "Elow", "Fenn", "Garr", "Hald", "Ivor", "Jora",
        "Kael", "Lira", "Maren", "Nolan", "Orin", "Perr", "Quin", "Ronan", "Sera", "Talen",
        "Ulric", "Varen", "Wren", "Yorik", "Zane", "Rowan", "Torin", "Bryn", "Cora", "Dax",
        "Elara", "Flint",
    ];
    const SUFFIXES: &[&str] = &[
        "ar", "en", "is", "or", "yn", "eth", "ik", "on", "an", "el",
        "os", "ir", "al", "in", "ul", "as", "eo", "um", "ai", "ov",
    ];
    const TAILS: &[&str] = &[
        "vale", "ward", "crest", "brook", "thorn", "stone", "wind", "forge",
        "helm", "blade", "spark", "frost", "ash", "oak", "pine", "reed",
    ];
    let h = steam_id_mix(steam_id, u64::from(attempt).wrapping_add(1));
    let pre = PREFIXES[(h as usize) % PREFIXES.len()];
    let suf = SUFFIXES[((h >> 8) as usize) % SUFFIXES.len()];
    let candidate = if attempt == 0 {
        let tail = TAILS[((h >> 16) as usize) % TAILS.len()];
        let combined = format!("{pre}{tail}");
        if combined.len() <= 14 {
            combined
        } else {
            format!("{pre}{suf}")
        }
    } else {
        let num = ((h >> 24) % 89) + 11; // 11..=99
        format!("{pre}{suf}{num}")
    };
    candidate.chars().take(14).collect()
}

/// Resolves the free starter class (`knight`, `ranger`, `mage`). Supports `"auto"` to
/// deterministically diversify across all 3 free starter classes per SteamID.
pub(crate) fn resolve_create_class(default_class: &str, steam_id: &str) -> String {
    let trimmed = default_class.trim().to_ascii_lowercase();
    if trimmed == "auto" {
        let idx = (steam_id_mix(steam_id, 0x434c_5300) as usize) % FREE_CLASSES.len();
        return FREE_CLASSES[idx].to_string();
    }
    if FREE_CLASSES.contains(&trimmed.as_str()) {
        trimmed
    } else {
        "knight".to_string()
    }
}

fn is_occupied_char_entry(c: &Value) -> bool {
    let Some(obj) = c.as_object() else {
        return false;
    };
    if obj.get("empty").and_then(Value::as_bool).unwrap_or(false) {
        return false;
    }
    let has_cls = obj
        .get("cls")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    let lvl = obj
        .get("lvl")
        .or_else(|| obj.get("level"))
        .and_then(dko_protocol::json_as_i64)
        .unwrap_or(0);
    has_cls && lvl > 0
}

/// Finds the first occupied character slot in Godot's 7-slot `chars` array (`[null, {...}, ...]`),
/// honoring explicit `"slot"` if present or falling back to array index `0..CHAR_SLOTS`.
pub(crate) fn find_existing_char_slot(chars: &[Value]) -> Option<i64> {
    for (idx, c) in chars.iter().enumerate() {
        if is_occupied_char_entry(c) {
            let slot = c
                .get("slot")
                .and_then(dko_protocol::json_as_i64)
                .filter(|&s| (0..CHAR_SLOTS as i64).contains(&s))
                .unwrap_or(idx as i64);
            return Some(slot);
        }
    }
    None
}

/// Finds the first empty character slot (`0..CHAR_SLOTS`) for `POST /char/create`.
pub(crate) fn find_first_empty_slot(chars: &[Value]) -> Option<i64> {
    for idx in 0..CHAR_SLOTS {
        match chars.get(idx) {
            None => return Some(idx as i64),
            Some(c) if !is_occupied_char_entry(c) => return Some(idx as i64),
            _ => {}
        }
    }
    None
}

fn make_synthetic_demo_asset_id(steam_id: &str) -> String {
    let tail: String = steam_id
        .chars()
        .filter(|c| c.is_ascii_digit())
        .rev()
        .take(8)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{APP_ID_DKO}{}", if tail.is_empty() { "00000001" } else { &tail })
}

/// Wall-clock safety cushion (ms) added on top of real simulation time (`SEG_TICKS * TICK_MS`)
/// so a live `/sync` segment is never submitted even 1 tick ahead of server wall-clock time.
const WALL_CLOCK_PACE_CUSHION_MS: u64 = 250;

/// Tracks the monotonic wall-clock anchor paired with the adopted server `tick`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SimClockAnchor {
    pub anchored_at: Instant,
    pub anchored_tick: u64,
}

impl SimClockAnchor {
    pub(crate) fn now_at(tick: u64) -> Self {
        Self {
            anchored_at: Instant::now(),
            anchored_tick: tick,
        }
    }

    /// Computes remaining wall-clock milliseconds to wait before advancing to `target_tick`.
    pub(crate) fn remaining_wait_ms(&self, target_tick: u64, now: Instant) -> u64 {
        let elapsed_ms = now.saturating_duration_since(self.anchored_at).as_millis() as u64;
        let ticks_ahead = target_tick.saturating_sub(self.anchored_tick);
        let required_ms = ticks_ahead
            .saturating_mul(TICK_MS)
            .saturating_add(WALL_CLOCK_PACE_CUSHION_MS);
        required_ms.saturating_sub(elapsed_ms)
    }
}

/// Sliding window duration (seconds) for counting benign `out_of_order` resyncs.
pub(crate) const OUT_OF_ORDER_WINDOW_SECS: i64 = 600;
/// Maximum benign zero-strike `out_of_order` resyncs allowed within `OUT_OF_ORDER_WINDOW_SECS` before tripping.
pub(crate) const OUT_OF_ORDER_TRIP_THRESHOLD: usize = 5;

/// Tracks recent zero-strike `out_of_order` resync timestamps per account so transient
/// server restarts / rolling deploys self-heal via `adopt_into_runtime`, while persistent
/// sequence desynchronization still fails closed and halts the account.
#[derive(Debug, Clone, Default)]
pub(crate) struct OutOfOrderTracker {
    recent_unix_s: VecDeque<i64>,
}

impl OutOfOrderTracker {
    pub(crate) fn record(&mut self, now_unix_s: i64) -> usize {
        let cutoff = now_unix_s.saturating_sub(OUT_OF_ORDER_WINDOW_SECS);
        while self.recent_unix_s.front().is_some_and(|&ts| ts < cutoff) {
            self.recent_unix_s.pop_front();
        }
        self.recent_unix_s.push_back(now_unix_s);
        self.recent_unix_s.len()
    }
}

/// Fail-closed anti-ban circuit breaker for live DKO gameplay:
/// - Immediately trips on ANY non-zero `standing` penalty (`strikes > 0` or rank/trade restriction).
/// - Immediately trips on ANY non-`out_of_order` server `resync` (e.g. `mismatch`, `clock`, etc.).
/// - Allows isolated zero-strike `out_of_order` resyncs (typically caused by server rolling restarts
///   or lost-ACK segment retries) to self-heal via adopted `resync`, tripping fail-closed if
///   `recent_out_of_order_count >= OUT_OF_ORDER_TRIP_THRESHOLD` within `OUT_OF_ORDER_WINDOW_SECS`.
pub(crate) fn anti_ban_trip_reason(
    resync_triggered: bool,
    reject_reason: Option<&str>,
    standing: Option<&StandingWire>,
    recent_out_of_order_count: usize,
) -> Option<String> {
    if let Some(st) = standing {
        let strikes = st.strikes.unwrap_or(0);
        let rank_restricted = st.rank.is_some_and(|v| v != 0);
        let trade_restricted = st.trade.is_some_and(|v| v != 0);
        if strikes > 0 || rank_restricted || trade_restricted {
            let reason_tag = reject_reason.unwrap_or("none");
            return Some(format!(
                "anti_ban_circuit_breaker: standing strikes={strikes} rank={:?} trade={:?} reject={reason_tag}",
                st.rank, st.trade
            ));
        }
    }
    if resync_triggered {
        let reason_tag = reject_reason.unwrap_or("out_of_sync");
        if reason_tag == "out_of_order" {
            if recent_out_of_order_count >= OUT_OF_ORDER_TRIP_THRESHOLD {
                return Some(format!(
                    "anti_ban_circuit_breaker: repeated_out_of_order(count={recent_out_of_order_count}/{OUT_OF_ORDER_WINDOW_SECS}s)"
                ));
            }
            return None;
        }
        return Some(format!(
            "anti_ban_circuit_breaker: server_resync(reason={reason_tag})"
        ));
    }
    None
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OracleSessionState {
    adopt_epoch: u64,
    raw_state_json: Option<String>,
}

pub(crate) fn adopt_into_runtime(
    ledger: &mut Option<DkoLedger>,
    nc: &mut NetClientState,
    sel: &SelectResponse,
    pacer: &mut CombatPacer,
    clock_anchor: &mut Option<SimClockAnchor>,
    oracle_state: &mut OracleSessionState,
) {
    let now_s = now_unix_s();
    match ledger {
        Some(l) if nc.slot >= 0 && nc.slot == sel.slot => {
            l.load_state(sel.state.clone());
            l.now = sel.now;
        }
        _ => {
            let mut l = DkoLedger::from_state(sel.state.clone());
            l.now = sel.now;
            *ledger = Some(l);
        }
    }
    let tick = ledger.as_ref().map(|l| l.tick().max(0) as u64).unwrap_or(0);
    nc.adopt(sel, tick, now_s);
    pacer.next_action_tick = tick as i64;
    *clock_anchor = Some(SimClockAnchor::now_at(tick));
    oracle_state.adopt_epoch = oracle_state.adopt_epoch.saturating_add(1);
    oracle_state.raw_state_json = sel.raw_state_json.clone();
}

/// Persists a lightweight read-only index of skill/support stones (`slot == "stone"`) and rare items
/// (`rar >= 3`, `kon`, `bl` charms, `ancient`, `shiny`) to `<worker_data_dir>/<steam_id>/rare-items.json`
/// strictly when its serialized payload changes (zero disk churn during steady-state farming).
fn sync_rare_items_index(
    worker_data_dir: Option<&std::path::Path>,
    steam_id: &str,
    ledger: &DkoLedger,
    last_written: &mut Option<String>,
) {
    let Some(base) = worker_data_dir else {
        return;
    };
    let mut stones: Vec<Value> = Vec::new();
    let mut rares: Vec<Value> = Vec::new();
    let mut collect_item = |container: &str, it: &Value| {
        let Some(obj) = it.as_object() else {
            return;
        };
        let slot = obj.get("slot").and_then(Value::as_str).unwrap_or("");
        let sg = obj.get("sg").and_then(Value::as_str).unwrap_or("");
        let rar = obj.get("rar").and_then(Value::as_i64).unwrap_or(0);
        let is_kon = obj.get("kon").and_then(Value::as_str).is_some_and(|s| !s.is_empty());
        let is_bl = obj.get("bl").and_then(Value::as_str).is_some_and(|s| !s.is_empty());
        let ancient = obj.get("ancient").and_then(Value::as_bool).unwrap_or(false);
        let shiny = dko_sim::items::is_shiny(it);
        if slot == "stone" || !sg.is_empty() {
            stones.push(serde_json::json!({
                "container": container,
                "id": obj.get("id").and_then(Value::as_i64).unwrap_or(0),
                "sg": sg,
                "gq": obj.get("gq").and_then(Value::as_i64).unwrap_or(0),
                "gl": obj.get("gl").and_then(Value::as_i64).unwrap_or(1),
                "rar": rar,
                "lock": obj.get("lock").and_then(Value::as_bool).unwrap_or(false),
                "tradable": dko_sim::items::steam_tradable(it),
            }));
        } else if is_kon || is_bl || ancient || shiny || rar >= 3 {
            rares.push(serde_json::json!({
                "container": container,
                "id": obj.get("id").and_then(Value::as_i64).unwrap_or(0),
                "slot": slot,
                "base": obj.get("base").and_then(Value::as_str).unwrap_or(""),
                "kon": obj.get("kon").and_then(Value::as_str).unwrap_or(""),
                "bl": obj.get("bl").and_then(Value::as_str).unwrap_or(""),
                "ilvl": obj.get("ilvl").and_then(Value::as_i64).unwrap_or(0),
                "rar": rar,
                "ancient": ancient,
                "shiny": shiny,
                "tradable": dko_sim::items::steam_tradable(it),
            }));
        }
    };

    for (key, label) in [
        ("inv", "inv"),
        ("stash", "stash"),
        ("sbag", "sbag"),
        ("loot", "loot"),
    ] {
        if let Some(arr) = ledger.st.get(key).and_then(Value::as_array) {
            for it in arr {
                collect_item(label, it);
            }
        }
    }
    if let Some(gems) = ledger.st["hero"].get("gems").and_then(Value::as_array) {
        for slot_entry in gems {
            if let Some(g) = slot_entry.get("g") {
                collect_item("hero.gems.g", g);
            }
            if let Some(sups) = slot_entry.get("sup").and_then(Value::as_array) {
                for sup in sups {
                    collect_item("hero.gems.sup", sup);
                }
            }
        }
    }

    let doc = serde_json::json!({
        "steamId": steam_id,
        "hero": ledger.st["hero"]["name"].as_str().unwrap_or(""),
        "cls": ledger.st["hero"]["cls"].as_str().unwrap_or(""),
        "lvl": ledger.st["hero"]["lvl"].as_i64().unwrap_or(1),
        "zone": ledger.st["zone"].as_i64().unwrap_or(1),
        "depth": ledger.st["depth"].as_i64().unwrap_or(1),
        "diff": ledger.st["diff"].as_i64().unwrap_or(0),
        "invCount": ledger.st["inv"].as_array().map(Vec::len).unwrap_or(0),
        "stashCount": ledger.st["stash"].as_array().map(Vec::len).unwrap_or(0),
        "sbagCount": ledger.st["sbag"].as_array().map(Vec::len).unwrap_or(0),
        "stones": stones,
        "rares": rares,
    });
    let Ok(serialized) = serde_json::to_string(&doc) else {
        return;
    };
    if last_written.as_deref() == Some(serialized.as_str()) {
        return;
    }
    let dir = base.join(steam_id);
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let tmp = dir.join("rare-items.json.tmp");
    let dst = dir.join("rare-items.json");
    if std::fs::write(&tmp, serialized.as_bytes()).is_ok()
        && std::fs::rename(&tmp, &dst).is_ok()
    {
        *last_written = Some(serialized);
    }
}

#[allow(clippy::too_many_arguments)]
fn refresh_snap_from_ledger(
    snaps: &Arc<RwLock<BTreeMap<String, DkoAccountSnap>>>,
    steam_id: &str,
    ledger: &DkoLedger,
    nc: &NetClientState,
    slot: i64,
    segments_synced: u64,
    resync_count: u64,
    exported_count: u64,
) {
    let hero_name = ledger.st["hero"]["name"]
        .as_str()
        .unwrap_or("")
        .to_string();
    let cls = ledger.st["hero"]["cls"]
        .as_str()
        .unwrap_or("knight")
        .to_string();
    let lvl = ledger.st["hero"]["lvl"].as_i64().unwrap_or(1);
    let diff = ledger.st["diff"].as_i64().unwrap_or(0);
    let endless = ledger.st["endless"].as_i64().unwrap_or(0);
    let zone = ledger.st["zone"].as_i64().unwrap_or(0);
    let depth = ledger.st["depth"].as_i64().unwrap_or(0);
    let phase = ledger.st["phase"].as_str().unwrap_or("").to_string();
    let kills = ledger.st["stats"]["kills"].as_i64().unwrap_or(0);
    let deaths = ledger.st["stats"]["deaths"].as_i64().unwrap_or(0);
    let adv_hold = ledger.st.get("adv_hold").and_then(Value::as_i64).unwrap_or(0);
    let equip_count = ledger.st["hero"]["equip"]
        .as_object()
        .map(|m| m.values().filter(|v| v.is_object()).count())
        .unwrap_or(0);
    let sk_spent: i64 = ledger.st["hero"]["sk"]
        .as_object()
        .map(|m| {
            m.iter()
                .filter(|(k, _)| !k.starts_with("sp_"))
                .map(|(_, v)| v.as_i64().unwrap_or(0).max(0))
                .sum()
        })
        .unwrap_or(0);
    let wtype = ledger.st["hero"]["equip"]["weapon"]["wtype"]
        .as_str()
        .unwrap_or("-");
    let diag = format!("wt={wtype}");
    let gold = ledger.st["hero"]["gold"].as_i64().unwrap_or(0);
    let inv_count = ledger.st["inv"].as_array().map(Vec::len).unwrap_or(0);
    let tick = ledger.tick().max(0) as u64;
    let strikes = nc
        .standing
        .as_ref()
        .and_then(|st| st.strikes)
        .unwrap_or(0);
    update_snap(snaps, steam_id, |s| {
        s.char_slot = Some(slot);
        s.hero_name = hero_name;
        s.char_class = cls;
        s.char_level = lvl;
        s.diff = diff;
        s.endless = endless;
        s.zone = zone;
        s.depth = depth;
        s.phase = phase;
        s.kills = kills;
        s.deaths = deaths;
        s.adv_hold = adv_hold;
        s.equip_count = equip_count;
        s.sk_spent = sk_spent;
        s.diag = diag;
        s.gold = gold;
        s.inv_count = inv_count;
        s.current_tick = tick;
        s.segments_synced = segments_synced;
        s.resync_count = resync_count;
        s.standing_strikes = strikes;
        s.exported_count = exported_count;
        s.queue_pos = None;
        s.queue_eta_s = None;
    });
}

/// Settles pending segments in `nc.outbox` before calling `POST /op`, honoring `wait_ms`
/// and breaking immediately if an iteration makes no forward progress.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn settle_outbox(
    client: &DkoBackendClient,
    nc: &mut NetClientState,
    ledger: &mut DkoLedger,
    pacer: &mut CombatPacer,
    clock_anchor: &mut Option<SimClockAnchor>,
    oracle_state: &mut OracleSessionState,
    segments_synced: &mut u64,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<bool, DkoBackendError> {
    for _ in 0..8 {
        if nc.outbox.is_empty() {
            return Ok(true);
        }
        if *stop_rx.borrow() {
            return Ok(false);
        }
        let now_ms = now_utc_ms_u64();
        if now_ms < nc.wait_until_ms {
            let wait_dur = Duration::from_millis((nc.wait_until_ms - now_ms).min(10_000));
            if sleep_or_stop(stop_rx, wait_dur).await {
                return Ok(false);
            }
        }
        let before_len = nc.outbox.len();
        let batch = nc.sync_batch();
        let ack = client.sync(&batch).await?;
        let now_ms_after = now_utc_ms_u64();
        let now_s = now_unix_s();
        let cur_tick = ledger.tick().max(0) as u64;
        let acked = ack.acks.len() as u64;
        let _ = nc.take_acks(&ack, cur_tick, now_ms_after, now_s);
        *segments_synced = segments_synced.saturating_add(acked);
        if let Some(resync_body) = ack.resync.clone() {
            let mut opt = Some(ledger.clone());
            adopt_into_runtime(&mut opt, nc, &resync_body, pacer, clock_anchor, oracle_state);
            if let Some(adopted) = opt {
                *ledger = adopted;
            }
            return Ok(false);
        }
        if nc.outbox.len() >= before_len {
            // No forward progress (server returned empty acks); stop hammering `/sync`.
            return Ok(false);
        }
    }
    Ok(nc.outbox.is_empty())
}

async fn enqueue_new_auction_iids(
    ipc: &CoreIpcClient,
    steam_id: &str,
    state: &Value,
    currency: u32,
    fence: &mut DkoAccountFence,
    worker_data_dir: Option<&std::path::Path>,
) -> u64 {
    let mut newly_enqueued = 0u64;
    for (iid, hash_name) in extract_auction_list_iids(state) {
        if fence.enqueued_iids.contains(&iid) {
            continue;
        }
        // Pass empty string when hash name is absent so `steam-core` stores NULL and
        // Stage 2 `run_market_sell` authoritatively resolves `market_hash_name` from Steam inventory.
        let req = MarketEnqueueRequest {
            worker_id: ipc.worker_id().to_string(),
            steam_id: steam_id.to_string(),
            app_id: APP_ID_DKO,
            asset_id: iid.clone(),
            market_hash_name: hash_name.unwrap_or_default(),
            target_price_minor: 0,
            currency,
        };
        if ipc.enqueue_market_asset(&req).await.is_ok() {
            fence.enqueued_iids.insert(iid);
            let _ = save_fence(worker_data_dir, steam_id, fence);
            newly_enqueued += 1;
        }
    }
    newly_enqueued
}

async fn build_backend_client_for_account(
    ipc: &CoreIpcClient,
    steam_id: &str,
    opts: &DkoRunnerOptions,
) -> Result<(DkoBackendClient, Option<String>, Option<String>), String> {
    let mut proxy_label: Option<String> = None;
    let mut proxy_exit_ip: Option<String> = None;

    let proxy_endpoint = if opts.allow_loopback {
        None
    } else {
        match ipc.fetch_proxy_lease(steam_id).await {
            Ok(lease) => {
                proxy_label = Some(lease.proxy_label.clone());
                proxy_exit_ip = Some(lease.exit_ip.clone());
                if !lease.healthy {
                    return Err("proxy_lease_unhealthy".into());
                }
                if let Some(port) = lease.local_proxy_port.filter(|&p| p > 0) {
                    Some(LocalProxyEndpoint::loopback(
                        port,
                        lease.proxy_username,
                        lease.proxy_password,
                    ))
                } else if opts.allow_host_tun {
                    None
                } else {
                    return Err("proxy_lease_missing_local_port".into());
                }
            }
            Err(e) => {
                if opts.allow_host_tun {
                    None
                } else {
                    return Err(e);
                }
            }
        }
    };

    let backend_cfg = DkoBackendConfig {
        server_base_url: opts.server_base_url.clone(),
        build: opts.build.clone(),
        client_hash: opts.client_hash.clone(),
        allow_loopback: opts.allow_loopback,
        allow_host_tun: opts.allow_host_tun,
        allow_gameplay_writes: opts.enable_live_gameplay,
        allow_export_ops: opts.enable_live_gameplay && opts.enable_live_export,
        allow_trade_house_ops: opts.enable_live_gameplay && opts.enable_manual_trade_house,
        allow_char_delete: false,
        proxy: proxy_endpoint,
        request_timeout_ms: opts.request_timeout_ms,
        op_timeout_ms: opts.op_timeout_ms,
        ..DkoBackendConfig::default()
    };

    let client = DkoBackendClient::new(backend_cfg).map_err(|e| e.to_string())?;
    Ok((client, proxy_label, proxy_exit_ip))
}

const LOCAL_PROXY_REPORT_THRESHOLD: u32 = 3;
const LOCAL_PROXY_REPORT_COOLDOWN_SECS: i64 = 300;
const TRANSPORT_CLIENT_REFRESH_STRIDE: u32 = 3;
const TRANSPORT_BACKOFF_MAX_SECS: u64 = 60;

/// Distinguishes definite local proxy bridge connection failures from upstream DO Railway outages/timeouts.
/// Upstream timeouts or remote disconnects MUST NOT trigger shared-proxy pool migration (which would churn BoS).
pub(crate) fn is_local_proxy_bridge_error(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    if lower.contains("timeout") || lower.contains("timed out") {
        return false;
    }
    lower.contains("connection refused")
        || lower.contains("os error 10061")
        || lower.contains("proxy")
        || lower.contains("socks")
        || lower.contains("tunnel")
        || lower.contains("127.0.0.1")
}

/// True when a `/sync` failure should halve `sync_chunk_limit` (HTTP 413 payload-too-large
/// or request timeout on a multi-segment batch).
pub(crate) fn should_halve_sync_chunk_on_error(err: &DkoBackendError) -> bool {
    match err {
        DkoBackendError::ServerRejected { status: 413, .. } => true,
        DkoBackendError::Transport { detail, .. } => {
            let lower = detail.to_ascii_lowercase();
            lower.contains("timeout") || lower.contains("timed out")
        }
        _ => false,
    }
}

#[derive(Debug, Default)]
pub(crate) struct TransportGuard {
    pub consecutive_transport_failures: u32,
    pub consecutive_local_proxy_failures: u32,
    pub last_proxy_report_unix_s: i64,
}

impl TransportGuard {
    pub(crate) fn record_success(&mut self) {
        self.consecutive_transport_failures = 0;
        self.consecutive_local_proxy_failures = 0;
    }

    /// Records a `DkoBackendError::Transport` failure and returns:
    /// `(should_report_proxy_to_core, should_refresh_local_client, backoff_secs)`.
    pub(crate) fn record_transport_failure(
        &mut self,
        detail: &str,
        now_s: i64,
    ) -> (bool, bool, u64) {
        self.consecutive_transport_failures = self.consecutive_transport_failures.saturating_add(1);
        let shift = (self.consecutive_transport_failures - 1).min(3);
        let backoff_secs = (8u64 << shift).min(TRANSPORT_BACKOFF_MAX_SECS);

        let local_proxy_err = is_local_proxy_bridge_error(detail);
        if local_proxy_err {
            self.consecutive_local_proxy_failures =
                self.consecutive_local_proxy_failures.saturating_add(1);
        } else {
            self.consecutive_local_proxy_failures = 0;
        }

        let should_report_proxy = local_proxy_err
            && self.consecutive_local_proxy_failures >= LOCAL_PROXY_REPORT_THRESHOLD
            && (self.last_proxy_report_unix_s == 0
                || now_s.saturating_sub(self.last_proxy_report_unix_s)
                    >= LOCAL_PROXY_REPORT_COOLDOWN_SECS);
        if should_report_proxy {
            self.last_proxy_report_unix_s = now_s;
        }

        let should_refresh_client = local_proxy_err
            || (self.consecutive_transport_failures % TRANSPORT_CLIENT_REFRESH_STRIDE == 0);
        (should_report_proxy, should_refresh_client, backoff_secs)
    }
}

/// Handles transport errors without poisoning the shared proxy pool during upstream DO Railway outages.
/// Returns an optional override backoff duration (in seconds) when `err` is `DkoBackendError::Transport`.
#[allow(clippy::too_many_arguments)]
async fn handle_transport_error(
    ipc: &CoreIpcClient,
    steam_id: &str,
    err: &DkoBackendError,
    proxy_label: &Option<String>,
    proxy_exit_ip: &Option<String>,
    guard: &mut TransportGuard,
    client_opt: &mut Option<DkoBackendClient>,
    allow_client_reset: bool,
) -> Option<u64> {
    if let DkoBackendError::Transport { detail, .. } = err {
        let (should_report_proxy, should_refresh_client, backoff_secs) =
            guard.record_transport_failure(detail, now_unix_s());
        if should_report_proxy {
            let _ = ipc
                .report_proxy_transport_error(
                    steam_id,
                    &err.to_string(),
                    proxy_label.as_deref(),
                    proxy_exit_ip.as_deref(),
                )
                .await;
        }
        if should_refresh_client && (allow_client_reset || is_local_proxy_bridge_error(detail)) {
            // Silently rebuild HTTP client to pick up any updated bridge port without forcing pool migration.
            *client_opt = None;
        }
        Some(backoff_secs)
    } else {
        // Non-transport response (Queue / 4xx / 5xx) proves the local proxy bridge is reachable.
        guard.record_success();
        None
    }
}

pub async fn run_dko_account(
    ipc: CoreIpcClient,
    account: AssignedAccountInfo,
    opts: DkoRunnerOptions,
    price_state: Arc<RwLock<CachedPriceSnapshot>>,
    snaps: Arc<RwLock<BTreeMap<String, DkoAccountSnap>>>,
    pending_ticket_releases: PendingTicketReleases,
    mut stop_rx: watch::Receiver<bool>,
) {
    let steam_id = account.steam_id.clone();

    // 1. Load persistent BlockedUnknown/export fence (fail-closed on corrupt/symlink file).
    let mut fence = match load_fence(opts.worker_data_dir.as_deref(), &steam_id) {
        Ok(f) => f,
        Err(e) => {
            update_snap(&snaps, &steam_id, |s| {
                s.hard_stopped = true;
                s.last_error = Some(sanitize_error_text(&e));
            });
            return;
        }
    };
    if let Some(ref blk) = fence.blocked_unknown {
        update_snap(&snaps, &steam_id, |s| {
            s.blocked_unknown_reason = Some(format!(
                "op={} rid={} reason={}",
                blk.op, blk.rid, blk.reason
            ));
        });
    }

    // 2. Synthetic demo mode (when core runs without `--enable-live-session` and not loopback test).
    if !opts.enable_live_session && !opts.allow_loopback {
        if let Ok(pres) = ipc.acquire_presence(&steam_id).await {
            update_snap(&snaps, &steam_id, |s| {
                s.online = true;
                s.active_app_ids = pres.active_app_ids;
                s.last_error = None;
            });
        }
        if opts.synthetic_demo_market {
            let synthetic_req = MarketEnqueueRequest {
                worker_id: ipc.worker_id().to_string(),
                steam_id: steam_id.clone(),
                app_id: APP_ID_DKO,
                asset_id: make_synthetic_demo_asset_id(&steam_id),
                market_hash_name: "DKO Demo Sigil".to_string(),
                target_price_minor: 100,
                currency: opts.market_currency,
            };
            let _ = ipc.enqueue_market_asset(&synthetic_req).await;
        }
        let mut cycles = 0u64;
        loop {
            cycles += 1;
            if opts.max_cycles.is_some_and(|m| cycles >= m) {
                break;
            }
            if sleep_or_stop(&mut stop_rx, Duration::from_millis(opts.step_interval_ms)).await {
                break;
            }
        }
        return;
    }

    let mut presence_acquired = false;
    let mut client_opt: Option<DkoBackendClient> = None;
    let mut proxy_label: Option<String> = None;
    let mut proxy_exit_ip: Option<String> = None;
    let mut transport_guard = TransportGuard::default();
    let mut out_of_order_tracker = OutOfOrderTracker::default();
    let mut nc = NetClientState::new(random_rid_prefix());
    let mut ledger: Option<DkoLedger> = None;
    let mut farm_tracker = StageFarmTracker::default();
    let mut clock_anchor: Option<SimClockAnchor> = None;
    let mut oracle_state = OracleSessionState::default();
    let mut last_rare_index_json: Option<String> = None;
    let mut last_tradable_index_json: Option<String> = None;
    let mut awaiting_pack_ack: Option<crate::trade_house::AwaitingPackAck> = None;
    let mut sync_chunk_limit: usize = dko_protocol::constants::MAX_SYNC_BATCH;
    let mut pacer = CombatPacer::new(
        (steam_id
            .bytes()
            .fold(1u32, |acc, b| acc.wrapping_mul(31).wrapping_add(u32::from(b))))
        .max(1),
    );
    let mut needs_terms = false;
    let mut required_terms_ver = DEFAULT_TERMS_VER;
    let mut available_chars: Vec<Value> = Vec::new();
    let mut name_create_attempt: u32 = 0;
    let mut market_enabled = false;
    let mut shop_market_license = false;
    let mut segments_synced = 0u64;
    let mut resync_count = 0u64;
    let mut exported_count = fence.enqueued_iids.len() as u64;
    let mut cycles = 0u64;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        cycles += 1;

        // A0. Ensure Steam presence is acquired before live auth/gameplay (retry with backoff on transient failure).
        if !presence_acquired {
            match ipc.acquire_presence(&steam_id).await {
                Ok(pres) => {
                    presence_acquired = true;
                    update_snap(&snaps, &steam_id, |s| {
                        s.online = true;
                        s.active_app_ids = pres.active_app_ids;
                        s.last_error = None;
                    });
                }
                Err(e) => {
                    update_snap(&snaps, &steam_id, |s| {
                        s.last_error = Some(sanitize_error_text(&e));
                    });
                    if opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(&mut stop_rx, Duration::from_secs(5)).await
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        // A1. Ensure per-account proxy lease & DkoBackendClient exist (retry on transient warmup).
        if client_opt.is_none() {
            match build_backend_client_for_account(&ipc, &steam_id, &opts).await {
                Ok((c, lbl, ip)) => {
                    client_opt = Some(c);
                    proxy_label = lbl;
                    proxy_exit_ip = ip;
                }
                Err(e) => {
                    update_snap(&snaps, &steam_id, |s| {
                        s.last_error = Some(sanitize_error_text(&e));
                    });
                    if opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(&mut stop_rx, Duration::from_secs(5)).await
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        // A2. Authenticate if no Bearer token yet (protected by RAII TicketLeaseGuard).
        let need_auth = client_opt.as_ref().is_some_and(|c| !c.has_token());
        if need_auth {
            let (lease_resp, ticket_bytes) = match ipc
                .acquire_ticket_bytes(&steam_id, opts.enable_live_gameplay, opts.enable_live_session)
                .await
            {
                Ok(pair) => pair,
                Err((e, failed_lease)) => {
                    if let Some(l) = failed_lease {
                        queue_pending_ticket_release(&pending_ticket_releases, &steam_id, &l);
                    }
                    update_snap(&snaps, &steam_id, |s| {
                        s.last_error = Some(sanitize_error_text(&e));
                    });
                    if opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(&mut stop_rx, Duration::from_secs(5)).await
                    {
                        break;
                    }
                    continue;
                }
            };

            let mut lease_guard = TicketLeaseGuard::new(
                Arc::clone(&pending_ticket_releases),
                steam_id.clone(),
                lease_resp.lease,
            );

            let auth_res = client_opt
                .as_mut()
                .expect("client initialized")
                .auth_session(&ticket_bytes)
                .await;

            // Always release Steam WebAPI ticket lease immediately (Ok or Err); Drop queues on abort/failure.
            if ipc
                .release_ticket_with_retry(&steam_id, lease_guard.lease_str())
                .await
            {
                lease_guard.disarm();
            }
            drop(lease_guard);

            let session = match auth_res {
                Ok(s) => {
                    transport_guard.record_success();
                    s
                }
                Err(e) => {
                    let transport_backoff = handle_transport_error(
                        &ipc,
                        &steam_id,
                        &e,
                        &proxy_label,
                        &proxy_exit_ip,
                        &mut transport_guard,
                        &mut client_opt,
                        true,
                    )
                    .await;
                    let hard = e.is_hard_stop();
                    let delay_s = transport_backoff
                        .or_else(|| e.retry_delay_secs())
                        .unwrap_or(8);
                    update_snap(&snaps, &steam_id, |s| {
                        s.hard_stopped = hard;
                        if let DkoBackendError::Queue { pos, eta_s, .. } = &e {
                            s.queue_pos = Some((*pos).max(0) as u64);
                            s.queue_eta_s = Some((*eta_s).max(0) as u64);
                            s.last_error = None;
                        } else {
                            s.queue_pos = None;
                            s.queue_eta_s = None;
                            s.last_error = Some(sanitize_error_text(&e.to_string()));
                        }
                    });
                    if hard
                        || opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(&mut stop_rx, Duration::from_secs(delay_s)).await
                    {
                        break;
                    }
                    continue;
                }
            };

            let (stars, has_lic) = parse_shop_license(&session.shop);
            market_enabled = session.market;
            shop_market_license = has_lic;
            needs_terms = session.terms_ver > 0 && session.terms < session.terms_ver;
            required_terms_ver = session.terms_ver.max(DEFAULT_TERMS_VER);
            available_chars = session.chars;
            ledger = None;
            update_snap(&snaps, &steam_id, |s| {
                s.shop_stars = stars;
                s.shop_market_license = has_lic;
                s.queue_pos = None;
                s.queue_eta_s = None;
                s.last_error = None;
            });
        }

        // B. Non-gameplay mode: strictly read-only session inspection.
        if !opts.enable_live_gameplay {
            if opts.max_cycles.is_some_and(|m| cycles >= m)
                || sleep_or_stop(&mut stop_rx, Duration::from_millis(opts.step_interval_ms)).await
            {
                break;
            }
            continue;
        }

        // C0. Pause gameplay & export mutations while BlockedUnknown fence is latched (prevents stale `/sync`).
        if fence.blocked_unknown.is_some() {
            if opts.max_cycles.is_some_and(|m| cycles >= m)
                || sleep_or_stop(&mut stop_rx, Duration::from_millis(opts.step_interval_ms)).await
            {
                break;
            }
            continue;
        }

        // C1. Decoupled terms acceptance & character selection/creation (retries cleanly without zombifying).
        if needs_terms {
            let res = client_opt
                .as_ref()
                .expect("client initialized")
                .accept_terms(required_terms_ver)
                .await;
            match res {
                Ok(_) => {
                    transport_guard.record_success();
                    needs_terms = false;
                }
                Err(e) => {
                    let hard = e.is_hard_stop();
                    if e.requires_reauth() {
                        if let Some(c) = client_opt.as_mut() {
                            c.clear_token();
                        }
                    }
                    let transport_backoff = handle_transport_error(
                        &ipc,
                        &steam_id,
                        &e,
                        &proxy_label,
                        &proxy_exit_ip,
                        &mut transport_guard,
                        &mut client_opt,
                        false,
                    )
                    .await;
                    update_snap(&snaps, &steam_id, |s| {
                        s.hard_stopped = hard;
                        if let DkoBackendError::Queue { pos, eta_s, .. } = &e {
                            s.queue_pos = Some((*pos).max(0) as u64);
                            s.queue_eta_s = Some((*eta_s).max(0) as u64);
                            s.last_error = None;
                        } else {
                            s.queue_pos = None;
                            s.queue_eta_s = None;
                            s.last_error = Some(sanitize_error_text(&e.to_string()));
                        }
                    });
                    if hard
                        || opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(
                            &mut stop_rx,
                            Duration::from_secs(
                                transport_backoff
                                    .or_else(|| e.retry_delay_secs())
                                    .unwrap_or(5),
                            ),
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        if ledger.is_none() {
            let existing_slot = find_existing_char_slot(&available_chars).or_else(|| {
                // Only fall back to `fence.last_slot` if server didn't return an explicit 7-slot empty array.
                if available_chars.is_empty() {
                    fence.last_slot
                } else {
                    None
                }
            });

            let select_res = if let Some(slot) = existing_slot {
                client_opt
                    .as_ref()
                    .expect("client initialized")
                    .char_select(slot)
                    .await
            } else if opts.allow_char_create {
                let target_slot = find_first_empty_slot(&available_chars).unwrap_or(0);
                let hero_cls = resolve_create_class(&opts.default_class, &steam_id);
                let hero_name = make_organic_hero_name(&steam_id, name_create_attempt);
                client_opt
                    .as_ref()
                    .expect("client initialized")
                    .char_create(target_slot, &hero_cls, &hero_name)
                    .await
            } else {
                update_snap(&snaps, &steam_id, |s| {
                    s.last_error = Some("no_char_and_allow_char_create_disabled".into());
                });
                if opts.max_cycles.is_some_and(|m| cycles >= m)
                    || sleep_or_stop(&mut stop_rx, Duration::from_secs(15)).await
                {
                    break;
                }
                continue;
            };

            match select_res {
                Ok(sel) => {
                    transport_guard.record_success();
                    name_create_attempt = 0;
                    if fence.last_slot != Some(sel.slot) {
                        fence.last_slot = Some(sel.slot);
                        if let Err(fe) = save_fence(opts.worker_data_dir.as_deref(), &steam_id, &fence)
                        {
                            update_snap(&snaps, &steam_id, |s| {
                                s.hard_stopped = true;
                                s.last_error = Some(sanitize_error_text(&fe));
                            });
                            break;
                        }
                    }
                    adopt_into_runtime(
                        &mut ledger,
                        &mut nc,
                        &sel,
                        &mut pacer,
                        &mut clock_anchor,
                        &mut oracle_state,
                    );
                    if !opts.allow_loopback {
                        if let Some(trip) = anti_ban_trip_reason(false, None, nc.standing.as_ref(), 0)
                        {
                            update_snap(&snaps, &steam_id, |s| {
                                s.hard_stopped = true;
                                s.last_error = Some(sanitize_error_text(&trip));
                            });
                            break;
                        }
                    }
                    if opts.enable_live_export {
                        if let Some(ref l) = ledger {
                            let added = enqueue_new_auction_iids(
                                &ipc,
                                &steam_id,
                                &l.st,
                                opts.market_currency,
                                &mut fence,
                                opts.worker_data_dir.as_deref(),
                            )
                            .await;
                            exported_count = exported_count.saturating_add(added);
                        }
                    }
                    if let Some(ref l) = ledger {
                        sync_rare_items_index(
                            opts.worker_data_dir.as_deref(),
                            &steam_id,
                            l,
                            &mut last_rare_index_json,
                        );
                        crate::trade_house::sync_tradable_items_index(
                            opts.worker_data_dir.as_deref(),
                            &steam_id,
                            l,
                            &mut last_tradable_index_json,
                        );
                        refresh_snap_from_ledger(
                            &snaps,
                            &steam_id,
                            l,
                            &nc,
                            sel.slot,
                            segments_synced,
                            resync_count,
                            exported_count,
                        );
                    }
                }
                Err(e) => {
                    let mut fast_retry = false;
                    let mut force_reauth = false;
                    if let DkoBackendError::ServerRejected { ref code, .. } = e {
                        if matches!(code.as_str(), "name_taken" | "bad_name")
                            && name_create_attempt < MAX_NAME_CREATE_ATTEMPTS
                        {
                            name_create_attempt += 1;
                            fast_retry = true;
                        } else if matches!(code.as_str(), "bad_char" | "slot_taken") {
                            // Server may have persisted the character before a crash/disconnect
                            // while the response was lost, leaving our cached `available_chars` stale.
                            // Re-authenticate to refresh the authoritative 7-slot roster and select it.
                            available_chars.clear();
                            fence.last_slot = None;
                            if name_create_attempt < MAX_NAME_CREATE_ATTEMPTS {
                                name_create_attempt += 1;
                            }
                            force_reauth = true;
                            fast_retry = true;
                        }
                    }
                    let hard = e.is_hard_stop();
                    if matches!(e, DkoBackendError::TermsRequired { .. }) {
                        needs_terms = true;
                    }
                    if matches!(e, DkoBackendError::NoChar) {
                        fence.last_slot = None;
                        available_chars.clear();
                    }
                    if force_reauth || e.requires_reauth() {
                        if let Some(c) = client_opt.as_mut() {
                            c.clear_token();
                        }
                    }
                    let transport_backoff = handle_transport_error(
                        &ipc,
                        &steam_id,
                        &e,
                        &proxy_label,
                        &proxy_exit_ip,
                        &mut transport_guard,
                        &mut client_opt,
                        false,
                    )
                    .await;
                    update_snap(&snaps, &steam_id, |s| {
                        s.hard_stopped = hard;
                        if let DkoBackendError::Queue { pos, eta_s, .. } = &e {
                            s.queue_pos = Some((*pos).max(0) as u64);
                            s.queue_eta_s = Some((*eta_s).max(0) as u64);
                            s.last_error = None;
                        } else {
                            s.queue_pos = None;
                            s.queue_eta_s = None;
                            s.last_error = Some(sanitize_error_text(&e.to_string()));
                        }
                    });
                    let wait_dur = if fast_retry {
                        Duration::from_millis(400)
                    } else {
                        Duration::from_secs(
                            transport_backoff
                                .or_else(|| e.retry_delay_secs())
                                .unwrap_or(5),
                        )
                    };
                    if hard
                        || opts.max_cycles.is_some_and(|m| cycles >= m)
                        || sleep_or_stop(&mut stop_rx, wait_dur).await
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        // C2. Simulation window + segment cut + /sync pump (plus empty-outbox stall resync recovery).
        let mut hard_stop_now = false;
        let mut invalidated_client = false;
        let mut waited_wall_clock = false;
        if !opts.allow_loopback {
            if let (Some(l), Some(anchor)) = (ledger.as_ref(), clock_anchor) {
                let cur_tick = l.tick().max(0) as u64;
                if !nc.should_stall(cur_tick) {
                    let target_tick = cur_tick.saturating_add(SEG_TICKS);
                    let wait_ms = anchor.remaining_wait_ms(target_tick, Instant::now());
                    if wait_ms > 0 {
                        waited_wall_clock = true;
                        if sleep_or_stop(&mut stop_rx, Duration::from_millis(wait_ms)).await {
                            break;
                        }
                    }
                }
            }
        }
        if let (Some(l), Some(client)) = (ledger.as_mut(), client_opt.as_mut()) {
            let cur_tick = l.tick().max(0) as u64;
            if nc.should_stall(cur_tick) && nc.outbox.is_empty() {
                // Recover cleanly from missing window seed or `lost` flag via `/resync`.
                match client.resync().await {
                    Ok(sel) => {
                        transport_guard.record_success();
                        let mut opt = Some(l.clone());
                        adopt_into_runtime(
                            &mut opt,
                            &mut nc,
                            &sel,
                            &mut pacer,
                            &mut clock_anchor,
                            &mut oracle_state,
                        );
                        if let Some(adopted) = opt {
                            *l = adopted;
                        }
                        if opts.enable_live_export {
                            let added = enqueue_new_auction_iids(
                                &ipc,
                                &steam_id,
                                &l.st,
                                opts.market_currency,
                                &mut fence,
                                opts.worker_data_dir.as_deref(),
                            )
                            .await;
                            exported_count = exported_count.saturating_add(added);
                        }
                    }
                    Err(e) => {
                        hard_stop_now = e.is_hard_stop();
                        if matches!(e, DkoBackendError::NoChar) {
                            ledger = None;
                        } else if matches!(e, DkoBackendError::TermsRequired { .. }) {
                            needs_terms = true;
                        } else if e.requires_reauth() {
                            invalidated_client = true;
                        }
                        if let DkoBackendError::Transport { ref detail, .. } = e {
                            let _ = client.reset_http_pool();
                            let (should_report, should_refresh, _) = transport_guard
                                .record_transport_failure(detail, now_unix_s());
                            if should_report {
                                let _ = ipc
                                    .report_proxy_transport_error(
                                        &steam_id,
                                        &e.to_string(),
                                        proxy_label.as_deref(),
                                        proxy_exit_ip.as_deref(),
                                    )
                                    .await;
                            }
                            if should_refresh {
                                invalidated_client = true;
                            }
                        } else {
                            transport_guard.record_success();
                        }
                        update_snap(&snaps, &steam_id, |s| {
                            s.hard_stopped = hard_stop_now;
                            s.last_error = Some(sanitize_error_text(&e.to_string()));
                        });
                    }
                }
            } else if !nc.should_stall(cur_tick) {
                let price_snap = price_state
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let mut maint = plan_maintenance_intents_with_prices(
                    l,
                    &mut farm_tracker,
                    Some(&price_snap),
                    opts.min_export_value_minor.max(10),
                    opts.market_currency,
                );
                let mut active_pack_check: Option<crate::trade_house::PendingPackCheck> = None;
                if awaiting_pack_ack.is_none() {
                    if let Some(ref queues) = opts.trade_queues {
                        while let Some(pack_order) =
                            crate::trade_house::pop_pack_mat_order(queues, &steam_id)
                        {
                            match crate::trade_house::prepare_pack_intent(
                                l,
                                opts.enable_manual_trade_house,
                                &pack_order,
                            ) {
                                Ok((intent, check)) => {
                                    maint.push(intent);
                                    active_pack_check = Some(check);
                                    break;
                                }
                                Err(reason) => {
                                    crate::trade_house::report_order(
                                        &ipc,
                                        &pack_order.order_id,
                                        platform_ipc::DkoTradeOrderStatus::Rejected,
                                        Some(reason),
                                        None,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
                if !opts.allow_loopback {
                    // Live Railway gameplay: strictly Fail-Closed through the core-supervised
                    // official Godot 4.6.2 `Sim.step()` engine (`POST /internal/dko/sim-step`)
                    // so `claims`, `t`, `h`, `hp`, `hf` are 100% bit-exact with the real client.
                    let pkts = nc.drain_packets();
                    let wire_pkts: Vec<Value> = pkts
                        .iter()
                        .map(|p| serde_json::json!({ "id": p.id, "gids": p.gids }))
                        .collect();
                    let mut state_for_oracle = l.st.clone();
                    if let Some(obj) = state_for_oracle.as_object_mut() {
                        obj.insert("rng".into(), Value::from(u64::from(l.rng.s)));
                        obj.insert("rng2".into(), Value::from(u64::from(l.rng2.s)));
                        obj.insert("rng3".into(), Value::from(u64::from(l.rng3.s)));
                    }
                    let seeds_wire: BTreeMap<String, u32> = nc
                        .seeds
                        .iter()
                        .map(|(k, &v)| (k.to_string(), v))
                        .collect();
                    let sim_req = DkoSimStepRequest {
                        worker_id: ipc.worker_id().to_string(),
                        session_key: Some(format!(
                            "{steam_id}:{}:{}",
                            nc.slot, oracle_state.adopt_epoch
                        )),
                        state_json: oracle_state.raw_state_json.clone(),
                        state: state_for_oracle,
                        seeds: seeds_wire,
                        now: now_unix_s(),
                        seq: nc.seq,
                        max_ticks: SEG_TICKS,
                        packets: wire_pkts,
                        intents: maint,
                    };
                    match ipc.dko_sim_step(&sim_req).await {
                        Ok(resp) => {
                            if let Some(raw_json) = resp.state_json {
                                oracle_state.raw_state_json = Some(raw_json);
                            }
                            l.load_state(resp.state);
                            l.now = now_unix_s();
                            if resp.to > resp.from
                                || !resp.inputs.is_empty()
                                || !resp.pk.is_empty()
                            {
                                let seg = Segment {
                                    seq: nc.seq,
                                    from: resp.from,
                                    to: resp.to,
                                    pk: resp.pk,
                                    inputs: resp.inputs,
                                    h: resp.h,
                                    hp: resp.hp,
                                    t: if resp.to > resp.from {
                                        Some(resp.t)
                                    } else {
                                        None
                                    },
                                    hf: resp.hf,
                                };
                                nc.push_oracle_segment(seg, resp.boss_down);
                            }
                            if resp.stalled_missing_seed {
                                nc.lost = true;
                            }
                            if let Some(check) = active_pack_check.take() {
                                if let Some(new_id) =
                                    crate::trade_house::verify_pack_applied(l, &check)
                                {
                                    nc.urgent = true;
                                    awaiting_pack_ack = Some(crate::trade_house::AwaitingPackAck {
                                        order_id: check.order_id,
                                        mat_id: check.mat_id,
                                        amount: check.amount,
                                        new_item_id: new_id,
                                    });
                                } else {
                                    crate::trade_house::report_order(
                                        &ipc,
                                        &check.order_id,
                                        platform_ipc::DkoTradeOrderStatus::Rejected,
                                        Some("mat_pack did not apply in sim (bag may be full)".into()),
                                        None,
                                    )
                                    .await;
                                }
                            }
                        }
                        Err(e) => {
                            if let Some(check) = active_pack_check.take() {
                                crate::trade_house::report_order(
                                    &ipc,
                                    &check.order_id,
                                    platform_ipc::DkoTradeOrderStatus::Rejected,
                                    Some(format!("sim-step error during mat_pack: {e}")),
                                    None,
                                )
                                .await;
                            }
                            nc.restore_packets(pkts);
                            update_snap(&snaps, &steam_id, |s| {
                                s.last_error = Some(sanitize_error_text(&e));
                            });
                        }
                    }
                } else {
                    // Offline loopback unit-test path: local `CombatPacer`.
                    if let Ok(pkts) = nc.begin_segment(&l.st, l.rng.s, l.rng3.s) {
                        for pkt in pkts {
                            let _ = l.apply_intent(&serde_json::json!({
                                "a": "packet",
                                "gids": pkt.gids,
                            }));
                        }
                    }

                    for intent in maint {
                        let err = l.apply_intent(&intent);
                        if err.is_empty() {
                            nc.push_input(l.tick().max(0) as u64, intent);
                        }
                    }
                    if let Some(check) = active_pack_check.take() {
                        if let Some(new_id) = crate::trade_house::verify_pack_applied(l, &check) {
                            awaiting_pack_ack = Some(crate::trade_house::AwaitingPackAck {
                                order_id: check.order_id,
                                mat_id: check.mat_id,
                                amount: check.amount,
                                new_item_id: new_id,
                            });
                        } else {
                            crate::trade_house::report_order(
                                &ipc,
                                &check.order_id,
                                platform_ipc::DkoTradeOrderStatus::Rejected,
                                Some("mat_pack did not apply in loopback sim".into()),
                                None,
                            )
                            .await;
                        }
                    }

                    let seed_table = nc.seeds.clone();
                    match pacer.step_window(l, SEG_TICKS as i64, |win_idx| {
                        if win_idx < 0 {
                            None
                        } else {
                            seed_table.get(&(win_idx as u64)).copied()
                        }
                    }) {
                        Ok(window) => {
                            for (ctick, claim) in window.claims {
                                nc.push_input(ctick.max(0) as u64, claim);
                            }
                            let end_tick = l.tick().max(0) as u64;
                            if nc.should_cut(end_tick, window.boss_or_mini_cleared) {
                                if let Err(e) = nc.cut(&l.st, end_tick, l.rng2.s) {
                                    update_snap(&snaps, &steam_id, |s| {
                                        s.last_error = Some(sanitize_error_text(&e));
                                    });
                                }
                                if window.boss_or_mini_cleared {
                                    nc.urgent = true;
                                }
                            }
                        }
                        Err(e) => {
                            update_snap(&snaps, &steam_id, |s| {
                                s.last_error = Some(sanitize_error_text(&e));
                            });
                        }
                    }
                }
            }

            // Pump `/sync` if outbox is ready.
            if !hard_stop_now && !invalidated_client {
                if let Some(ref mut l2) = ledger {
                    let now_ms = now_utc_ms_u64();
                    if nc.ready_to_pump(now_ms) && !nc.outbox.is_empty() {
                        let full_batch = nc.sync_batch();
                        let send_len = full_batch.len().min(sync_chunk_limit.max(1));
                        let batch = &full_batch[..send_len];
                        match client.sync(batch).await {
                            Ok(ack) => {
                                sync_chunk_limit = dko_protocol::constants::MAX_SYNC_BATCH;
                                transport_guard.record_success();
                                let end_tick = l2.tick().max(0) as u64;
                                let now_s = now_unix_s();
                                let acked = ack.acks.len() as u64;
                                let reject_reason =
                                    nc.take_acks(&ack, end_tick, now_utc_ms_u64(), now_s);
                                segments_synced = segments_synced.saturating_add(acked);
                                let resync_triggered = ack.resync.is_some();
                                if let Some(resync_body) = ack.resync.clone() {
                                    resync_count = resync_count.saturating_add(1);
                                    let mut opt = Some(l2.clone());
                                    adopt_into_runtime(
                                        &mut opt,
                                        &mut nc,
                                        &resync_body,
                                        &mut pacer,
                                        &mut clock_anchor,
                                        &mut oracle_state,
                                    );
                                    if let Some(adopted) = opt {
                                        *l2 = adopted;
                                    }
                                    if opts.enable_live_export {
                                        let added = enqueue_new_auction_iids(
                                            &ipc,
                                            &steam_id,
                                            &l2.st,
                                            opts.market_currency,
                                            &mut fence,
                                            opts.worker_data_dir.as_deref(),
                                        )
                                        .await;
                                        exported_count = exported_count.saturating_add(added);
                                    }
                                }
                                let effective_standing = ack.standing.as_ref().or(nc.standing.as_ref());
                                let recent_ooo = if resync_triggered
                                    && reject_reason.as_deref() == Some("out_of_order")
                                {
                                    out_of_order_tracker.record(now_s)
                                } else {
                                    0
                                };
                                let trip = if !opts.allow_loopback {
                                    anti_ban_trip_reason(
                                        resync_triggered,
                                        reject_reason.as_deref(),
                                        effective_standing,
                                        recent_ooo,
                                    )
                                } else {
                                    None
                                };
                                if let Some(trip_msg) = trip {
                                    hard_stop_now = true;
                                    update_snap(&snaps, &steam_id, |s| {
                                        s.hard_stopped = true;
                                        s.resync_count = resync_count;
                                        s.last_reject_reason = reject_reason.clone();
                                        s.last_error = Some(sanitize_error_text(&trip_msg));
                                    });
                                } else {
                                    update_snap(&snaps, &steam_id, |s| {
                                        s.resync_count = resync_count;
                                        if reject_reason.is_some() {
                                            s.last_reject_reason = reject_reason.clone();
                                        }
                                        s.last_error = None;
                                    });
                                }
                            }
                            Err(e) => {
                                if should_halve_sync_chunk_on_error(&e) && send_len > 1 {
                                    sync_chunk_limit = (send_len / 2).max(1);
                                }
                                nc.record_sync_failure(now_utc_ms_u64());
                                hard_stop_now = e.is_hard_stop();
                                if matches!(e, DkoBackendError::NoChar) {
                                    ledger = None;
                                } else if matches!(e, DkoBackendError::TermsRequired { .. }) {
                                    needs_terms = true;
                                } else if e.requires_reauth() {
                                    invalidated_client = true;
                                }
                                if let DkoBackendError::Transport { ref detail, .. } = e {
                                    let _ = client.reset_http_pool();
                                    let (should_report, should_refresh, _) = transport_guard
                                        .record_transport_failure(detail, now_unix_s());
                                    if should_report {
                                        let _ = ipc
                                            .report_proxy_transport_error(
                                                &steam_id,
                                                &e.to_string(),
                                                proxy_label.as_deref(),
                                                proxy_exit_ip.as_deref(),
                                            )
                                            .await;
                                    }
                                    if should_refresh {
                                        // Every `TRANSPORT_CLIENT_REFRESH_STRIDE` consecutive transport
                                        // failures (or local bridge errors), rebuild client & re-fetch
                                        // proxy lease cleanly without triggering shared-pool churn.
                                        invalidated_client = true;
                                    }
                                } else {
                                    transport_guard.record_success();
                                }
                                update_snap(&snaps, &steam_id, |s| {
                                    s.hard_stopped = hard_stop_now;
                                    s.last_error = Some(sanitize_error_text(&e.to_string()));
                                });
                            }
                        }
                    }
                }
            }
        }

        if hard_stop_now {
            break;
        }
        if invalidated_client {
            client_opt = None;
            ledger = None;
            if opts.max_cycles.is_some_and(|m| cycles >= m)
                || sleep_or_stop(&mut stop_rx, Duration::from_secs(5)).await
            {
                break;
            }
            continue;
        }

        // D. Optional Steam export handoff with pre-dispatch atomic write-intent fence.
        if opts.enable_live_export
            && fence.blocked_unknown.is_none()
            && !*stop_rx.borrow()
            && client_opt.as_ref().is_some_and(DkoBackendClient::has_token)
        {
            if let (Some(active_ledger), Some(client)) =
                (ledger.as_mut(), client_opt.as_ref())
            {
                let price_snap = price_state
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if let Some(cand) = select_steam_export_candidate(
                    active_ledger,
                    &nc,
                    now_unix_s(),
                    market_enabled,
                    shop_market_license,
                    opts.min_export_value_minor,
                    opts.market_currency,
                    &price_snap,
                ) {
                    let cut_ok = match nc.cut(
                        &active_ledger.st,
                        active_ledger.tick().max(0) as u64,
                        active_ledger.rng2.s,
                    ) {
                        Ok(_) => true,
                        Err(e) => {
                            update_snap(&snaps, &steam_id, |s| {
                                s.last_error = Some(sanitize_error_text(&e));
                            });
                            false
                        }
                    };
                    if cut_ok {
                        match settle_outbox(
                            client,
                            &mut nc,
                            active_ledger,
                            &mut pacer,
                            &mut clock_anchor,
                            &mut oracle_state,
                            &mut segments_synced,
                            &mut stop_rx,
                        )
                        .await
                        {
                            Ok(true) if !*stop_rx.borrow() => {
                                let rid = nc.next_rid();
                                let transient = active_ledger
                                    .transient()
                                    .unwrap_or_else(|_| serde_json::json!({}));

                                // Fail-Closed pre-dispatch write-intent fence: persist BEFORE touching wire!
                                let pre_rec = BlockedUnknownRecord {
                                    op: "auction_upload".to_string(),
                                    rid: rid.clone(),
                                    item_id: Some(cand.item_id),
                                    reason: "in_flight_before_response".to_string(),
                                    recorded_at_ms: now_utc_ms_u64(),
                                };
                                fence.blocked_unknown = Some(pre_rec);
                                if let Err(fe) = save_fence(
                                    opts.worker_data_dir.as_deref(),
                                    &steam_id,
                                    &fence,
                                ) {
                                    update_snap(&snaps, &steam_id, |s| {
                                        s.hard_stopped = true;
                                        s.blocked_unknown_reason =
                                            Some(sanitize_error_text(&fe));
                                    });
                                    break;
                                }

                                match client
                                    .op_auction_upload(
                                        active_ledger.tick().max(0) as u64,
                                        &transient,
                                        &rid,
                                        cand.item_id,
                                    )
                                    .await
                                {
                                    Ok(OpOutcome::Adopted { response }) => {
                                        fence.blocked_unknown = None;
                                        if let Err(fe) = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        ) {
                                            update_snap(&snaps, &steam_id, |s| {
                                                s.hard_stopped = true;
                                                s.last_error = Some(sanitize_error_text(&fe));
                                            });
                                            break;
                                        }
                                        let sel = response.into_select_response();
                                        let mut opt = Some(active_ledger.clone());
                                        adopt_into_runtime(
                                            &mut opt,
                                            &mut nc,
                                            &sel,
                                            &mut pacer,
                                            &mut clock_anchor,
                                            &mut oracle_state,
                                        );
                                        if let Some(adopted) = opt {
                                            *active_ledger = adopted;
                                        }
                                        let added = enqueue_new_auction_iids(
                                            &ipc,
                                            &steam_id,
                                            &active_ledger.st,
                                            opts.market_currency,
                                            &mut fence,
                                            opts.worker_data_dir.as_deref(),
                                        )
                                        .await;
                                        exported_count = exported_count.saturating_add(added);
                                    }
                                    Ok(OpOutcome::Resync { resync, .. }) => {
                                        fence.blocked_unknown = None;
                                        let _ = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        );
                                        let mut opt = Some(active_ledger.clone());
                                        adopt_into_runtime(
                                            &mut opt,
                                            &mut nc,
                                            &resync,
                                            &mut pacer,
                                            &mut clock_anchor,
                                            &mut oracle_state,
                                        );
                                        if let Some(adopted) = opt {
                                            *active_ledger = adopted;
                                        }
                                    }
                                    Ok(OpOutcome::Rejected { code, detail, .. }) => {
                                        fence.blocked_unknown = None;
                                        let _ = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        );
                                        update_snap(&snaps, &steam_id, |s| {
                                            s.last_error = Some(sanitize_error_text(&format!(
                                                "auction_upload_rejected({code}): {detail}"
                                            )));
                                        });
                                    }
                                    Ok(OpOutcome::ShopOnly { .. }) => {
                                        fence.blocked_unknown = None;
                                        let _ = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        );
                                    }
                                    Ok(OpOutcome::BlockedUnknown { op, rid, reason }) => {
                                        let rec = BlockedUnknownRecord {
                                            op: op.clone(),
                                            rid: rid.clone(),
                                            item_id: Some(cand.item_id),
                                            reason: sanitize_error_text(&reason),
                                            recorded_at_ms: now_utc_ms_u64(),
                                        };
                                        fence.blocked_unknown = Some(rec.clone());
                                        let save_err = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        )
                                        .err();
                                        update_snap(&snaps, &steam_id, |s| {
                                            if save_err.is_some() {
                                                s.hard_stopped = true;
                                            }
                                            s.blocked_unknown_reason = Some(format!(
                                                "op={} rid={} item={} reason={}",
                                                rec.op, rec.rid, cand.item_id, rec.reason
                                            ));
                                        });
                                        if save_err.is_some() {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        // Definite pre-execution auth/ban/outdated rejection -> clear pre-dispatch fence.
                                        fence.blocked_unknown = None;
                                        let _ = save_fence(
                                            opts.worker_data_dir.as_deref(),
                                            &steam_id,
                                            &fence,
                                        );
                                        let hard = e.is_hard_stop();
                                        if e.requires_reauth() {
                                            invalidated_client = true;
                                        }
                                        update_snap(&snaps, &steam_id, |s| {
                                            s.hard_stopped = hard;
                                            s.last_error =
                                                Some(sanitize_error_text(&e.to_string()));
                                        });
                                        if hard {
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                nc.record_sync_failure(now_utc_ms_u64());
                                let hard = e.is_hard_stop();
                                if e.requires_reauth() {
                                    invalidated_client = true;
                                }
                                if let DkoBackendError::Transport { ref detail, .. } = e {
                                    let (should_report, should_refresh, _) = transport_guard
                                        .record_transport_failure(detail, now_unix_s());
                                    if should_report {
                                        let _ = ipc
                                            .report_proxy_transport_error(
                                                &steam_id,
                                                &e.to_string(),
                                                proxy_label.as_deref(),
                                                proxy_exit_ip.as_deref(),
                                            )
                                            .await;
                                    }
                                    if should_refresh {
                                        invalidated_client = true;
                                    }
                                } else {
                                    transport_guard.record_success();
                                }
                                update_snap(&snaps, &steam_id, |s| {
                                    s.hard_stopped = hard;
                                    s.last_error = Some(sanitize_error_text(&e.to_string()));
                                });
                                if hard {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        // E. Explicit operator-submitted manual Trading House orders (zero autonomous listing).
        if !invalidated_client && !*stop_rx.borrow() {
            if let (Some(ref queues), Some(active_ledger), Some(client)) = (
                opts.trade_queues.as_ref(),
                ledger.as_mut(),
                client_opt.as_ref(),
            ) {
                if client.has_token() {
                    for _ in 0..4 {
                        if *stop_rx.borrow() {
                            break;
                        }
                        let Some(order) =
                            crate::trade_house::pop_non_pack_trade_order(queues, &steam_id)
                        else {
                            break;
                        };
                        crate::trade_house::process_manual_trade_order(
                            &ipc,
                            client,
                            &steam_id,
                            opts.worker_data_dir.as_deref(),
                            opts.enable_manual_trade_house,
                            &order,
                            &mut nc,
                            active_ledger,
                            &mut pacer,
                            &mut clock_anchor,
                            &mut oracle_state,
                            &mut segments_synced,
                            &mut fence,
                            &mut stop_rx,
                        )
                        .await;
                    }
                }
            }
        }

        if invalidated_client {
            client_opt = None;
            ledger = None;
        }

        if let Some(ref l) = ledger {
            if nc.outbox.is_empty() {
                if let Some(ack) = awaiting_pack_ack.take() {
                    if crate::trade_house::item_exists_in_inv(l, ack.new_item_id) {
                        crate::trade_house::report_order(
                            &ipc,
                            &ack.order_id,
                            platform_ipc::DkoTradeOrderStatus::Done,
                            Some(format!(
                                "packed {} {} -> item #{}",
                                ack.amount, ack.mat_id, ack.new_item_id
                            )),
                            Some(serde_json::json!({
                                "mat": ack.mat_id,
                                "amount": ack.amount,
                                "itemId": ack.new_item_id,
                            })),
                        )
                        .await;
                    } else {
                        crate::trade_house::report_order(
                            &ipc,
                            &ack.order_id,
                            platform_ipc::DkoTradeOrderStatus::Rejected,
                            Some("resynced before mat_pack confirmed; please retry".into()),
                            None,
                        )
                        .await;
                    }
                }
            }
            sync_rare_items_index(
                opts.worker_data_dir.as_deref(),
                &steam_id,
                l,
                &mut last_rare_index_json,
            );
            crate::trade_house::sync_tradable_items_index(
                opts.worker_data_dir.as_deref(),
                &steam_id,
                l,
                &mut last_tradable_index_json,
            );
            refresh_snap_from_ledger(
                &snaps,
                &steam_id,
                l,
                &nc,
                nc.slot,
                segments_synced,
                resync_count,
                exported_count,
            );
        }

        if opts.max_cycles.is_some_and(|m| cycles >= m) {
            break;
        }
        // When live wall-clock pacing already waited for the full segment window, don't double-sleep 15s+15s.
        let cycle_sleep_ms = if waited_wall_clock {
            250
        } else {
            opts.step_interval_ms
        };
        if sleep_or_stop(&mut stop_rx, Duration::from_millis(cycle_sleep_ms)).await {
            break;
        }
    }
}
