//! Production Hot-Pluggable Game Worker for Dungekon Online
//! (`Dungekon Online`, Steam AppID `5639130`, WebAPI identity `"dungekon"`).
//!
//! Security & Safety Invariants:
//! - Receives per-instance IPC token via `STEAM_HUB_WORKER_TOKEN` env var (with optional CLI
//!   fallback for tests) and communicates ONLY with `steam-core`'s internal IPC port.
//! - Dedicated OS thread (`worker-dko-ping`) runs `/internal/workers/ping` completely isolated
//!   from the main Tokio runtime and account locks so Watchdog never trips.
//! - Dedicated OS thread (`worker-dko-telemetry`) runs `/internal/workers/heartbeat` independently.
//! - Fail-Closed by default: `--enable-live-gameplay=false`, `--enable-live-export=false`,
//!   `--allow-char-create=false`.
//! - Persists `BlockedUnknown` fences atomically under `<STEAM_HUB_WORKER_DATA_DIR>/<steam_id>/dko-fence.json`
//!   (compatible with Windows Low-IL `S-1-16-4096`; never writes C: or reads DPAPI files).

mod fence;
mod ipc_client;
mod policy;
mod runner;
mod telemetry;
mod trade_house;
#[cfg(test)]
mod tests;

use clap::Parser;
use dko_protocol::constants::{DEFAULT_BUILD, DEFAULT_CLIENT_HASH, DEFAULT_SERVER_URL};
use ipc_client::CoreIpcClient;
use platform_ipc::{AssignedAccountInfo, WorkerIpcErrorKind, WorkerPingRequest, APP_ID_DKO};
use runner::{
    drain_pending_ticket_releases, run_dko_account, DkoRunnerOptions, PendingTicketReleases,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant};
use telemetry::{build_reports, now_utc_ms_u64, CachedPriceSnapshot, DkoAccountSnap};
use tokio::sync::watch;

const PRICE_SNAPSHOT_POLL_SECS: u64 = 180;
const TICKET_CLEANUP_POLL_SECS: u64 = 3;
const GRACEFUL_DRAIN_TIMEOUT_SECS: u64 = 45;
const SHUTDOWN_TICKET_DRAIN_TIMEOUT_SECS: u64 = 8;
const THREAD_JOIN_TIMEOUT_SECS: u64 = 5;

const ERR_KIND_NONE: u8 = 0;
const ERR_KIND_TIMEOUT: u8 = 1;
const ERR_KIND_CONNECT: u8 = 2;
const ERR_KIND_HTTP_4XX: u8 = 3;
const ERR_KIND_HTTP_5XX: u8 = 4;
const ERR_KIND_PARSE: u8 = 5;
const ERR_KIND_OTHER: u8 = 6;
const SENTINEL_UNSET_U64: u64 = u64::MAX;

fn encode_err_kind(kind: WorkerIpcErrorKind) -> u8 {
    match kind {
        WorkerIpcErrorKind::None => ERR_KIND_NONE,
        WorkerIpcErrorKind::Timeout => ERR_KIND_TIMEOUT,
        WorkerIpcErrorKind::Connect => ERR_KIND_CONNECT,
        WorkerIpcErrorKind::Http4xx => ERR_KIND_HTTP_4XX,
        WorkerIpcErrorKind::Http5xx => ERR_KIND_HTTP_5XX,
        WorkerIpcErrorKind::Parse => ERR_KIND_PARSE,
        WorkerIpcErrorKind::Other => ERR_KIND_OTHER,
    }
}

fn decode_err_kind(raw: u8) -> Option<WorkerIpcErrorKind> {
    match raw {
        ERR_KIND_NONE => Some(WorkerIpcErrorKind::None),
        ERR_KIND_TIMEOUT => Some(WorkerIpcErrorKind::Timeout),
        ERR_KIND_CONNECT => Some(WorkerIpcErrorKind::Connect),
        ERR_KIND_HTTP_4XX => Some(WorkerIpcErrorKind::Http4xx),
        ERR_KIND_HTTP_5XX => Some(WorkerIpcErrorKind::Http5xx),
        ERR_KIND_PARSE => Some(WorkerIpcErrorKind::Parse),
        ERR_KIND_OTHER => Some(WorkerIpcErrorKind::Other),
        _ => None,
    }
}

fn pack_telemetry_outcome(status: u16, kind: WorkerIpcErrorKind, streak: u32) -> u64 {
    ((status as u64) << 40) | ((encode_err_kind(kind) as u64) << 32) | (streak as u64)
}

fn unpack_telemetry_outcome(packed: u64) -> (Option<u16>, Option<WorkerIpcErrorKind>, u32) {
    let status = ((packed >> 40) & 0xffff) as u16;
    let kind_raw = ((packed >> 32) & 0xff) as u8;
    let streak = (packed & 0xffff_ffff) as u32;
    ((status > 0).then_some(status), decode_err_kind(kind_raw), streak)
}

pub(crate) struct WorkerLoopDiagnostics {
    ping_seq: AtomicU64,
    last_ping_rtt_ms: AtomicU64,
    consecutive_ping_failures: AtomicU32,
    last_ping_error_kind: AtomicU8,
    last_telemetry_lock_wait_ms: AtomicU64,
    last_telemetry_rtt_ms: AtomicU64,
    telemetry_outcome_packed: AtomicU64,
}

impl WorkerLoopDiagnostics {
    pub(crate) fn new() -> Self {
        Self {
            ping_seq: AtomicU64::new(0),
            last_ping_rtt_ms: AtomicU64::new(SENTINEL_UNSET_U64),
            consecutive_ping_failures: AtomicU32::new(0),
            last_ping_error_kind: AtomicU8::new(ERR_KIND_NONE),
            last_telemetry_lock_wait_ms: AtomicU64::new(SENTINEL_UNSET_U64),
            last_telemetry_rtt_ms: AtomicU64::new(SENTINEL_UNSET_U64),
            telemetry_outcome_packed: AtomicU64::new(pack_telemetry_outcome(
                0,
                WorkerIpcErrorKind::None,
                0,
            )),
        }
    }

    pub(crate) fn build_ping_request(&self, worker_id: &str, pid: u32) -> WorkerPingRequest {
        let seq = self.ping_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let opt_u64 = |v: u64| (v != SENTINEL_UNSET_U64).then_some(v);
        let (tel_status, tel_kind, tel_streak) =
            unpack_telemetry_outcome(self.telemetry_outcome_packed.load(Ordering::Acquire));
        WorkerPingRequest {
            worker_id: worker_id.to_string(),
            pid,
            seq: Some(seq),
            last_ping_rtt_ms: opt_u64(self.last_ping_rtt_ms.load(Ordering::Relaxed)),
            consecutive_ping_failures: Some(self.consecutive_ping_failures.load(Ordering::Relaxed)),
            last_ping_error_kind: decode_err_kind(self.last_ping_error_kind.load(Ordering::Relaxed)),
            last_telemetry_lock_wait_ms: opt_u64(
                self.last_telemetry_lock_wait_ms.load(Ordering::Relaxed),
            ),
            last_telemetry_rtt_ms: opt_u64(self.last_telemetry_rtt_ms.load(Ordering::Relaxed)),
            last_telemetry_status: tel_status,
            consecutive_telemetry_failures: Some(tel_streak),
            last_telemetry_error_kind: tel_kind,
        }
    }

    pub(crate) fn record_ping_ok(&self, rtt_ms: u64) {
        self.last_ping_rtt_ms.store(rtt_ms, Ordering::Relaxed);
        self.consecutive_ping_failures.store(0, Ordering::Relaxed);
        self.last_ping_error_kind
            .store(ERR_KIND_NONE, Ordering::Relaxed);
    }

    pub(crate) fn record_ping_err(&self, rtt_ms: u64, kind: WorkerIpcErrorKind) {
        self.last_ping_rtt_ms.store(rtt_ms, Ordering::Relaxed);
        self.consecutive_ping_failures
            .fetch_add(1, Ordering::Relaxed);
        self.last_ping_error_kind
            .store(encode_err_kind(kind), Ordering::Relaxed);
    }

    pub(crate) fn record_telemetry_ok(&self, lock_wait_ms: u64, rtt_ms: u64, status: u16) {
        self.last_telemetry_lock_wait_ms
            .store(lock_wait_ms, Ordering::Relaxed);
        self.last_telemetry_rtt_ms.store(rtt_ms, Ordering::Relaxed);
        self.telemetry_outcome_packed.store(
            pack_telemetry_outcome(status, WorkerIpcErrorKind::None, 0),
            Ordering::Release,
        );
    }

    pub(crate) fn record_telemetry_err(
        &self,
        lock_wait_ms: u64,
        rtt_ms: u64,
        status: Option<u16>,
        kind: WorkerIpcErrorKind,
    ) -> u32 {
        self.last_telemetry_lock_wait_ms
            .store(lock_wait_ms, Ordering::Relaxed);
        self.last_telemetry_rtt_ms.store(rtt_ms, Ordering::Relaxed);
        let (_, _, prev_streak) =
            unpack_telemetry_outcome(self.telemetry_outcome_packed.load(Ordering::Relaxed));
        let streak = prev_streak.saturating_add(1);
        self.telemetry_outcome_packed.store(
            pack_telemetry_outcome(status.unwrap_or(0), kind, streak),
            Ordering::Release,
        );
        streak
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_ping_thread(
    core_url: String,
    worker_id: String,
    worker_token: String,
    game_code: String,
    app_id: u32,
    pid: u32,
    interval_ms: u64,
    diag: Arc<WorkerLoopDiagnostics>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<std::thread::JoinHandle<()>, String> {
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    let handle = std::thread::Builder::new()
        .name("worker-dko-ping".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(format!("ping runtime init failed: {e}")));
                    return;
                }
            };
            rt.block_on(async move {
                let ping_ipc = match CoreIpcClient::new(
                    &core_url,
                    worker_id,
                    worker_token,
                    game_code,
                    app_id,
                ) {
                    Ok(c) => {
                        let _ = ready_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(format!("ping ipc init failed: {e}")));
                        return;
                    }
                };
                let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    if *stop_rx.borrow() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => break,
                        _ = ticker.tick() => {
                            let req = diag.build_ping_request(ping_ipc.worker_id(), pid);
                            let t0 = Instant::now();
                            let ping_res = tokio::select! {
                                biased;
                                _ = stop_rx.changed() => break,
                                res = ping_ipc.ping(&req) => res,
                            };
                            let rtt_ms = t0.elapsed().as_millis() as u64;
                            match ping_res {
                                Ok(_) => diag.record_ping_ok(rtt_ms),
                                Err(fail) => diag.record_ping_err(rtt_ms, fail.kind),
                            }
                            ticker.reset();
                        }
                    }
                }
            });
        })
        .map_err(|e| format!("failed to spawn worker-dko-ping thread: {e}"))?;

    match ready_rx.recv() {
        Ok(Ok(())) => Ok(handle),
        Ok(Err(err)) => {
            let _ = handle.join();
            Err(err)
        }
        Err(_) => {
            let _ = handle.join();
            Err("worker-dko-ping thread exited before initialization".into())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_telemetry_thread(
    core_url: String,
    worker_id: String,
    worker_token: String,
    game_code: String,
    app_id: u32,
    pid: u32,
    interval_ms: u64,
    snaps: Arc<RwLock<BTreeMap<String, DkoAccountSnap>>>,
    cycle: Arc<AtomicU64>,
    accounts: Arc<Vec<AssignedAccountInfo>>,
    config_summary: String,
    live_gameplay: bool,
    live_export: bool,
    diag: Arc<WorkerLoopDiagnostics>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<std::thread::JoinHandle<()>, String> {
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    let handle = std::thread::Builder::new()
        .name("worker-dko-telemetry".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(format!("telemetry runtime init failed: {e}")));
                    return;
                }
            };
            rt.block_on(async move {
                let telemetry_ipc = match CoreIpcClient::new(
                    &core_url,
                    worker_id,
                    worker_token,
                    game_code,
                    app_id,
                ) {
                    Ok(c) => {
                        let _ = ready_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(format!("telemetry ipc init failed: {e}")));
                        return;
                    }
                };
                let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    if *stop_rx.borrow() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => break,
                        _ = ticker.tick() => {
                            let c = cycle.fetch_add(1, Ordering::Relaxed) + 1;
                            let lock_t0 = Instant::now();
                            let snap_clone = snaps
                                .read()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            let lock_wait_ms = lock_t0.elapsed().as_millis() as u64;
                            diag.last_telemetry_lock_wait_ms
                                .store(lock_wait_ms, Ordering::Relaxed);
                            if *stop_rx.borrow() {
                                break;
                            }
                            let reports = build_reports(
                                &accounts,
                                &snap_clone,
                                &config_summary,
                                live_gameplay,
                                live_export,
                                c,
                            );
                            let req_t0 = Instant::now();
                            let hb_res = tokio::select! {
                                biased;
                                _ = stop_rx.changed() => break,
                                res = telemetry_ipc.heartbeat_with_diag(pid, reports) => res,
                            };
                            let rtt_ms = req_t0.elapsed().as_millis() as u64;
                            match hb_res {
                                Ok(status) => diag.record_telemetry_ok(lock_wait_ms, rtt_ms, status),
                                Err(fail) => {
                                    let _ = diag.record_telemetry_err(
                                        lock_wait_ms,
                                        rtt_ms,
                                        fail.status,
                                        fail.kind,
                                    );
                                }
                            }
                            ticker.reset();
                        }
                    }
                }
            });
        })
        .map_err(|e| format!("failed to spawn worker-dko-telemetry thread: {e}"))?;

    match ready_rx.recv() {
        Ok(Ok(())) => Ok(handle),
        Ok(Err(err)) => {
            let _ = handle.join();
            Err(err)
        }
        Err(_) => {
            let _ = handle.join();
            Err("worker-dko-telemetry thread exited before initialization".into())
        }
    }
}

async fn join_thread_bounded(
    name: &'static str,
    handle: std::thread::JoinHandle<()>,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while !handle.is_finished() {
        if Instant::now() >= deadline {
            eprintln!(
                "[worker-dko] {name} thread did not exit within {}ms; detaching",
                timeout.as_millis()
            );
            return false;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let _ = handle.join();
    true
}

#[derive(Debug, Parser)]
#[command(
    name = "worker-dko",
    about = "SteamHub production hot-plug worker for Dungekon Online (AppID 5639130)"
)]
struct Cli {
    #[arg(long, alias = "ipc-url")]
    core_url: String,
    #[arg(long, default_value = "worker-dko-g1")]
    worker_id: String,
    #[arg(long)]
    worker_token: Option<String>,
    #[arg(long, default_value = "dko")]
    game_code: String,
    #[arg(long, default_value_t = APP_ID_DKO)]
    app_id: u32,
    #[arg(long, alias = "data-dir")]
    worker_data_dir: Option<PathBuf>,
    #[arg(long, default_value_t = false)]
    enable_live_session: bool,
    #[arg(long, default_value_t = false)]
    enable_live_gameplay: bool,
    #[arg(long, default_value_t = false)]
    enable_live_export: bool,
    #[arg(long, default_value_t = false)]
    enable_manual_trade_house: bool,
    #[arg(long, default_value_t = false)]
    allow_char_create: bool,
    #[arg(long, default_value = "knight")]
    default_class: String,
    #[arg(long, default_value_t = 0)]
    min_export_value_minor: i64,
    #[arg(long, default_value_t = 1)]
    market_currency: u32,
    #[arg(long, default_value_t = false)]
    allow_loopback: bool,
    #[arg(long, default_value_t = false)]
    allow_host_tun: bool,
    #[arg(long, default_value_t = false)]
    synthetic_demo_market: bool,
    #[arg(long, default_value = DEFAULT_SERVER_URL)]
    server_base_url: String,
    #[arg(long, default_value = DEFAULT_BUILD)]
    build: String,
    #[arg(long, default_value = DEFAULT_CLIENT_HASH)]
    client_hash: String,
    #[arg(long, default_value_t = 15_000)]
    step_interval_ms: u64,
    #[arg(long)]
    max_cycles: Option<u64>,
}

fn resolve_worker_token(cli_fallback: Option<String>) -> Result<String, String> {
    if let Ok(tok) = std::env::var("STEAM_HUB_WORKER_TOKEN") {
        if !tok.trim().is_empty() {
            return Ok(tok);
        }
    }
    if let Some(tok) = cli_fallback.filter(|t| !t.trim().is_empty()) {
        return Ok(tok);
    }
    Err("missing STEAM_HUB_WORKER_TOKEN env var or --worker-token".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    let resolved_data_dir = cli.worker_data_dir.clone().or_else(|| {
        std::env::var("STEAM_HUB_WORKER_DATA_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
    });
    let effective_live_gameplay =
        cli.enable_live_gameplay && (cli.enable_live_session || cli.allow_loopback);
    let effective_live_export = effective_live_gameplay && cli.enable_live_export;
    let effective_manual_trade_house = effective_live_gameplay && cli.enable_manual_trade_house;

    if effective_live_gameplay && resolved_data_dir.is_none() && !cli.allow_loopback {
        return Err(
            "--enable-live-gameplay requires --worker-data-dir/--data-dir or STEAM_HUB_WORKER_DATA_DIR"
                .into(),
        );
    }

    let step_interval_ms = cli.step_interval_ms.clamp(50, 60_000);
    let config_summary = format!(
        "cls={} minExp={} cur={} create={}",
        cli.default_class, cli.min_export_value_minor, cli.market_currency, cli.allow_char_create
    );

    let worker_token = resolve_worker_token(cli.worker_token.clone())?;
    let ipc = CoreIpcClient::new(
        &cli.core_url,
        cli.worker_id.clone(),
        worker_token.clone(),
        cli.game_code.clone(),
        cli.app_id,
    )?;
    let pid = std::process::id();

    let reg = ipc.register(pid, "Dungekon Online", false).await?;

    let snaps: Arc<RwLock<BTreeMap<String, DkoAccountSnap>>> =
        Arc::new(RwLock::new(BTreeMap::new()));
    let pending_ticket_releases: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let price_state = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let cycle = Arc::new(AtomicU64::new(0));
    let accounts_arc = Arc::new(reg.assigned_accounts.clone());
    let (stop_tx, stop_rx) = watch::channel(false);
    let loop_diag = Arc::new(WorkerLoopDiagnostics::new());

    let ping_thread = spawn_ping_thread(
        cli.core_url.clone(),
        cli.worker_id.clone(),
        worker_token.clone(),
        cli.game_code.clone(),
        cli.app_id,
        pid,
        reg.heartbeat_interval_ms.max(500),
        Arc::clone(&loop_diag),
        stop_rx.clone(),
    )?;

    let telemetry_thread = match spawn_telemetry_thread(
        cli.core_url.clone(),
        cli.worker_id.clone(),
        worker_token,
        cli.game_code.clone(),
        cli.app_id,
        pid,
        reg.heartbeat_interval_ms.max(1_500),
        Arc::clone(&snaps),
        Arc::clone(&cycle),
        Arc::clone(&accounts_arc),
        config_summary,
        effective_live_gameplay,
        effective_live_export,
        Arc::clone(&loop_diag),
        stop_rx.clone(),
    ) {
        Ok(h) => h,
        Err(err) => {
            let _ = stop_tx.send(true);
            let _ = ping_thread.join();
            return Err(err.into());
        }
    };

    let mut bg_tasks = tokio::task::JoinSet::new();
    {
        let tc_ipc = ipc.clone();
        let tc_pending = Arc::clone(&pending_ticket_releases);
        let mut tc_stop = stop_rx.clone();
        bg_tasks.spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(TICKET_CLEANUP_POLL_SECS));
            loop {
                tokio::select! {
                    _ = tc_stop.changed() => break,
                    _ = ticker.tick() => {
                        tokio::select! {
                            _ = tc_stop.changed() => break,
                            _ = drain_pending_ticket_releases(&tc_ipc, &tc_pending) => {}
                        }
                    }
                }
            }
        });
    }

    if let Ok(snap) = ipc.fetch_price_snapshot().await {
        *price_state.write().unwrap_or_else(|e| e.into_inner()) = CachedPriceSnapshot {
            response: Some(snap),
            fetched_at_ms: now_utc_ms_u64(),
        };
    }
    {
        let p_ipc = ipc.clone();
        let p_state = Arc::clone(&price_state);
        let mut p_stop = stop_rx.clone();
        bg_tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = p_stop.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(PRICE_SNAPSHOT_POLL_SECS)) => {
                        if let Ok(snap) = p_ipc.fetch_price_snapshot().await {
                            *p_state.write().unwrap_or_else(|e| e.into_inner()) = CachedPriceSnapshot {
                                response: Some(snap),
                                fetched_at_ms: now_utc_ms_u64(),
                            };
                        }
                    }
                }
            }
        });
    }

    let trade_queues = trade_house::new_trade_order_queues();
    {
        let poll_ipc = ipc.clone();
        let poll_queues = Arc::clone(&trade_queues);
        let mut poll_stop = stop_rx.clone();
        let assigned_set: std::collections::BTreeSet<String> = reg
            .assigned_accounts
            .iter()
            .filter(|a| a.enabled)
            .map(|a| a.steam_id.clone())
            .collect();
        bg_tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = poll_stop.changed() => {
                        if *poll_stop.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
                if *poll_stop.borrow() {
                    break;
                }
                if let Ok(orders) = poll_ipc.dko_trade_poll(None, Some(32)).await {
                    for order in orders {
                        if assigned_set.contains(&order.steam_id) {
                            trade_house::push_trade_order(&poll_queues, order);
                        } else {
                            let _ = poll_ipc
                                .dko_trade_report(
                                    &order.order_id,
                                    platform_ipc::DkoTradeOrderStatus::Rejected,
                                    Some("account is not assigned/enabled on active worker-dko".into()),
                                    None,
                                )
                                .await;
                        }
                    }
                }
            }
        });
    }

    let runner_opts = DkoRunnerOptions {
        server_base_url: cli.server_base_url.clone(),
        build: cli.build.clone(),
        client_hash: cli.client_hash.clone(),
        worker_data_dir: resolved_data_dir,
        allow_loopback: cli.allow_loopback,
        allow_host_tun: cli.allow_host_tun,
        enable_live_session: cli.enable_live_session,
        enable_live_gameplay: effective_live_gameplay,
        enable_live_export: effective_live_export,
        enable_manual_trade_house: effective_manual_trade_house,
        trade_queues: Some(Arc::clone(&trade_queues)),
        allow_char_create: cli.allow_char_create,
        default_class: cli.default_class.clone(),
        min_export_value_minor: cli.min_export_value_minor,
        market_currency: cli.market_currency,
        synthetic_demo_market: cli.synthetic_demo_market,
        step_interval_ms,
        max_cycles: cli.max_cycles,
        request_timeout_ms: 25_000,
        op_timeout_ms: 30_000,
    };

    let mut worker_tasks = tokio::task::JoinSet::new();
    for acc in reg.assigned_accounts.iter().filter(|a| a.enabled) {
        worker_tasks.spawn(run_dko_account(
            ipc.clone(),
            acc.clone(),
            runner_opts.clone(),
            Arc::clone(&price_state),
            Arc::clone(&snaps),
            Arc::clone(&pending_ticket_releases),
            stop_rx.clone(),
        ));
    }

    let _ = tokio::signal::ctrl_c().await;
    let _ = stop_tx.send(true);

    let drain_fut = async {
        while worker_tasks.join_next().await.is_some() {}
        while bg_tasks.join_next().await.is_some() {}
    };
    if tokio::time::timeout(Duration::from_secs(GRACEFUL_DRAIN_TIMEOUT_SECS), drain_fut)
        .await
        .is_err()
    {
        worker_tasks.abort_all();
        bg_tasks.abort_all();
        while worker_tasks.join_next().await.is_some() {}
        while bg_tasks.join_next().await.is_some() {}
    }

    for (name, handle) in [
        ("worker-dko-ping", ping_thread),
        ("worker-dko-telemetry", telemetry_thread),
    ] {
        let _ = join_thread_bounded(name, handle, Duration::from_secs(THREAD_JOIN_TIMEOUT_SECS))
            .await;
    }

    let _ = tokio::time::timeout(
        Duration::from_secs(SHUTDOWN_TICKET_DRAIN_TIMEOUT_SECS),
        drain_pending_ticket_releases(&ipc, &pending_ticket_releases),
    )
    .await;
    let _ = ipc.release_client().await;
    Ok(())
}
