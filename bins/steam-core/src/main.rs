//! `steam-core` — Production Multi-Game Hot-Pluggable Platform Core.
//!
//! Security & Concurrency Invariants:
//! - Dual-listener separation: Admin UI (`127.0.0.1:{port}`) and Internal Worker IPC
//!   (`127.0.0.1:{ephemeral_ipc_port}`) are bound separately; workers never receive the Admin URL.
//! - Zero-cookie Admin UI auth: NO cross-port `127.0.0.1` cookie is ever issued. Direct loopback
//!   `GET /` serves `index.html` with `<meta name="control-token">` injected, `Referrer-Policy:
//!   no-referrer`, `X-Frame-Options: DENY`, and `Cache-Control: no-store`; `/platform-auth.js`
//!   attaches `x-control-token` on every `/api/*` request. All `/api/*` reads & writes require
//!   constant-time (`subtle::ConstantTimeEq`) `x-control-token` + strict `Host`, `Sec-Fetch-Site`,
//!   and (on non-GET) `Origin` checks.
//! - Atomic owner-only secret file creation (`create_owner_only_file`) applies a protected DACL at
//!   `CreateFileW` time BEFORE writing bytes; SQLite DB + WAL/SHM/lock and DPAPI files enforce ACLs.
//! - Plugins are verified via streaming SHA-256 + Windows reparse/junction/hardlink checks,
//!   optionally bound to operator-approved `expectedSha256`, atomically staged into ACL-protected
//!   `.private/staged-plugins/<instance_id>.exe`, and launched via `CREATE_SUSPENDED` + Low-Integrity
//!   Restricted Token + minimal whitelisted environment + `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`
//!   (inheriting ONLY `\\.\NUL`) + single-process Win32 Job Object (`KILL_ON_JOB_CLOSE`,
//!   `ACTIVE_PROCESS_LIMIT=1`, `UILIMIT_ALL`) with per-instance token via `STEAM_HUB_WORKER_TOKEN`.
//! - All plugin lifecycle operations (`load`, `unload`, `restart`, `set_accounts`, Watchdog) are
//!   serialized per `game_code` via async mutexes and keyed by monotonic `instance_id` generations.
//!   `managed_plugins` retains the record until Job termination + broker release succeed.

mod admin_api;
mod auth;
mod dko_oracle;
mod dko_trade;
mod ipc_api;
mod state;
#[cfg(test)]
mod tests;

use a3_win::layout::{canonical_location, contains_location, reject_redirected_path};
use axum::{
    middleware,
    routing::{get, post},
    Router,
};
use clap::Parser;
use platform_broker::SharedSteamBroker;
use platform_gate::SteamCommunityGate;
use platform_market::price_refresh::{
    format_steam_web_cookie_pair, SharedWebCookieFuture, SharedWebCookieProvider,
};
use platform_market::{build_tbh_api_router, PriceRefreshConfig, ServeOptions, WebPanelState};
use platform_win::{
    create_owner_only_file, restrict_path_to_current_user, set_host_data_dir_nwnr_acl,
    set_staged_dir_acl,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, RwLock};

use admin_api::{
    api_account_network, api_account_network_bind, api_accounts, api_daemon_state,
    api_hub_overview, api_hub_plugins, api_market_income, api_market_status, api_onboarding,
    api_plugin_claim_free_license, api_plugin_load, api_plugin_restart, api_plugin_set_accounts,
    api_plugin_unload, api_resolve_blocked, api_set_active_worker, api_state_detail_routed,
    api_state_routed, api_state_stream_routed, api_templates, api_trigger_coalesced_sweep,
};
use auth::{
    admin_security_middleware, ipc_host_middleware, random_hex_256, serve_index, serve_static,
};
use ipc_api::{
    internal_acquire_presence, internal_dko_sim_step, internal_heartbeat, internal_market_enqueue,
    internal_market_price_snapshot, internal_ping, internal_proxy_lease,
    internal_proxy_report_transport_error, internal_register, internal_release_client,
    internal_release_ticket, internal_report_429, internal_steam_inventory,
    internal_tbh_readonly_probe, internal_ticket,
    spawn_supervisors,
};
use state::{CoreState, TempFileGuard};

#[derive(Debug, Parser)]
#[command(name = "steam-core", about = "Production Hot-Pluggable Steam Multi-Game Core")]
struct Cli {
    #[arg(long, default_value_t = 18775)]
    port: u16,
    #[arg(long, default_value = "app/public")]
    public_dir: PathBuf,
    #[arg(long, default_value = "plugins")]
    plugins_dir: PathBuf,
    /// Optional DPAPI + SQLite WAL data directory (isolated gray-box or production pool dir).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Explicitly allow live Steam CM & live read-only worker sessions (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_live_session: bool,
    /// Explicitly allow live gameplay writes inside non-readonly sandboxed workers (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_live_gameplay: bool,
    /// Explicitly allow live pool runtime orchestration & resident proxy pool (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_pool_runtime: bool,
    /// Explicitly allow live Steam market writes (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_live_market: bool,
    /// Explicitly allow automatic Steam market listing & repricing (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_auto_list_market: bool,
    /// Explicitly allow Steam gift / Cyber purchase workflow (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_steam_gift: bool,
    /// Explicitly allow periodic Steam market price refresh scanner (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_price_refresh: bool,
    /// Explicitly allow automatic resident proxy self-heal (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    enable_proxy_self_heal: bool,
    /// Optional Clash subscription / YAML path for proxy self-heal & market sweeps.
    #[arg(long)]
    clash_config: Option<PathBuf>,
    /// Primary Steam AppID for periodic market price scanning & UI price baselines (default 5367810 = BoS).
    #[arg(long, default_value_t = 5367810)]
    price_app_id: u32,
    /// Optional comma-separated secondary Steam AppIDs for periodic market price scanning (e.g. `5639130`).
    #[arg(long)]
    price_secondary_app_ids: Option<String>,
    /// Market price currency ID (default 1 = USD).
    #[arg(long, default_value_t = 1)]
    price_currency: i64,
    #[arg(long, default_value_t = 300)]
    price_refresh_interval_secs: u64,
    #[arg(long, default_value_t = 15)]
    price_max_pages: u32,
    #[arg(long, default_value_t = 2000)]
    price_page_gap_ms: u64,
    /// Explicitly allow host-TUN direct CM connections when no local auth proxy bridge is active.
    #[arg(long, default_value_t = false)]
    allow_host_tun: bool,
    /// Explicitly allow non-readonly workers to claim free Steam licenses (fail-closed: default false).
    #[arg(long, default_value_t = false)]
    allow_free_license_claim: bool,
    #[arg(long, default_value_t = 12)]
    demo_accounts: usize,
    #[arg(long, default_value_t = 30000)]
    worker_lease_ttl_ms: u64,
    #[arg(long)]
    live_broker_exe: Option<PathBuf>,
    #[arg(long)]
    login_id: Option<u32>,
    /// Optional comma-separated SteamID allowlist to scope a gray-box verification run.
    #[arg(long)]
    only_steam_ids: Option<String>,
    /// Optional path to write owner-only admin session bootstrap JSON.
    #[arg(long)]
    admin_session_file: Option<PathBuf>,
    /// Lock steam-core to a single game (auto-loads on startup and disables hot-plug endpoints).
    #[arg(long)]
    standalone_game: Option<String>,
}

/// Shared Steam Community web cookie provider backed by `CoreState`'s single `SharedSteamBroker`.
/// Uses `Weak<CoreState>` so `CoreState -> panel -> orchestrator -> provider` never forms a cycle.
struct CoreSharedWebCookieProvider {
    state: std::sync::Weak<CoreState>,
}

impl SharedWebCookieProvider for CoreSharedWebCookieProvider {
    fn fetch_web_cookie_for_account<'a>(
        &'a self,
        steam_id: &'a str,
        account: &'a str,
    ) -> SharedWebCookieFuture<'a> {
        let weak = self.state.clone();
        let steam_id = steam_id.to_string();
        let requested_account = account.to_string();
        Box::pin(async move {
            let Some(state) = weak.upgrade() else {
                return Err("steam-core is shutting down".to_string());
            };

            let acct_row = state
                .accounts
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .find(|a| a.steam_id == steam_id)
                .cloned();
            let cred_account = state
                .private_creds
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&steam_id)
                .map(|c| c.account.clone());

            if acct_row.is_none() && cred_account.is_none() {
                return Ok(None);
            }
            if let Some(ref row) = acct_row {
                if !row.enabled {
                    return Err(format!("account {steam_id} is disabled in steam-core"));
                }
            }
            if !state.enable_live_session {
                return Err(
                    "live Steam CM session is disabled on steam-core (--enable-live-session=false)"
                        .to_string(),
                );
            }
            let effective_account = match cred_account.or_else(|| acct_row.map(|r| r.account)) {
                Some(a) if !a.is_empty() => {
                    if !requested_account.is_empty() && a != requested_account {
                        return Err(format!("managed account mismatch for {steam_id}"));
                    }
                    a
                }
                _ => requested_account,
            };

            if state.broker.is_eof() {
                state
                    .broker
                    .respawn_if_eof()
                    .await
                    .map_err(|e| format!("shared SteamBroker respawn failed: {e}"))?;
            }

            let mut last_err = String::new();
            for attempt in 0..2 {
                let rev = state.ensure_live_cm_connected(&steam_id).await?;
                match state
                    .broker
                    .fetch_web_access_token(&steam_id, &effective_account, rev)
                    .await
                {
                    Ok(access_token) => {
                        let pair = format_steam_web_cookie_pair(&steam_id, &access_token)?;
                        return Ok(Some(pair));
                    }
                    Err(platform_broker::BrokerError::RemoteFailure { ref name, .. })
                        if attempt == 0 && name == "SESSION_NOT_CONNECTED" =>
                    {
                        last_err = format!("SESSION_NOT_CONNECTED for {steam_id}");
                        continue;
                    }
                    Err(err) => {
                        return Err(format!(
                            "shared SteamBroker fetch_web_access_token failed for {steam_id}: {err}"
                        ));
                    }
                }
            }
            Err(format!(
                "shared SteamBroker fetch_web_access_token failed for {steam_id}: {last_err}"
            ))
        })
    }
}

pub(crate) fn build_admin_router(state: Arc<CoreState>) -> Router {
    let base = Router::new()
        .route("/", get(serve_index))
        .route("/api/hub/overview", get(api_hub_overview))
        .route("/api/hub/plugins", get(api_hub_plugins))
        .route(
            "/api/hub/plugins/:game_code/accounts",
            post(api_plugin_set_accounts),
        )
        .route("/api/hub/plugins/:game_code/load", post(api_plugin_load))
        .route(
            "/api/hub/plugins/:game_code/unload",
            post(api_plugin_unload),
        )
        .route(
            "/api/hub/plugins/:game_code/restart",
            post(api_plugin_restart),
        )
        .route(
            "/api/hub/plugins/:game_code/claim-free-license",
            post(api_plugin_claim_free_license),
        )
        .route("/api/hub/active-worker", post(api_set_active_worker))
        .route("/api/hub/market/resolve-blocked", post(api_resolve_blocked))
        .route("/api/account-network-bind", post(api_account_network_bind))
        .route(
            "/api/hub/gate/coalesce-sweep",
            post(api_trigger_coalesced_sweep),
        )
        .route("/api/state", get(api_state_routed))
        .route("/api/state-stream", get(api_state_stream_routed))
        .route("/api/state-detail", get(api_state_detail_routed))
        .route(
            "/api/dko/trade/inventory",
            get(dko_trade::api_dko_trade_inventory),
        )
        .route(
            "/api/dko/trade/orders",
            get(dko_trade::api_dko_trade_orders_list).post(dko_trade::api_dko_trade_orders_create),
        )
        .route(
            "/api/dko/trade/orders/:order_id/cancel",
            post(dko_trade::api_dko_trade_order_cancel),
        )
        .route("/:file", get(serve_static))
        .with_state(Arc::clone(&state));

    let combined = if let Some(ref panel) = state.panel {
        // Full `/api/*` projection backed by `WebPanelState`,
        // with `/api/hub/*` and active-worker-routed `/api/state*` taking precedence.
        base.merge(build_tbh_api_router(Arc::clone(panel)))
    } else {
        // Offline / demo fallback router (zero data_dir).
        base.merge(
            Router::new()
                .route("/api/onboarding", get(api_onboarding).post(api_onboarding))
                .route("/api/templates", get(api_templates))
                .route("/api/accounts", get(api_accounts))
                .route("/api/account-network", get(api_account_network))
                .route("/api/market/status", get(api_market_status))
                .route("/api/market/income", get(api_market_income))
                .route("/api/daemon/state", get(api_daemon_state))
                .with_state(Arc::clone(&state)),
        )
    };

    combined.layer(middleware::from_fn_with_state(
        state,
        admin_security_middleware,
    ))
}

pub(crate) fn build_ipc_router(state: Arc<CoreState>) -> Router {
    Router::new()
        .route("/internal/workers/register", post(internal_register))
        .route("/internal/workers/ping", post(internal_ping))
        .route("/internal/workers/heartbeat", post(internal_heartbeat))
        .route(
            "/internal/steam/acquire-presence",
            post(internal_acquire_presence),
        )
        .route("/internal/steam/ticket", post(internal_ticket))
        .route(
            "/internal/steam/release-ticket",
            post(internal_release_ticket),
        )
        .route(
            "/internal/steam/tbh-readonly-probe",
            post(internal_tbh_readonly_probe),
        )
        .route("/internal/steam/inventory", post(internal_steam_inventory))
        .route(
            "/internal/steam/release-client",
            post(internal_release_client),
        )
        .route("/internal/market/enqueue", post(internal_market_enqueue))
        .route(
            "/internal/market/price-snapshot",
            post(internal_market_price_snapshot),
        )
        .route("/internal/proxy/lease", post(internal_proxy_lease))
        .route(
            "/internal/proxy/report-transport-error",
            post(internal_proxy_report_transport_error),
        )
        .route("/internal/gate/report-429", post(internal_report_429))
        .route("/internal/dko/sim-step", post(internal_dko_sim_step))
        .route(
            "/internal/dko/trade/poll",
            post(dko_trade::internal_dko_trade_poll),
        )
        .route(
            "/internal/dko/trade/report",
            post(dko_trade::internal_dko_trade_report),
        )
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            ipc_host_middleware,
        ))
        .with_state(state)
}

/// Safely cleans stale `*.exe` files in `stage_dir` ONLY after rejecting directory/entry
/// reparse points and verifying canonical containment inside `stage_dir`.
fn clean_stage_dir_safely(stage_dir: &Path) -> Result<(), String> {
    if !stage_dir.exists() {
        std::fs::create_dir_all(stage_dir).map_err(|e| e.to_string())?;
    }
    reject_redirected_path(stage_dir).map_err(|e| {
        format!(
            "refusing redirected stage_dir {}: {e}",
            stage_dir.display()
        )
    })?;
    set_staged_dir_acl(stage_dir).map_err(|e| e.to_string())?;
    let canon_root = canonical_location(stage_dir).map_err(|e| e.to_string())?;
    if let Ok(rd) = std::fs::read_dir(&canon_root) {
        for entry in rd.flatten() {
            let p = entry.path();
            if reject_redirected_path(&p).is_err() {
                continue;
            }
            let Ok(canon_p) = canonical_location(&p) else {
                continue;
            };
            if !contains_location(&canon_root, &canon_p) {
                continue;
            }
            let is_regular_exe = std::fs::symlink_metadata(&canon_p)
                .map(|m| m.file_type().is_file())
                .unwrap_or(false)
                && canon_p
                    .extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("exe"));
            if is_regular_exe {
                let _ = std::fs::remove_file(&canon_p);
            }
        }
    }
    Ok(())
}

fn enforce_sqlite_sidecar_acls(db_path: &Path) -> Result<(), String> {
    restrict_path_to_current_user(db_path)
        .map_err(|e| format!("failed to enforce ACL on {}: {e}", db_path.display()))?;
    if let Some(parent) = db_path.parent() {
        let lock = parent.join("hub-core.lock");
        if lock.exists() {
            restrict_path_to_current_user(&lock)
                .map_err(|e| format!("failed to enforce ACL on {}: {e}", lock.display()))?;
        }
    }
    for suffix in ["-wal", "-shm"] {
        let mut name = db_path.as_os_str().to_os_string();
        name.push(suffix);
        let sidecar = PathBuf::from(name);
        if sidecar.exists() {
            restrict_path_to_current_user(&sidecar)
                .map_err(|e| format!("failed to enforce ACL on {}: {e}", sidecar.display()))?;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if cli.enable_live_gameplay && (!cli.enable_live_session || cli.data_dir.is_none()) {
        return Err(
            "--enable-live-gameplay requires BOTH --enable-live-session and --data-dir (fail-closed)"
                .into(),
        );
    }
    let only_sids: Option<BTreeSet<String>> = cli.only_steam_ids.as_ref().map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    });

    // Bind BOTH listeners BEFORE opening/recovering SQLite (fail fast if port is already occupied).
    let admin_addr = SocketAddr::from(([127, 0, 0, 1], cli.port));
    let admin_listener = tokio::net::TcpListener::bind(admin_addr).await?;
    let ipc_listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
    let ipc_port = ipc_listener.local_addr()?.port();

    let public_dir_canon = canonical_location(&cli.public_dir)?;

    let (accounts, private_creds, gate, persisted_subsets) =
        if let Some(ref data_dir) = cli.data_dir {
            let dd = data_dir.clone();
            let filter_clone = only_sids.clone();
            let live_flag = cli.enable_live_session;
            let pool_rt_flag = cli.enable_pool_runtime;
            let allow_tun = cli.allow_host_tun;
            let (accts, creds) = tokio::task::spawn_blocking(move || {
                reject_redirected_path(&dd)
                    .map_err(|e| format!("unsafe data_dir {}: {e}", dd.display()))?;
                set_host_data_dir_nwnr_acl(&dd)
                    .map_err(|e| format!("failed to enforce NWNR ACL on data_dir {}: {e}", dd.display()))?;
                CoreState::load_dpapi_pool_blocking(
                    &dd,
                    filter_clone.as_ref(),
                    live_flag,
                    pool_rt_flag,
                    allow_tun,
                )
            })
            .await??;
            let db_path = data_dir.join("hub-market-queue.sqlite");
            let db_path_acl = db_path.clone();
            let now = CoreState::now_ms();
            let gate = tokio::task::spawn_blocking(move || {
                let g = SteamCommunityGate::open_with_sqlite(&db_path, 250, 100, now)
                    .map_err(|e| e.to_string())?;
                enforce_sqlite_sidecar_acls(&db_path_acl)?;
                Ok::<SteamCommunityGate, String>(g)
            })
            .await??;
            let dd_sub = data_dir.clone();
            let subsets =
                tokio::task::spawn_blocking(move || CoreState::load_persisted_subsets(&dd_sub))
                    .await??;
            println!(
                "[steam-core] loaded {} DPAPI accounts (creds={}) + SQLite WAL market gate from {}",
                accts.len(),
                creds.len(),
                data_dir.display()
            );
            (accts, creds, Arc::new(gate), subsets)
        } else {
            (
                CoreState::seed_demo_accounts(cli.demo_accounts),
                BTreeMap::new(),
                Arc::new(SteamCommunityGate::new(250, 100)),
                BTreeMap::new(),
            )
        };

    let (broker, bindings_guard) = if cli.enable_live_session {
        let exe = cli.live_broker_exe.ok_or(
            "--enable-live-session requires --live-broker-exe pointing to SteamBroker.exe (SteamKit2 3.5.0)",
        )?;
        let tmp_dir = PathBuf::from(".private/tmp");
        let bindings_path = tmp_dir.join(format!(
            "core-bindings-{}-{}.json",
            std::process::id(),
            &random_hex_256()[..12]
        ));
        let bindings_map: BTreeMap<String, String> = accounts
            .iter()
            .map(|a| (a.account.clone(), a.steam_id.clone()))
            .collect();
        // Atomic owner-only DACL at file creation time + TempFileGuard BEFORE spawn_live!
        create_owner_only_file(&bindings_path, &serde_json::to_vec(&bindings_map)?)?;
        let guard = TempFileGuard(Some(bindings_path.clone()));
        let b = SharedSteamBroker::spawn_live(exe, bindings_path, cli.login_id, false).await?;
        (b, guard)
    } else {
        (SharedSteamBroker::synthetic(), TempFileGuard(None))
    };

    let control_token = format!("plat-{}", random_hex_256());
    let bootstrap_url = format!("http://127.0.0.1:{}/", cli.port);

    let admin_session_path = cli
        .admin_session_file
        .unwrap_or_else(|| PathBuf::from(format!(".private/tmp/admin-session-{}.json", cli.port)));
    let _ = std::fs::remove_file(&admin_session_path);
    let session_doc = json!({
        "port": cli.port,
        "ipcPort": ipc_port,
        "bootstrapUrl": bootstrap_url,
        "controlToken": control_token,
    });
    create_owner_only_file(
        &admin_session_path,
        &serde_json::to_vec_pretty(&session_doc)?,
    )?;
    let admin_session_guard = TempFileGuard(Some(admin_session_path.clone()));

    let stage_dir = PathBuf::from(format!(".private/staged-plugins/pid-{}", std::process::id()));
    clean_stage_dir_safely(&stage_dir)?;
    let synthetic_gate_mode = cli.data_dir.is_none() && !cli.enable_live_session;

    let panel = if let Some(ref dd) = cli.data_dir {
        let price_refresh = if cli.enable_price_refresh {
            let mut secondary_app_ids = Vec::new();
            if let Some(ref raw) = cli.price_secondary_app_ids {
                for tok in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let parsed: u32 = tok.parse().map_err(|_| {
                        format!("invalid --price-secondary-app-ids entry '{tok}': expected numeric Steam AppID")
                    })?;
                    if !platform_ipc::is_supported_live_market_app_id(parsed) {
                        return Err(format!(
                            "unsupported --price-secondary-app-ids AppID {parsed} (supported: {:?})",
                            platform_ipc::SUPPORTED_LIVE_MARKET_APP_IDS
                        )
                        .into());
                    }
                    if parsed != cli.price_app_id && !secondary_app_ids.contains(&parsed) {
                        secondary_app_ids.push(parsed);
                    }
                }
            }
            Some(PriceRefreshConfig {
                enabled: true,
                primary_app_id: cli.price_app_id,
                secondary_app_ids,
                interval_secs: cli.price_refresh_interval_secs.clamp(60, 86_400),
                max_pages: cli.price_max_pages.clamp(1, 50),
                page_gap_ms: cli.price_page_gap_ms.clamp(500, 30_000),
                currency: cli.price_currency,
                retention_hours: 720,
                raw_proxies: Vec::new(),
                clash_node: None,
                clash_config: cli.clash_config.clone(),
                scan_before_first_round: true,
                loopback_market_origin: None,
            })
        } else {
            None
        };
        let opts = ServeOptions {
            enable_pool_runtime: cli.enable_pool_runtime,
            enable_live_market: cli.enable_live_market,
            enable_auto_list_market: cli.enable_auto_list_market,
            enable_proxy_self_heal: cli.enable_proxy_self_heal,
            enable_steam_gift: cli.enable_steam_gift,
            clash_config: cli.clash_config.clone(),
            price_refresh,
            only_steam_ids: only_sids.clone(),
        };
        let p = WebPanelState::new(dd.clone(), opts)?;
        p.orchestrator().set_external_worker_managed(true);
        Some(p)
    } else {
        None
    };

    let plugin_runtime_root = PathBuf::from(".private/plugin-runtime");
    let dko_oracle_cfg = dko_oracle::DkoSimOracleConfig::discover(&cli.plugins_dir);
    let standalone_game = cli
        .standalone_game
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let initial_active_worker = standalone_game.clone().unwrap_or_default();
    let persisted_dko_orders = dko_trade::load_persisted_orders(cli.data_dir.as_deref());
    let state = Arc::new(CoreState {
        port: cli.port,
        ipc_port,
        enable_live_session: cli.enable_live_session,
        enable_live_gameplay: cli.enable_live_gameplay,
        enable_live_market: cli.enable_live_market,
        allow_host_tun: cli.allow_host_tun,
        allow_free_license_claim: cli.allow_free_license_claim,
        synthetic_gate_mode,
        price_currency: cli.price_currency,
        control_token,
        public_dir_canon,
        plugins_dir: cli.plugins_dir,
        stage_dir,
        plugin_runtime_root,
        data_dir: cli.data_dir,
        lease_ttl_ms: cli.worker_lease_ttl_ms.clamp(3_000, 60_000),
        next_instance_seq: AtomicU64::new(0),
        broker,
        _bindings_guard: bindings_guard,
        _admin_session_guard: admin_session_guard,
        gate,
        panel,
        accounts: RwLock::new(accounts),
        private_creds: RwLock::new(private_creds),
        plugin_subsets: RwLock::new(persisted_subsets),
        subsets_io_lock: Mutex::new(()),
        runtime_secrets_lock: Mutex::new(()),
        cm_connect_locks: Mutex::new(BTreeMap::new()),
        cm_bridges: tokio::sync::Mutex::new(BTreeMap::new()),
        active_cm_routes: RwLock::new(BTreeMap::new()),
        desired_presence: RwLock::new(BTreeMap::new()),
        ticket_revisions: Mutex::new(BTreeMap::new()),
        worker_bridges: tokio::sync::Mutex::new(state::WorkerBridgePool::default()),
        worker_tokens: RwLock::new(BTreeMap::new()),
        workers: RwLock::new(BTreeMap::new()),
        worker_liveness: RwLock::new(BTreeMap::new()),
        panel_sync_lock: Mutex::new(()),
        active_worker_code: RwLock::new(initial_active_worker),
        managed_plugins: Mutex::new(BTreeMap::new()),
        plugin_locks: Mutex::new(BTreeMap::new()),
        manifest_cache: Mutex::new(BTreeMap::new()),
        price_snapshot: RwLock::new(None),
        proxy_leases: RwLock::new(BTreeMap::new()),
        dko_oracle: dko_oracle::DkoSimOracle::new(dko_oracle_cfg),
        dko_trade_orders: Mutex::new(persisted_dko_orders),
        dko_runtime_dir: Mutex::new(None),
        standalone_game,
    });
    if let Some(ref panel) = state.panel {
        panel
            .orchestrator()
            .set_shared_web_cookie_provider(Some(Arc::new(CoreSharedWebCookieProvider {
                state: Arc::downgrade(&state),
            })));
    }
    spawn_supervisors(Arc::clone(&state));
    if let Some(sg) = state.standalone_game.clone() {
        let st_auto = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            let lock = st_auto.plugin_lock_for(&sg);
            let _guard = lock.lock().await;
            match st_auto.hot_load_plugin_locked(&sg, None).await {
                Ok(_) => {
                    *st_auto.active_worker_code.write().unwrap() = sg.clone();
                    st_auto.sync_workers_to_panel_snapshot();
                    println!("[steam-core] standalone mode auto-started '{sg}'");
                }
                Err(e) => {
                    eprintln!("[steam-core] standalone mode failed to auto-start '{sg}': {e}");
                }
            }
        });
    }

    let admin_app = build_admin_router(Arc::clone(&state));
    let ipc_app = build_ipc_router(Arc::clone(&state));

    println!(
        "[steam-core] admin=http://{admin_addr}/ ipc=http://127.0.0.1:{ipc_port}/ live_session={} session_file={}",
        cli.enable_live_session,
        admin_session_path.display()
    );

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    if state.panel.is_some() {
        let q_state = Arc::clone(&state);
        let mut rx_queue = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                let st_bg = Arc::clone(&q_state);
                let _ = tokio::task::spawn_blocking(move || {
                    let updated = st_bg.reconcile_hub_market_queue_from_ledgers();
                    if updated > 0 {
                        println!(
                            "[steam-core] reconciled {updated} hub-market-queue item(s) from account ledgers"
                        );
                    }
                })
                .await;
                tokio::select! {
                    _ = rx_queue.changed() => break,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {}
                }
            }
        });
    }
    if cli.enable_live_session {
        let health_state = Arc::clone(&state);
        let mut rx_health = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut consecutive_failures: u32 = 0;
            loop {
                let delay_secs = if consecutive_failures == 0 {
                    3
                } else {
                    (3u64 << consecutive_failures.min(4)).min(30)
                };
                tokio::select! {
                    _ = rx_health.wait_for(|v| *v) => break,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(delay_secs)) => {}
                }
                if *rx_health.borrow() {
                    break;
                }
                if !health_state.broker.is_eof() {
                    consecutive_failures = 0;
                    continue;
                }
                match health_state.broker.respawn_if_eof().await {
                    Ok(true) => {
                        consecutive_failures = 0;
                        eprintln!(
                            "[steam-core] SteamBroker.exe recovered after EOF; presence supervisor will rebuild active sessions"
                        );
                    }
                    Ok(false) => {
                        consecutive_failures = 0;
                    }
                    Err(err) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        eprintln!(
                            "[steam-core] SteamBroker.exe respawn after EOF failed (attempt {}): {}",
                            consecutive_failures, err
                        );
                    }
                }
            }
        });
    }
    let mut rx_admin = shutdown_rx.clone();
    let mut rx_ipc = shutdown_rx.clone();
    let mut rx_main = shutdown_rx;
    let panel_shutdown_tx = state.panel.as_ref().map(|p| p.shutdown_handle());
    let panel_shutdown_rx = state.panel.as_ref().map(|p| p.subscribe_shutdown());
    let shutdown_tx_ctrl = shutdown_tx.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        // Close long-lived `/api/state-stream` producers FIRST so HTTP drain never deadlocks.
        if let Some(ref ptx) = panel_shutdown_tx {
            let _ = ptx.send(true);
        }
        let _ = shutdown_tx_ctrl.send(true);
    });
    if let Some(mut prx) = panel_shutdown_rx {
        let shutdown_tx_panel = shutdown_tx.clone();
        tokio::spawn(async move {
            let _ = prx.wait_for(|v| *v).await;
            let _ = shutdown_tx_panel.send(true);
        });
    }

    let admin_handle = tokio::spawn(async move {
        let _ = axum::serve(admin_listener, admin_app)
            .with_graceful_shutdown(async move {
                let _ = rx_admin.wait_for(|v| *v).await;
            })
            .await;
    });
    let ipc_handle = tokio::spawn(async move {
        let _ = axum::serve(ipc_listener, ipc_app)
            .with_graceful_shutdown(async move {
                let _ = rx_ipc.wait_for(|v| *v).await;
            })
            .await;
    });
    let _ = rx_main.wait_for(|v| *v).await;
    // Bounded HTTP drain (5s AFTER shutdown is requested) so a stalled client can NEVER block teardown.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let _ = tokio::join!(admin_handle, ipc_handle);
    })
    .await;

    // Deterministic graceful teardown: unload all plugins, shut down SteamBroker, bridges & panel daemon, remove per-PID stage dir.
    state.unload_all_plugins().await;
    state.broker.shutdown().await;
    state.cm_bridges.lock().await.clear();
    state.worker_bridges.lock().await.clear();
    if let Some(ref panel) = state.panel {
        panel.orchestrator().set_shared_web_cookie_provider(None);
        panel.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&state.stage_dir);
    Ok(())
}

#[cfg(test)]
mod broker_web_tests {
    use super::*;
    use platform_ipc::AssignedAccountInfo;

    fn make_test_core_state(enable_live_session: bool) -> Arc<CoreState> {
        let mut accounts = CoreState::seed_demo_accounts(2);
        accounts[1].enabled = false;
        Arc::new(CoreState {
            port: 0,
            ipc_port: 0,
            enable_live_session,
            enable_live_gameplay: false,
            enable_live_market: false,
            allow_host_tun: false,
            allow_free_license_claim: false,
            synthetic_gate_mode: true,
            price_currency: 1,
            control_token: "test-token".into(),
            public_dir_canon: PathBuf::from("."),
            plugins_dir: PathBuf::from("."),
            stage_dir: PathBuf::from("."),
            plugin_runtime_root: PathBuf::from("."),
            data_dir: None,
            lease_ttl_ms: 15_000,
            next_instance_seq: AtomicU64::new(0),
            broker: SharedSteamBroker::synthetic(),
            _bindings_guard: TempFileGuard(None),
            _admin_session_guard: TempFileGuard(None),
            gate: Arc::new(SteamCommunityGate::new(250, 100)),
            panel: None,
            accounts: RwLock::new(accounts),
            private_creds: RwLock::new(BTreeMap::new()),
            plugin_subsets: RwLock::new(BTreeMap::new()),
            subsets_io_lock: Mutex::new(()),
            runtime_secrets_lock: Mutex::new(()),
            cm_connect_locks: Mutex::new(BTreeMap::new()),
            cm_bridges: tokio::sync::Mutex::new(BTreeMap::new()),
            active_cm_routes: RwLock::new(BTreeMap::new()),
            desired_presence: RwLock::new(BTreeMap::new()),
            ticket_revisions: Mutex::new(BTreeMap::new()),
            worker_bridges: tokio::sync::Mutex::new(state::WorkerBridgePool::default()),
            worker_tokens: RwLock::new(BTreeMap::new()),
            workers: RwLock::new(BTreeMap::new()),
            worker_liveness: RwLock::new(BTreeMap::new()),
            panel_sync_lock: Mutex::new(()),
            active_worker_code: RwLock::new(String::new()),
            managed_plugins: Mutex::new(BTreeMap::new()),
            plugin_locks: Mutex::new(BTreeMap::new()),
            manifest_cache: Mutex::new(BTreeMap::new()),
            price_snapshot: RwLock::new(None),
            proxy_leases: RwLock::new(BTreeMap::new()),
            dko_oracle: dko_oracle::DkoSimOracle::new(dko_oracle::DkoSimOracleConfig::discover(
                Path::new("plugins"),
            )),
            dko_trade_orders: Mutex::new(Vec::new()),
            dko_runtime_dir: Mutex::new(None),
            standalone_game: None,
        })
    }

    #[tokio::test]
    async fn core_shared_web_cookie_provider_respects_managed_boundary_and_weak_ref() {
        let state = make_test_core_state(false);
        let provider = CoreSharedWebCookieProvider {
            state: Arc::downgrade(&state),
        };
        let accts: Vec<AssignedAccountInfo> = state.accounts.read().unwrap().clone();

        // Unmanaged account returns Ok(None)
        let unmanaged = provider
            .fetch_web_cookie_for_account("76561198999999999", "unmanaged_acct")
            .await
            .unwrap();
        assert!(unmanaged.is_none());

        // Disabled managed account fails closed
        let disabled_err = provider
            .fetch_web_cookie_for_account(&accts[1].steam_id, &accts[1].account)
            .await
            .unwrap_err();
        assert!(disabled_err.contains("disabled"));

        // Enabled managed account when enable_live_session==false fails closed (never falls back)
        let live_off_err = provider
            .fetch_web_cookie_for_account(&accts[0].steam_id, &accts[0].account)
            .await
            .unwrap_err();
        assert!(live_off_err.contains("enable-live-session"));

        // Dropping CoreState leaves Weak dead -> no Arc cycle
        drop(state);
        let dropped_err = provider
            .fetch_web_cookie_for_account(&accts[0].steam_id, &accts[0].account)
            .await
            .unwrap_err();
        assert!(dropped_err.contains("shutting down"));
    }
}
