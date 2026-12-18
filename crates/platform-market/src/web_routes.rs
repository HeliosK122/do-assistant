use crate::{
    daemon::{
        acquire_daemon_lock, sanitize_pool_run_snapshot, sanitize_public_error, DaemonConfig,
        DaemonSupervisor, PoolOrchestrator, PriceRefreshConfig,
        DEFAULT_CONSECUTIVE_FAILURE_PAUSE_THRESHOLD, DEFAULT_MAX_BACKOFF_SECS,
        DEFAULT_ROUND_INTERVAL_SECS,
    },
    web_panel::{
        build_capabilities_json, load_pool_market_ledger_view_with_workers_for_app,
        parse_market_run_args, MarketSellSupervisor, DEFAULT_ANCHOR_KEY,
    },
    web_projection::{
        find_live_account, live_account_status_meta, overlay_pool_accounts_runtime,
        project_live_account_network, project_live_accounts_response,
        project_live_market_inventory, project_live_market_listings, project_live_market_status,
        project_live_state_row, project_live_state_rows, trim_daemon_snapshot,
        trim_pool_run_snapshot, LivePoolDiskCache, LivePoolDiskSnapshot,
    },
};
use axum::{
    body::{to_bytes, Body},
    extract::State,
    http::{Method, Request, Response, StatusCode},
    Router,
};
use futures_util::stream;
use platform_pool::{
    capture,
    catalog::{self, Account, ImportRow},
    control_http::{is_valid_profile, SECURITY_HEADERS},
    ledger::{self, Scenario},
    local_market::Market,
    pool_types::{clear_profile_block_with_audit_checked, PoolRunArgs},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    convert::Infallible,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

const JOURNAL_SIZE: usize = 1024;
const VERSION: &str = concat!("SteamPlatform ", env!("CARGO_PKG_VERSION"), "-rust");

#[derive(Default)]
struct Job {
    ticket: Uuid,
    state: &'static str,
    replay: Option<Arc<capture::Replay>>,
    position: usize,
    logs: VecDeque<Value>,
}

impl Job {
    fn log(&mut self, kind: &str, message: String) {
        if self.logs.len() == 64 {
            self.logs.pop_front();
        }
        self.logs
            .push_back(json!({"at": now(), "kind": kind, "message": message}));
    }
}

pub struct WebPanelState {
    root: PathBuf,
    catalog: PathBuf,
    #[allow(dead_code)]
    port: u16,
    #[allow(dead_code)]
    token: String,
    epoch: String,
    enable_pool_runtime: bool,
    enable_live_market: bool,
    enable_auto_list_market: bool,
    enable_proxy_self_heal: bool,
    clash_config: Option<PathBuf>,
    only_steam_ids: Option<Arc<BTreeSet<String>>>,
    orchestrator: Arc<PoolOrchestrator>,
    daemon: Arc<DaemonSupervisor>,
    market_supervisor: Arc<MarketSellSupervisor>,
    steam_gift: Arc<crate::steam_gift::SteamGiftService>,
    worker_runtime_dirs: std::sync::RwLock<Vec<PathBuf>>,
    disk_cache: LivePoolDiskCache,
    fx_service: Arc<platform_pool::statistics::FxRateService>,
    control_lock: tokio::sync::Mutex<()>,
    events: broadcast::Sender<(u64, String)>,
    shutdown: watch::Sender<bool>,
    model: Mutex<Model>,
}

type Panel = WebPanelState;

impl WebPanelState {
    /// Initializes the shared TBH/A3 web panel state (without binding any TCP listener or
    /// serving static assets) so `steam-core` can mount `build_tbh_api_router(panel)` under
    /// its own zero-Cookie `admin_security_middleware`.
    pub fn new(root: PathBuf, opts: ServeOptions) -> std::result::Result<Arc<Self>, String> {
        if let Some(ref cfg) = opts.price_refresh {
            cfg.validate(false)?;
        }
        let root = platform_pool::pool_import::guard_data_dir(&root)?;
        std::fs::create_dir_all(&root)
            .map_err(|e| format!("failed to create data_dir: {e}"))?;
        let catalog = root.join("panel.sqlite");
        catalog::initialize(&catalog).map_err(|e| e.to_string())?;
        let (events, _) = broadcast::channel(JOURNAL_SIZE);
        let (shutdown, _) = watch::channel(false);
        let (rules, drafts) = catalog::market_state(&catalog).map_err(|e| e.to_string())?;
        let orchestrator = Arc::new(PoolOrchestrator::new(root.clone()));
        let daemon = Arc::new(DaemonSupervisor::new(root.clone(), orchestrator.clone()));
        let effective_live_market = opts.enable_pool_runtime && opts.enable_live_market;
        let effective_auto_list_market = effective_live_market && opts.enable_auto_list_market;
        let effective_proxy_self_heal = opts.enable_pool_runtime && opts.enable_proxy_self_heal;
        let effective_steam_gift = opts.enable_pool_runtime && opts.enable_steam_gift;
        let only_steam_ids = opts.only_steam_ids.map(|set| {
            let normalized: BTreeSet<String> = set
                .into_iter()
                .map(|s| s.trim().strip_prefix("m-").unwrap_or(s.trim()).to_string())
                .filter(|s| !s.is_empty())
                .collect();
            Arc::new(normalized)
        });
        let market_supervisor = Arc::new(MarketSellSupervisor::new(effective_live_market));
        let steam_gift = Arc::new(
            crate::steam_gift::SteamGiftService::new(root.clone(), effective_steam_gift)
                .with_stop_rx(shutdown.subscribe())
                .with_clash_config(opts.clash_config.clone())
                .with_only_steam_ids(only_steam_ids.as_deref().cloned()),
        );
        if let Some(cfg) = opts.price_refresh {
            daemon.set_server_price_config(cfg);
        }
        let panel = Arc::new(Self {
            root,
            catalog,
            port: 0,
            token: Uuid::new_v4().simple().to_string(),
            epoch: Uuid::new_v4().to_string(),
            enable_pool_runtime: opts.enable_pool_runtime,
            enable_live_market: effective_live_market,
            enable_auto_list_market: effective_auto_list_market,
            enable_proxy_self_heal: effective_proxy_self_heal,
            clash_config: opts.clash_config,
            only_steam_ids,
            orchestrator,
            daemon,
            market_supervisor,
            steam_gift,
            worker_runtime_dirs: std::sync::RwLock::new(Vec::new()),
            disk_cache: LivePoolDiskCache::default(),
            fx_service: Arc::new(platform_pool::statistics::FxRateService::default()),
            control_lock: tokio::sync::Mutex::new(()),
            events,
            shutdown,
            model: Mutex::new(Model {
                rules,
                drafts,
                ..Model::default()
            }),
        });
        if tokio::runtime::Handle::try_current().is_ok() {
            spawn_live_pool_projector(panel.clone());
            if effective_steam_gift {
                let gift_svc = panel.steam_gift.clone();
                let mut gift_stop_rx = panel.shutdown.subscribe();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = gift_stop_rx.changed() => break,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                                gift_svc.tick().await;
                            }
                        }
                    }
                });
            }
        }
        Ok(panel)
    }

    pub fn daemon(&self) -> &Arc<DaemonSupervisor> {
        &self.daemon
    }

    pub fn orchestrator(&self) -> &Arc<PoolOrchestrator> {
        &self.orchestrator
    }

    pub fn steam_gift(&self) -> &Arc<crate::steam_gift::SteamGiftService> {
        &self.steam_gift
    }

    pub fn shutdown_handle(&self) -> watch::Sender<bool> {
        self.shutdown.clone()
    }

    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub fn only_steam_ids(&self) -> Option<&BTreeSet<String>> {
        self.only_steam_ids.as_deref()
    }

    pub fn register_worker_runtime_dir(&self, dir: PathBuf) {
        let mut guard = self
            .worker_runtime_dirs
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if !guard.contains(&dir) {
            guard.push(dir);
            drop(guard);
            self.disk_cache.invalidate();
        }
    }

    pub fn invalidate_disk_cache(&self) {
        self.disk_cache.invalidate();
    }

    pub async fn shutdown(&self) {
        self.stop_all();
        self.steam_gift.stop();
        self.daemon.stop().await;
        self.orchestrator.stop().await;
        self.market_supervisor.wait_shutdown().await;
    }
}

#[derive(Default)]
struct Model {
    jobs: BTreeMap<String, Job>,
    cursor: u64,
    frames: VecDeque<(u64, String)>,
    rules: BTreeMap<String, Value>,
    drafts: Vec<Value>,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn account_for<'a>(accounts: &'a [Account], selector: &str) -> Option<&'a Account> {
    let profile = selector.strip_prefix("lite:").map(|id| format!("m-{id}"));
    accounts.iter().find(|row| {
        row.profile() == profile.as_deref().unwrap_or(selector) || row.steam_id() == selector
    })
}

impl Panel {
    fn anchor_currency(&self) -> i64 {
        self.daemon
            .server_price_config()
            .map(|cfg| cfg.currency)
            .unwrap_or(a3_market::DEFAULT_SCAN_CURRENCY_ID)
    }

    fn primary_price_app_id(&self) -> u32 {
        self.daemon
            .server_price_config()
            .map(|cfg| cfg.primary_app_id)
            .filter(|&id| a3_market::is_supported_market_app_id(id))
            .unwrap_or(a3_market::A3_STEAM_APP_ID)
    }

    fn price_refresh_configured(&self) -> bool {
        self.daemon
            .server_price_config()
            .is_some_and(|cfg| cfg.enabled)
    }

    async fn load_disk_snapshot(&self) -> Arc<LivePoolDiskSnapshot> {
        let worker_dirs = self
            .worker_runtime_dirs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.disk_cache
            .get_or_load_with_workers_for_app(
                self.root.clone(),
                self.anchor_currency(),
                self.primary_price_app_id(),
                self.only_steam_ids.clone(),
                worker_dirs,
            )
            .await
    }

    fn invalidate_caches(&self) {
        self.disk_cache.invalidate();
        self.orchestrator.invalidate_network_cache();
    }

    fn steam_id_allowed(&self, raw: &str) -> bool {
        let Some(scope) = self.only_steam_ids.as_deref() else {
            return true;
        };
        let trimmed = raw.trim();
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

    fn simulation_path(&self, profile: &str) -> PathBuf {
        self.root
            .join("simulation")
            .join(format!("{profile}.sqlite"))
    }

    fn replay_path(&self, profile: &str) -> Option<PathBuf> {
        let specific = self.root.join("captures").join(format!("{profile}.jsonl"));
        [specific, self.root.join("capture.jsonl")]
            .into_iter()
            .find(|path| path.is_file())
    }

    fn row(&self, account: &Account, model: &Model, market: &Market, detail: bool) -> Value {
        let profile = account.profile();
        let job = model.jobs.get(&profile);
        let simulation = self.simulation_path(&profile);
        let mut reviews = Vec::new();
        if simulation.is_file() {
            match ledger::status(&simulation) {
                Ok(status) => reviews.push(json!({
                    "id": status.operation, "identity": account.steam_id(), "operation": "本地模拟",
                    "blocking": status.pending != 0, "at": status.first_seen_at,
                    "resolved": status.pending == 0, "resolvedAt": status.resolved_at,
                    "message": if status.pending != 0 { "合成操作缺少已提交回执，等待核对。" } else { "已按合成证据完成核对。" },
                })),
                Err(_) => reviews.push(json!({"id":"unreadable", "operation":"本地模拟",
                    "blocking": true, "message":"本地模拟账本无法读取。"})),
            }
        }
        let active = job.is_some_and(|j| j.state == "running");
        let logs = job
            .map(|j| {
                let count = if detail { 64 } else { 1 };
                j.logs
                    .iter()
                    .skip(j.logs.len().saturating_sub(count))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        json!({
            "profile": profile, "clientId": format!("lite:{}", account.steam_id()), "steamid": account.steam_id(),
            "name": account.display(), "monitorHidden": account.hidden, "enabled": active,
            "state": match job.map(|j| j.state) {
                Some("running") => "本地回放中", Some("paused") => "已暂停",
                Some("completed") => "回放完成", Some("failed") => "回放失败", _ => "等待本地回放",
            },
            "lastResult": job.and_then(|j| j.logs.back()).and_then(|v| v["message"].as_str()),
            "logs": logs, "reviews": reviews, "snapshot": {"loggedIn": false},
            "accountSession": market.account_view(account),
            "tbh": {"job": job.map(|j| json!({"profile": profile, "state": j.state, "position": j.position}))},
        })
    }

    fn frame(&self, kind: &str, cursor: u64, fields: Value) -> String {
        let mut frame = json!({"type": kind, "streamEpoch": self.epoch, "cursor": cursor});
        if let Some(fields) = fields.as_object() {
            frame
                .as_object_mut()
                .expect("frame object")
                .extend(fields.clone());
        }
        format!("{frame}\n")
    }

    fn event(&self, model: &mut Model, kind: &str, data: Value) {
        model.cursor += 1;
        let item = (model.cursor, self.frame(kind, model.cursor, data));
        if model.frames.len() == JOURNAL_SIZE {
            model.frames.pop_front();
        }
        model.frames.push_back(item.clone());
        let _ = self.events.send(item);
    }

    fn publish(&self, account: &Account, model: &mut Model, market: &Market) {
        let row = self.row(account, model, market, false);
        self.event(model, "upsert", json!({"row": row}));
    }

    fn publish_profile(&self, profile: &str, model: &mut Model) {
        if let Ok(accounts) = catalog::read(&self.catalog) {
            if let Some(account) = account_for(&accounts, profile) {
                let market = Market::read(&self.root).unwrap_or_default();
                self.publish(account, model, &market);
            }
        }
    }

    fn bootstrap(&self, model: &Model, query: &BTreeMap<&str, &str>) -> String {
        let cur = model.cursor;
        if query.get("epoch") == Some(&self.epoch.as_str()) {
            if let Some(after) = query.get("after").and_then(|n| n.parse::<u64>().ok()) {
                let earliest = model.frames.front().map_or(cur, |(n, _)| n - 1);
                if (earliest..=cur).contains(&after) {
                    let mut result = self.frame("resume", after, json!({"after": after}));
                    for (_, line) in model.frames.iter().filter(|(n, _)| *n > after) {
                        result.push_str(line);
                    }
                    return result;
                }
            }
        }

        let mut result = self.frame("snapshot-begin", cur, json!({
            "meta": {"runtime": "lite", "version": VERSION, "accountStatus": {"busy":false,"queued":0}}
        }));
        if let Ok(accounts) = catalog::read(&self.catalog) {
            let market = Market::read(&self.root).unwrap_or_default();
            for account in accounts {
                let row = self.row(&account, model, &market, false);
                result.push_str(&self.frame("snapshot-row", cur, json!({"row":row})));
            }
        }
        result.push_str(&self.frame("snapshot-end", cur, Value::Null));
        result
    }

    fn bootstrap_live(
        &self,
        model: &Model,
        query: &BTreeMap<&str, &str>,
        live_rows: &[Value],
        busy: bool,
        queued: usize,
    ) -> String {
        let cur = model.cursor;
        if query.get("epoch") == Some(&self.epoch.as_str()) {
            if let Some(after) = query.get("after").and_then(|n| n.parse::<u64>().ok()) {
                let earliest = model.frames.front().map_or(cur, |(n, _)| n - 1);
                if (earliest..=cur).contains(&after) {
                    let mut result = self.frame("resume", after, json!({"after": after}));
                    for (_, line) in model.frames.iter().filter(|(n, _)| *n > after) {
                        result.push_str(line);
                    }
                    return result;
                }
            }
        }

        let mut result = self.frame("snapshot-begin", cur, json!({
            "meta": {"runtime": "lite", "version": VERSION, "accountStatus": {"busy": busy, "queued": queued}}
        }));
        for row in live_rows {
            result.push_str(&self.frame("snapshot-row", cur, json!({"row": row})));
        }
        result.push_str(&self.frame("snapshot-end", cur, Value::Null));
        result
    }

    fn start(
        self: &Arc<Self>,
        model: &mut Model,
        account: &Account,
    ) -> std::result::Result<(), &'static str> {
        let profile = account.profile();
        if model
            .jobs
            .get(&profile)
            .is_some_and(|job| job.state == "running")
        {
            return Ok(());
        }
        let path = self.replay_path(&profile).ok_or("请先放置本地回放文件")?;
        let ticket = Uuid::new_v4();
        let job = model.jobs.entry(profile.clone()).or_default();
        if job.state != "paused" {
            *job = Job::default();
        }
        job.ticket = ticket;
        job.state = "running";
        job.log("info", "已启动本地回放。".into());
        let app = self.clone();
        tokio::spawn(async move {
            app.play(profile, path, ticket).await;
        });
        Ok(())
    }

    async fn play(self: Arc<Self>, profile: String, path: PathBuf, ticket: Uuid) {
        let needs_read = self
            .model
            .lock()
            .unwrap()
            .jobs
            .get(&profile)
            .is_some_and(|job| job.ticket == ticket && job.replay.is_none());
        if needs_read {
            let result = tokio::task::spawn_blocking(move || capture::replay(&path)).await;
            let mut model = self.model.lock().unwrap();
            let Some(job) = model
                .jobs
                .get_mut(&profile)
                .filter(|job| job.ticket == ticket)
            else {
                return;
            };
            match result {
                Ok(Ok(replay)) => job.replay = Some(Arc::new(replay)),
                _ => {
                    job.state = "failed";
                    job.log("error", "无法读取本地回放文件。".into());
                    self.publish_profile(&profile, &mut model);
                    return;
                }
            }
        }

        loop {
            tokio::time::sleep(Duration::from_millis(350)).await;
            let mut model = self.model.lock().unwrap();
            let Some(job) = model
                .jobs
                .get_mut(&profile)
                .filter(|job| job.ticket == ticket && job.state == "running")
            else {
                return;
            };
            let Some(replay) = job.replay.clone() else {
                return;
            };
            let finished = match replay.traces.get(job.position) {
                Some(trace) => {
                    job.position += 1;
                    job.log(
                        "info",
                        format!(
                            "已回放对象 {}，共 {} 条轨迹。",
                            trace.subject,
                            replay.traces.len()
                        ),
                    );
                    false
                }
                None => {
                    job.state = "completed";
                    job.log(
                        "info",
                        format!(
                            "回放完成：完整 {}，缺步骤 {}，冲突 {}。",
                            replay.complete, replay.incomplete, replay.conflicts
                        ),
                    );
                    true
                }
            };
            self.publish_profile(&profile, &mut model);
            if finished {
                return;
            }
        }
    }

    fn stop_all(&self) {
        self.daemon.close_admission();
        self.orchestrator.close_admission();
        self.market_supervisor.close_admission();
        self.daemon.request_stop();
        self.orchestrator.request_stop();
        self.market_supervisor.request_stop();
        let mut model = self.model.lock().unwrap();
        for job in model.jobs.values_mut() {
            if job.state == "running" || job.state == "paused" {
                job.state = "stopped";
                job.ticket = Uuid::nil();
                job.replay = None;
            }
        }
        self.shutdown.send_replace(true);
    }
}

#[derive(Debug, Clone, Default)]
pub struct ServeOptions {
    pub enable_pool_runtime: bool,
    pub enable_live_market: bool,
    pub enable_auto_list_market: bool,
    pub enable_proxy_self_heal: bool,
    pub enable_steam_gift: bool,
    pub clash_config: Option<PathBuf>,
    pub price_refresh: Option<PriceRefreshConfig>,
    pub only_steam_ids: Option<BTreeSet<String>>,
}

/// Builds the legacy TBH/A3 `/api/*` router backed by `WebPanelState` WITHOUT binding a TCP
/// listener or serving `/` / `/:file`, so `steam-core` can merge it directly under its own
/// zero-Cookie `admin_security_middleware`.
pub fn build_tbh_api_router(panel: Arc<WebPanelState>) -> Router {
    Router::new()
        .route("/api/*rest", axum::routing::any(tbh_api_handler))
        .with_state(panel)
}

/// Forwards an already-authenticated `/api/*` request directly to the native A3/TBH `WebPanelState`
/// handler (used by `steam-core` when routing `/api/state*` for active worker `"a3"`).
pub async fn forward_tbh_api(panel: Arc<WebPanelState>, req: Request<Body>) -> Response<Body> {
    tbh_api_handler(State(panel), req).await
}

/// Wraps an mpsc channel of newline-delimited JSON frames into a standard NDJSON streaming response.
pub fn ndjson_stream_response(rx: tokio::sync::mpsc::Receiver<String>) -> Response<Body> {
    let body = stream::unfold(rx, |mut rx| async move {
        let frame = rx.recv().await?;
        Some((Ok::<_, Infallible>(frame.into_bytes()), rx))
    });
    response(
        StatusCode::OK,
        "application/x-ndjson; charset=utf-8",
        Body::from_stream(body),
    )
}

fn spawn_live_pool_projector(panel: Arc<Panel>) {
    let mut shutdown_rx = panel.shutdown.subscribe();
    tokio::spawn(async move {
        let mut last_fingerprints: BTreeMap<String, String> = BTreeMap::new();
        let mut last_account_status = None;
        loop {
            let active = panel.daemon.is_running()
                || panel.orchestrator.is_running()
                || panel.market_supervisor.is_running();
            let interval = if active {
                Duration::from_secs(2)
            } else {
                Duration::from_secs(6)
            };
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(interval) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            if panel.events.receiver_count() == 0 {
                continue;
            }
            let disk = panel.load_disk_snapshot().await;
            if !disk.live_pool_populated {
                continue;
            }
            let runtime_snap = panel.orchestrator.snapshot();
            let daemon_snap = panel.daemon.snapshot();
            let rows = project_live_state_rows(&disk, &runtime_snap, &daemon_snap, false);
            let (busy, queued) = live_account_status_meta(&disk, &runtime_snap, &daemon_snap);
            let status_changed = last_account_status != Some((busy, queued));

            let mut current_profiles = std::collections::BTreeSet::new();
            let mut changed_rows: Vec<Value> = Vec::new();
            for row in rows {
                let Some(profile) = row["profile"].as_str().map(str::to_string) else {
                    continue;
                };
                current_profiles.insert(profile.clone());
                let fp = row.to_string();
                let changed = last_fingerprints
                    .get(&profile)
                    .is_none_or(|prev| prev != &fp);
                if changed {
                    last_fingerprints.insert(profile, fp);
                    changed_rows.push(row);
                }
            }
            let removed_profiles: Vec<String> = last_fingerprints
                .keys()
                .filter(|p| !current_profiles.contains(*p))
                .cloned()
                .collect();
            for p in &removed_profiles {
                last_fingerprints.remove(p);
            }

            if status_changed || !changed_rows.is_empty() || !removed_profiles.is_empty() {
                let mut model = panel.model.lock().unwrap_or_else(|e| e.into_inner());
                for row in changed_rows {
                    panel.event(&mut model, "upsert", json!({"row": row}));
                }
                for profile in removed_profiles {
                    panel.event(&mut model, "remove", json!({"profile": profile}));
                }
                if status_changed {
                    panel.event(&mut model, "metadata", json!({
                        "meta": {"runtime": "lite", "version": VERSION, "accountStatus": {"busy": busy, "queued": queued}}
                    }));
                    last_account_status = Some((busy, queued));
                }
            }
        }
    });
}



fn decode_form_query_value(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex_val = |b: u8| -> Option<u8> {
                    match b {
                        b'0'..=b'9' => Some(b - b'0'),
                        b'a'..=b'f' => Some(b - b'a' + 10),
                        b'A'..=b'F' => Some(b - b'A' + 10),
                        _ => None,
                    }
                };
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn response(status: StatusCode, mime: &str, body: Body) -> Response<Body> {
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", mime);
    for (key, val) in SECURITY_HEADERS {
        builder = builder.header(*key, *val);
    }
    builder.body(body).expect("static response headers")
}

fn encode(status: StatusCode, value: Value) -> Response<Body> {
    response(
        status,
        "application/json; charset=utf-8",
        Body::from(value.to_string()),
    )
}

fn error(status: StatusCode, code: &str, message: &str) -> Response<Body> {
    encode(
        status,
        json!({"error": {"code": code, "message": message}, "message": message}),
    )
}

fn invalid(message: &str) -> Response<Body> {
    error(StatusCode::BAD_REQUEST, "MANAGEMENT_INPUT_INVALID", message)
}

fn unavailable() -> Response<Body> {
    error(
        StatusCode::CONFLICT,
        "A3_LOCAL_ONLY",
        "本机面板未接入此联机功能",
    )
}

fn internal(err: impl std::fmt::Display) -> Response<Body> {
    eprintln!("本机控制面板：{err}");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "A3_DATA_UNAVAILABLE",
        "无法读取或保存本地数据",
    )
}

async fn tbh_api_handler(
    State(panel): State<Arc<Panel>>,
    req: Request<Body>,
) -> Response<Body> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path();
    let Some(api_subpath) = path.strip_prefix("/api/") else {
        return error(StatusCode::NOT_FOUND, "NOT_FOUND", "找不到资源");
    };
    let query: BTreeMap<_, _> = uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter_map(|param| param.split_once('='))
        .collect();
    if method == Method::GET && path == "/api/state-stream" {
        return stream_response(panel, &query).await;
    }
    let body = if method == Method::POST {
        match to_bytes(req.into_body(), 256 * 1024).await {
            Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(value) if value.is_object() => value,
                _ => return invalid("请求需要 JSON 对象"),
            },
            Err(_) => {
                return error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "MANAGEMENT_PAYLOAD_TOO_LARGE",
                    "请求体超出大小限制",
                )
            }
        }
    } else if method == Method::GET {
        Value::Null
    } else {
        return error(
            StatusCode::METHOD_NOT_ALLOWED,
            "METHOD_NOT_ALLOWED",
            "请求方法不可用",
        );
    };
    dispatch(&panel, &method, api_subpath, &query, body).await
}

async fn stream_response(panel: Arc<Panel>, query: &BTreeMap<&str, &str>) -> Response<Body> {
    let disk = panel.load_disk_snapshot().await;
    let live_bootstrap_data = if disk.live_pool_populated {
        let runtime_snap = panel.orchestrator.snapshot();
        let daemon_snap = panel.daemon.snapshot();
        let live_rows = project_live_state_rows(&disk, &runtime_snap, &daemon_snap, false);
        let (busy, queued) = live_account_status_meta(&disk, &runtime_snap, &daemon_snap);
        Some((live_rows, busy, queued))
    } else {
        None
    };
    let (receiver, initial, cur) = {
        let model = panel.model.lock().unwrap();
        let initial = match live_bootstrap_data {
            Some((ref live_rows, busy, queued)) => {
                panel.bootstrap_live(&model, query, live_rows, busy, queued)
            }
            None => panel.bootstrap(&model, query),
        };
        (panel.events.subscribe(), initial, model.cursor)
    };
    let shutdown = panel.shutdown.subscribe();
    let interval = Duration::from_secs(15);
    let ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    let body = stream::unfold(
        Some((panel, receiver, shutdown, ticker, Some(initial), cur)),
        |state| async move {
            let (panel, mut rx, mut shutdown, mut ticker, initial, mut sent) = state?;
            let line = |text: String| Ok::<_, Infallible>(text.into_bytes());
            if *shutdown.borrow() {
                return None;
            }
            let output = if let Some(initial) = initial {
                line(initial)
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => return None,
                    message = rx.recv() => match message {
                        Ok((n, frame)) => { sent = n; line(frame) },
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            return Some((line(panel.frame("resync", sent, json!({"reason":"consumer-too-slow"}))), None));
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    },
                    _ = ticker.tick() => line(panel.frame("heartbeat", sent, Value::Null)),
                }
            };
            Some((output, Some((panel, rx, shutdown, ticker, None, sent))))
        },
    );
    response(
        StatusCode::OK,
        "application/x-ndjson; charset=utf-8",
        Body::from_stream(body),
    )
}

const FORBIDDEN_HTTP_PATH_KEYS: &[&str] = &[
    "clashConfig",
    "clash_config",
    "priceClashConfig",
    "price_clash_config",
    "steamkitExe",
    "steamkit_exe",
    "dataDir",
    "data_dir",
    "tbhVaultDir",
    "tbh_vault_dir",
    "priceProxy",
    "price_proxy",
    "priceProxies",
    "price_proxies",
    "fixtureIdentitySecret",
    "fixture_identity_secret",
    "fixtureCookiesHeader",
    "fixture_cookies_header",
    "fixtureSessionId",
    "fixture_session_id",
];

fn reject_forbidden_path_keys(body: &Value) -> Result<(), Response<Body>> {
    for key in FORBIDDEN_HTTP_PATH_KEYS {
        if body.get(*key).is_some() {
            return Err(invalid(&format!(
                "禁止通过 HTTP 请求体传入受限字段 {key}"
            )));
        }
        if body
            .get("priceRefresh")
            .and_then(|pr| pr.get(*key))
            .is_some()
        {
            return Err(invalid(&format!(
                "禁止通过 HTTP 请求体传入受限字段 priceRefresh.{key}"
            )));
        }
    }
    Ok(())
}

fn parse_u32_field(body: &Value, field: &str, default: u32) -> Result<u32, Response<Body>> {
    match body.get(field) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| invalid(&format!("字段 {field} 必须为有效的无符号 32 位整数"))),
    }
}

fn parse_optional_u32_field(body: &Value, field: &str) -> Result<Option<u32>, Response<Body>> {
    match body.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .map(Some)
            .ok_or_else(|| invalid(&format!("字段 {field} 必须为有效的无符号 32 位整数"))),
    }
}

fn parse_u64_field(body: &Value, field: &str, default: u64) -> Result<u64, Response<Body>> {
    match body.get(field) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .ok_or_else(|| invalid(&format!("字段 {field} 必须为有效的无符号 64 位整数"))),
    }
}

fn sanitize_pool_snapshot(
    mut snap: platform_pool::pool_types::PoolRunSnapshot,
) -> platform_pool::pool_types::PoolRunSnapshot {
    sanitize_pool_run_snapshot(&mut snap);
    snap
}

async fn parse_pool_run_args(panel: &Panel, body: &Value) -> Result<PoolRunArgs, Response<Body>> {
    let profiles: Vec<String> = body
        .get("profiles")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let stage = parse_u32_field(body, "stage", 1)?;
    let max_cycles = parse_u32_field(body, "maxCycles", 1)?;
    let strat_obj = match body.get("strategy") {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => return Err(invalid("字段 strategy 必须为 JSON 对象或 null")),
    };
    let strat_get = |k: &str| {
        body.get(k)
            .filter(|v| !v.is_null())
            .or_else(|| strat_obj.and_then(|m| m.get(k)))
            .or_else(|| body.get(k))
    };
    let parse_strat_bool = |field: &str| -> Result<Option<bool>, Response<Body>> {
        match strat_get(field) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_bool()
                .map(Some)
                .ok_or_else(|| invalid(&format!("字段 {field} 必须为布尔值"))),
        }
    };
    let parse_strat_u32 = |field: &str, default: u32| -> Result<u32, Response<Body>> {
        match strat_get(field) {
            None | Some(Value::Null) => Ok(default),
            Some(v) => v
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| invalid(&format!("字段 {field} 必须为有效的无符号 32 位整数"))),
        }
    };
    let max_mastery_purchases_per_cycle = parse_strat_u32("maxMasteryPurchasesPerCycle", 8)?;
    let max_push_stall_cycles = parse_strat_u32("maxPushStallCycles", 3)?;
    let market_currency = match body.get("marketCurrency") {
        None | Some(Value::Null) => a3_market::DEFAULT_SCAN_CURRENCY_ID,
        Some(v) => match v.as_i64().and_then(a3_market::currency_id) {
            Some(cur) => cur,
            None => return Err(invalid("字段 marketCurrency 必须为有效的 Steam 币种 ID (1..=47)")),
        },
    };
    let loopback_api_base = match body.get("loopbackApiBase") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => {
                if a3_proxy::parse_loopback_http_url(s).is_none() {
                    return Err(invalid(
                        "字段 loopbackApiBase 必须为有效的字面 loopback URL (http://127.0.0.1[:port] 或 http://[::1][:port])",
                    ));
                }
                Some(s.to_string())
            }
            None => return Err(invalid("字段 loopbackApiBase 必须为非空字符串")),
        },
    };
    let loopback_mode = loopback_api_base.is_some();
    let limit = match body.get("limit") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => Some(n as usize),
            _ => return Err(invalid("字段 limit 必须为 >= 1 的正整数")),
        },
    };
    // Validate & refresh shared cache once on blocking pool; leave per-run override maps empty so
    // `prepare_pool_plan` reads the latest DB state cleanly without overlaying an older read.
    let val_root = panel.root.clone();
    let val_cache = (!loopback_mode).then(|| panel.orchestrator.price_cache().clone());
    let val_now = now() as i64;
    let val_res = tokio::task::spawn_blocking(move || {
        platform_pool::pool_types::load_local_market_valuation(
            &val_root,
            market_currency,
            val_now,
            a3_market::DEFAULT_BASELINE_MAX_AGE_MS,
            a3_market::DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
            loopback_mode,
            val_cache.as_ref(),
        )
    })
    .await;
    match val_res {
        Ok(Ok(_)) => {}
        Ok(Err(msg)) => return Err(internal(msg)),
        Err(err) => return Err(internal(err)),
    }
    let is_loopback_pool = loopback_api_base.is_some();
    let mut requested_all = body.get("all").and_then(Value::as_bool).unwrap_or(false);
    let mut confined_profiles = profiles;
    if let Some(scope) = panel.only_steam_ids.as_deref() {
        if confined_profiles.is_empty() || requested_all {
            confined_profiles = scope.iter().map(|sid| format!("m-{sid}")).collect();
        } else {
            for p in &confined_profiles {
                if !panel.steam_id_allowed(p) {
                    return Err(invalid("请求包含超出 --only-steam-ids 允许范围的账号"));
                }
            }
        }
        requested_all = false;
    }
    Ok(PoolRunArgs {
        data_dir: panel.root.clone(),
        profiles: confined_profiles,
        all: requested_all,
        limit,
        enable_live_session: body
            .get("enableLiveSession")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        enable_live_gameplay: body
            .get("enableLiveGameplay")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        dry_run: body.get("dryRun").and_then(Value::as_bool).unwrap_or(true),
        loopback_api_base,
        proxy: body
            .get("proxy")
            .and_then(Value::as_str)
            .map(str::to_string),
        clash_node: body
            .get("clashNode")
            .and_then(Value::as_str)
            .map(str::to_string),
        // P0-4: Never accept local executable or arbitrary file paths from HTTP request body.
        // Server-pinned `--clash-config` is inherited only in non-loopback mode.
        clash_config: if !is_loopback_pool {
            panel.clash_config.clone()
        } else {
            None
        },
        allow_insecure_tls: body
            .get("allowInsecureTls")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        fixture_ticket_hex: body
            .get("fixtureTicketHex")
            .and_then(Value::as_str)
            .map(str::to_string),
        steamkit_exe: None,
        cm_endpoint: body
            .get("cmEndpoint")
            .and_then(Value::as_str)
            .map(str::to_string),
        device_id_prefix: body
            .get("deviceIdPrefix")
            .and_then(Value::as_str)
            .map(str::to_string),
        auth_concurrency: body
            .get("authConcurrency")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or(4),
        stagger_ms: body
            .get("staggerMs")
            .and_then(Value::as_u64)
            .unwrap_or(500),
        stage,
        difficulty: body
            .get("difficulty")
            .and_then(Value::as_str)
            .unwrap_or("normal")
            .to_string(),
        max_cycles,
        reconcile_interval_secs: body
            .get("reconcileIntervalSecs")
            .and_then(Value::as_u64)
            .unwrap_or(30),
        fast_sleep_for_test: body
            .get("fastSleepForTest")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        auto_select_starters: body
            .get("autoSelectStarters")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        auto_incubate: body
            .get("autoIncubate")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        auto_claim_ready: body
            .get("autoClaimReady")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        auto_release_below_grade: body
            .get("autoReleaseBelowGrade")
            .and_then(Value::as_str)
            .map(str::to_string),
        strategy: {
            let mut strat = platform_pool::pool_types::AutomationStrategyConfig::default();
            if let Some(v) = parse_strat_bool("autoPushStages")? {
                strat.auto_push_stages = v;
            }
            if let Some(v) = parse_strat_bool("autoMastery")? {
                strat.auto_mastery = v;
            }
            if let Some(v) = parse_strat_bool("autoOpenBoxes")? {
                strat.auto_open_boxes = v;
            }
            if let Some(v) = parse_strat_bool("autoDisassembleLowValue")? {
                strat.auto_disassemble_low_value = v;
            }
            if let Some(v) = parse_strat_bool("autoExportMarket")? {
                strat.auto_export_market = v;
            }
            if let Some(v) = parse_strat_bool("autoFarmEggs")? {
                strat.auto_farm_eggs = v;
            }
            match strat_get("goldReserveFloor") {
                None | Some(Value::Null) => {}
                Some(v) => {
                    strat.gold_reserve_floor = v
                        .as_u64()
                        .ok_or_else(|| invalid("字段 goldReserveFloor 必须为无符号整数"))?;
                }
            }
            strat.max_mastery_purchases_per_cycle = max_mastery_purchases_per_cycle;
            match strat_get("minMarketPriceMinor") {
                None | Some(Value::Null) => {}
                Some(v) => {
                    strat.min_market_price_minor = v
                        .as_i64()
                        .ok_or_else(|| invalid("字段 minMarketPriceMinor 必须为整数"))?;
                }
            }
            if let Some(raw_anchor) = strat_get("marketPriceAnchorKey") {
                if raw_anchor.is_null() {
                    strat.market_price_anchor_key = None;
                } else if let Some(s) = raw_anchor.as_str() {
                    let trimmed = s.trim();
                    strat.market_price_anchor_key =
                        (!trimmed.is_empty()).then(|| trimmed.to_string());
                } else {
                    return Err(invalid("字段 marketPriceAnchorKey 必须为字符串或 null"));
                }
            }
            if let Some(v) = strat_get("pushTargetDifficulty")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                strat.push_target_difficulty = Some(v.to_string());
            }
            strat.max_push_stall_cycles = max_push_stall_cycles;
            if let Some(v) = parse_strat_bool("eggLowValueFreeHatch")? {
                strat.egg_low_value_free_hatch = v;
            }
            if let Some(v) = parse_strat_bool("allowListHighTierAssets")? {
                strat.allow_list_high_tier_assets = v;
            }
            if let Some(v) = parse_strat_bool("exportEquipment")? {
                strat.export_equipment = v;
            }
            if let Some(v) = parse_strat_bool("exportBread")? {
                strat.export_bread = v;
            }
            if let Some(v) = parse_strat_bool("exportCatalysts")? {
                strat.export_catalysts = v;
            }
            if let Some(v) = parse_strat_bool("exportMonsters")? {
                strat.export_monsters = v;
            }
            if let Some(v) = parse_strat_bool("exportLegendaryEggs")? {
                strat.export_legendary_eggs = v;
            }
            if let Some(raw_egg_min) = strat_get("eggExportMinPriceMinor") {
                if raw_egg_min.is_null() {
                    strat.egg_export_min_price_minor = None;
                } else if let Some(v) = raw_egg_min.as_i64().filter(|&v| v >= 1) {
                    strat.egg_export_min_price_minor = Some(v);
                } else {
                    return Err(invalid("字段 eggExportMinPriceMinor 必须为正整数或 null"));
                }
            }
            strat
        },
        market_currency,
        market_price_lookup: BTreeMap::new(),
        thin_market_keys: std::collections::BTreeSet::new(),
    })
}

async fn dispatch(
    panel: &Arc<Panel>,
    method: &Method,
    route: &str,
    query: &BTreeMap<&str, &str>,
    body: Value,
) -> Response<Body> {
    // Handle Step 3 & Step 4 async pool/daemon endpoints BEFORE locking `panel.model` so
    // `std::sync::MutexGuard` is never held across any `.await` point.
    match (method, route) {
        (&Method::GET, "pool/state") => {
            let disk = panel.load_disk_snapshot().await;
            let Some(ref pool_summary) = disk.pool_summary else {
                let msg = disk
                    .pool_status_error
                    .as_deref()
                    .unwrap_or("无法读取号池状态");
                return error(StatusCode::INTERNAL_SERVER_ERROR, "POOL_STATUS_ERROR", msg);
            };
            let price_refresh_configured = panel.price_refresh_configured();
            let anchor_currency = panel.anchor_currency();
            return encode(
                StatusCode::OK,
                json!({
                    "enabled": panel.enable_pool_runtime,
                    "capabilities": build_capabilities_json(
                        panel.enable_pool_runtime,
                        panel.enable_live_market,
                        panel.enable_proxy_self_heal,
                        price_refresh_configured,
                        anchor_currency,
                    ),
                    "poolSummary": pool_summary,
                    "runtime": trim_pool_run_snapshot(panel.orchestrator.snapshot()),
                    "daemon": trim_daemon_snapshot(panel.daemon.snapshot()),
                    "marketJob": panel.market_supervisor.brief(),
                    "marketPriceBaselineCount": disk.baseline_count,
                    "marketPriceError": disk.market_price_error,
                    "anchorKey": DEFAULT_ANCHOR_KEY,
                    "anchorBaseline": disk.anchor_baseline,
                }),
            );
        }
        (&Method::GET, "pool/accounts") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.pool_summary.is_none() {
                if let Some(ref msg) = disk.pool_status_error {
                    return error(StatusCode::INTERNAL_SERVER_ERROR, "POOL_ACCOUNTS_ERROR", msg);
                }
            }
            let runtime_snap = sanitize_pool_snapshot(panel.orchestrator.snapshot());
            let report = overlay_pool_accounts_runtime(&disk, &runtime_snap);
            return encode(StatusCode::OK, json!(report));
        }
        (&Method::GET, "pool/market-ledger") => {
            let filter_profile = query.get("profile").copied().map(str::to_string);
            if let Some(ref fp) = filter_profile {
                if !panel.steam_id_allowed(fp) {
                    return invalid("查询参数 profile 超出 --only-steam-ids 允许范围");
                }
            }
            let currency = match query.get("currency").copied() {
                None | Some("") => panel
                    .daemon
                    .server_price_config()
                    .map(|cfg| cfg.currency)
                    .unwrap_or(a3_market::DEFAULT_SCAN_CURRENCY_ID),
                Some(raw) => match raw.parse::<i64>().ok().and_then(a3_market::currency_id) {
                    Some(c) => c,
                    None => {
                        return invalid("查询参数 currency 必须为有效的 Steam 币种 ID (1..=47)")
                    }
                },
            };
            let limit = match query.get("limit").copied() {
                None | Some("") => 200usize,
                Some(raw) => match raw.parse::<usize>() {
                    Ok(n) if (1..=500).contains(&n) => n,
                    _ => return invalid("查询参数 limit 必须为 1..=500 的正整数"),
                },
            };
            let anchor = query
                .get("anchor")
                .copied()
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(|c| c.is_control()))
                .unwrap_or(DEFAULT_ANCHOR_KEY)
                .to_string();
            let root = panel.root.clone();
            let scope = panel.only_steam_ids.clone();
            let worker_dirs = panel
                .worker_runtime_dirs
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let price_app_id = panel.primary_price_app_id();
            let res = tokio::task::spawn_blocking(move || {
                load_pool_market_ledger_view_with_workers_for_app(
                    &root,
                    filter_profile.as_deref(),
                    currency,
                    &anchor,
                    limit,
                    scope.as_deref(),
                    &worker_dirs,
                    price_app_id,
                )
            })
            .await;
            return match res {
                Ok(Ok(report)) => encode(StatusCode::OK, json!(report)),
                Ok(Err(msg)) => invalid(&sanitize_public_error(&msg)),
                Err(err) => {
                    eprintln!("本机控制面板：读取实网市场账本异常：{err}");
                    error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "POOL_MARKET_LEDGER_ERROR",
                        "无法读取实网市场账本",
                    )
                }
            };
        }
        (&Method::GET, "pool/market/state") => {
            let price_refresh_configured = panel.price_refresh_configured();
            let anchor_currency = panel.anchor_currency();
            return encode(
                StatusCode::OK,
                json!({
                    "enabled": panel.enable_pool_runtime,
                    "capabilities": build_capabilities_json(
                        panel.enable_pool_runtime,
                        panel.enable_live_market,
                        panel.enable_proxy_self_heal,
                        price_refresh_configured,
                        anchor_currency,
                    ),
                    "supervisor": panel.market_supervisor.snapshot(),
                }),
            );
        }
        (&Method::POST, "pool/market/run") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            if let Err(resp) = reject_forbidden_path_keys(&body) {
                return resp;
            }
            let _control_guard = panel.control_lock.lock().await;
            if panel.daemon.is_running() || panel.orchestrator.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "POOL_OR_DAEMON_BUSY",
                    "守护进程或号池批处理正在运行，请先停止后再执行单号市场任务",
                );
            }
            if panel.market_supervisor.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "MARKET_JOB_BUSY",
                    "已有单号市场任务正在运行，请等待当前任务完成",
                );
            }
            let daemon_lock = match acquire_daemon_lock(&panel.root) {
                Ok(lock) => lock,
                Err(_) => {
                    return error(
                        StatusCode::CONFLICT,
                        "DAEMON_LOCK_HELD",
                        "检测到外部守护进程正持有 daemon.lock，请先停止外部 run-daemon 后再执行单号市场任务",
                    );
                }
            };
            let parse_root = panel.root.clone();
            let live_market_flag = panel.enable_live_market;
            let parse_body = body.clone();
            let (action, mut args) = match tokio::task::spawn_blocking(move || {
                parse_market_run_args(&parse_root, live_market_flag, &parse_body)
            })
            .await
            {
                Ok(Ok(parsed)) => parsed,
                Ok(Err((status, code, msg))) => return error(status, code, &msg),
                Err(err) => return internal(err),
            };
            if !panel.steam_id_allowed(&args.profile)
                || args
                    .steam_id
                    .as_deref()
                    .is_some_and(|sid| !panel.steam_id_allowed(sid))
            {
                return invalid("账号不在 --only-steam-ids 允许范围内");
            }
            if args.loopback_api_base.is_none() && args.loopback_community_origin.is_none() {
                args.clash_config = panel.clash_config.clone();
            }
            return match panel
                .market_supervisor
                .start_job(action, args, daemon_lock)
                .await
            {
                Ok(job) => {
                    panel.invalidate_caches();
                    encode(
                        StatusCode::OK,
                        json!({
                            "ok": true,
                            "job": job,
                            "supervisor": panel.market_supervisor.snapshot(),
                        }),
                    )
                }
                Err(msg) if msg.contains("shutting down") || msg.contains("closed") => error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "SERVICE_UNAVAILABLE",
                    "控制面板正在关闭，已停止接收市场任务",
                ),
                Err(msg) if msg.contains("already running") => error(
                    StatusCode::CONFLICT,
                    "MARKET_JOB_BUSY",
                    &sanitize_public_error(&msg),
                ),
                Err(msg) => invalid(&sanitize_public_error(&msg)),
            };
        }
        (&Method::POST, "pool/start") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            if let Err(resp) = reject_forbidden_path_keys(&body) {
                return resp;
            }
            let _control_guard = panel.control_lock.lock().await;
            if panel.market_supervisor.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "MARKET_JOB_BUSY",
                    "单号市场任务正在运行，请等待完成后再启动号池",
                );
            }
            if panel.daemon.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "POOL_OR_DAEMON_BUSY",
                    "守护进程正在运行，请先通过 /api/daemon/stop 停止后再单独启动号池",
                );
            }
            if panel.orchestrator.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "POOL_ALREADY_RUNNING",
                    "pool orchestrator is already running",
                );
            }
            let args = match parse_pool_run_args(panel, &body).await {
                Ok(args) => args,
                Err(resp) => return resp,
            };
            return match panel.orchestrator.start_background(args).await {
                Ok(snap) => {
                    panel.disk_cache.invalidate();
                    encode(
                        StatusCode::OK,
                        json!({ "ok": true, "runtime": trim_pool_run_snapshot(snap) }),
                    )
                }
                Err(msg) if msg.contains("shutting down") || msg.contains("closed") => {
                    eprintln!("本机控制面板：号池启动被拒：{msg}");
                    error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "SERVICE_UNAVAILABLE",
                        "控制面板正在关闭，已停止接单",
                    )
                }
                Err(msg) if msg.contains("already running") => {
                    error(
                        StatusCode::CONFLICT,
                        "POOL_ALREADY_RUNNING",
                        &sanitize_public_error(&msg),
                    )
                }
                Err(msg) if msg.contains("daemon.lock") => {
                    error(
                        StatusCode::CONFLICT,
                        "DAEMON_LOCK_HELD",
                        "检测到外部守护进程或后台任务正持有 daemon.lock，请先等待结束或停止外部 run-daemon",
                    )
                }
                Err(msg) => {
                    eprintln!("本机控制面板：号池启动参数错误：{msg}");
                    invalid(&sanitize_public_error(&msg))
                }
            };
        }
        (&Method::POST, "pool/stop") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            let _control_guard = panel.control_lock.lock().await;
            if panel.daemon.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "DAEMON_ACTIVE",
                    "守护进程正在运行，请使用 /api/daemon/stop 停止整个守护循环",
                );
            }
            if panel.orchestrator.is_external_worker_managed() {
                return error(
                    StatusCode::CONFLICT,
                    "EXTERNAL_WORKER_MANAGED",
                    "pool gameplay is managed by SteamHub hot-plug workers",
                );
            }
            let snap = panel.orchestrator.stop().await;
            panel.invalidate_caches();
            return encode(
                StatusCode::OK,
                json!({ "ok": true, "runtime": trim_pool_run_snapshot(snap) }),
            );
        }
        (&Method::POST, "pool/clear-block") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            let _control_guard = panel.control_lock.lock().await;
            if panel.daemon.is_running()
                || panel.orchestrator.is_running()
                || panel.market_supervisor.is_running()
            {
                return error(
                    StatusCode::CONFLICT,
                    "POOL_OR_DAEMON_BUSY",
                    "守护进程、号池或单号市场任务正在运行，请先停止后再执行人工审计解锁",
                );
            }
            // Hold exclusive daemon.lock across the entire clear-block transaction to prevent
            // an external CLI daemon from starting mid-clearance.
            let _daemon_lock = match acquire_daemon_lock(&panel.root) {
                Ok(lock) => lock,
                Err(_) => {
                    return error(
                        StatusCode::CONFLICT,
                        "DAEMON_LOCK_HELD",
                        "检测到外部守护进程正持有 daemon.lock，请先停止后再解锁账号阻断",
                    );
                }
            };
            let Some(profile) = body
                .get("profile")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return invalid("请提供有效的 profile");
            };
            if !panel.steam_id_allowed(profile) {
                return invalid("账号不在 --only-steam-ids 允许范围内");
            }
            let Some(note) = body
                .get("note")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return invalid("解除阻断必须提供人工审计备注 note");
            };
            let source = match body.get("source").and_then(Value::as_str).map(str::trim) {
                Some("primary") => "primary",
                Some("legacy") => "legacy",
                _ => return invalid("解除阻断必须明确提供 source (\"primary\" 或 \"legacy\")"),
            };
            let Some(expected_reason_code) = body
                .get("expectedReasonCode")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return invalid("解除阻断必须提供已审核的 expectedReasonCode");
            };
            let Some(expected_blocked_at_ms) = body
                .get("expectedBlockedAtMs")
                .and_then(Value::as_i64)
            else {
                return invalid("解除阻断必须提供已审核的 expectedBlockedAtMs");
            };
            let abort_ids: Vec<String> = match body.get("abortInFlightRequestIds") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(arr)) => {
                    let mut out = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                            return invalid("abortInFlightRequestIds 元素必须为非空字符串");
                        };
                        out.push(s.to_string());
                    }
                    out
                }
                Some(_) => return invalid("abortInFlightRequestIds 必须为字符串数组"),
            };
            // Web control plane is strictly scoped to Live ledgers with CAS + account.lock verification.
            let cb_root = panel.root.clone();
            let cb_profile = profile.to_string();
            let cb_note = note.to_string();
            let cb_ts = now() as i64;
            let cb_source = source.to_string();
            let cb_reason = expected_reason_code.to_string();
            let cb_res = tokio::task::spawn_blocking(move || {
                clear_profile_block_with_audit_checked(
                    &cb_root,
                    &cb_profile,
                    &cb_note,
                    cb_ts,
                    &cb_source,
                    &cb_reason,
                    expected_blocked_at_ms,
                    &abort_ids,
                )
            })
            .await;
            return match cb_res {
                Ok(Ok(cleared)) => {
                    panel.disk_cache.invalidate();
                    encode(StatusCode::OK, json!({ "ok": true, "cleared": cleared }))
                }
                Ok(Err(msg)) if msg.contains("BLOCK_CHANGED") => error(
                    StatusCode::CONFLICT,
                    "BLOCK_CHANGED",
                    &sanitize_public_error(&msg),
                ),
                Ok(Err(msg)) if msg.contains("IN_FLIGHT_INTENTS_PRESENT") => error(
                    StatusCode::CONFLICT,
                    "IN_FLIGHT_INTENTS_PRESENT",
                    &sanitize_public_error(&msg),
                ),
                Ok(Err(msg)) => error(
                    StatusCode::CONFLICT,
                    "POOL_CLEAR_BLOCK_FAILED",
                    &sanitize_public_error(&msg),
                ),
                Err(err) => internal(err),
            };
        }
        (&Method::GET, "daemon/state") => {
            let disk = panel.load_disk_snapshot().await;
            let Some(ref pool_summary) = disk.pool_summary else {
                let msg = disk
                    .pool_status_error
                    .as_deref()
                    .unwrap_or("无法读取号池状态");
                return error(StatusCode::INTERNAL_SERVER_ERROR, "POOL_STATUS_ERROR", msg);
            };
            let price_refresh_configured = panel.price_refresh_configured();
            let anchor_currency = panel.anchor_currency();
            return encode(
                StatusCode::OK,
                json!({
                    "enabled": panel.enable_pool_runtime,
                    "capabilities": build_capabilities_json(
                        panel.enable_pool_runtime,
                        panel.enable_live_market,
                        panel.enable_proxy_self_heal,
                        price_refresh_configured,
                        anchor_currency,
                    ),
                    "poolSummary": pool_summary,
                    "daemon": trim_daemon_snapshot(panel.daemon.snapshot()),
                    "marketJob": panel.market_supervisor.brief(),
                    "marketPriceBaselineCount": disk.baseline_count,
                    "marketPriceError": disk.market_price_error,
                    "anchorKey": DEFAULT_ANCHOR_KEY,
                    "anchorBaseline": disk.anchor_baseline,
                }),
            );
        }
        (&Method::POST, "daemon/start") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            if let Err(resp) = reject_forbidden_path_keys(&body) {
                return resp;
            }
            let _control_guard = panel.control_lock.lock().await;
            if panel.market_supervisor.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "MARKET_JOB_BUSY",
                    "单号市场任务正在运行，请等待完成后再启动守护进程",
                );
            }
            if panel.daemon.is_running() {
                return error(
                    StatusCode::CONFLICT,
                    "DAEMON_ALREADY_RUNNING",
                    "daemon is already running",
                );
            }
            let embedded_pool_running = panel.orchestrator.active_batch_id().is_some()
                || (!panel.orchestrator.is_external_worker_managed()
                    && panel.orchestrator.is_running());
            if embedded_pool_running {
                return error(
                    StatusCode::CONFLICT,
                    "POOL_ALREADY_RUNNING",
                    "pool orchestrator is already running",
                );
            }
            let pool_args = match parse_pool_run_args(panel, &body).await {
                Ok(args) => args,
                Err(resp) => return resp,
            };
            let round_interval_secs =
                match parse_u64_field(&body, "roundIntervalSecs", DEFAULT_ROUND_INTERVAL_SECS) {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };
            let max_rounds = match parse_optional_u32_field(&body, "maxRounds") {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            let consecutive_failure_pause_threshold = match parse_u32_field(
                &body,
                "consecutiveFailurePauseThreshold",
                DEFAULT_CONSECUTIVE_FAILURE_PAUSE_THRESHOLD,
            ) {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            let max_backoff_secs =
                match parse_u64_field(&body, "maxBackoffSecs", DEFAULT_MAX_BACKOFF_SECS) {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };

            let req_enable_price_refresh = body
                .get("enablePriceRefresh")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let req_loopback_origin = match body.get("priceLoopbackOrigin") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    Some(s) => Some(s.to_string()),
                    None => {
                        return invalid("字段 priceLoopbackOrigin 必须为非空字符串");
                    }
                },
            };

            let loopback_mode = pool_args.loopback_api_base.is_some();
            let price_refresh = if loopback_mode {
                // Loopback daemon MUST NEVER inherit live server `price_clash_config`.
                if req_enable_price_refresh {
                    let Some(loopback_origin) = req_loopback_origin else {
                        return invalid(
                            "loopback 模式下启用定时市场扫盘必须提供有效的 priceLoopbackOrigin",
                        );
                    };
                    if !panel
                        .daemon
                        .server_price_config()
                        .is_some_and(|cfg| cfg.enabled)
                    {
                        return error(
                            StatusCode::CONFLICT,
                            "PRICE_REFRESH_UNAVAILABLE",
                            "服务端未启用价格扫描（需通过 serve --enable-price-refresh 开启）",
                        );
                    }
                    let mut pr = PriceRefreshConfig {
                        enabled: true,
                        loopback_market_origin: Some(loopback_origin),
                        ..PriceRefreshConfig::default()
                    };
                    if body.get("priceRefreshIntervalSecs").is_some() {
                        pr.interval_secs = match parse_u64_field(
                            &body,
                            "priceRefreshIntervalSecs",
                            pr.interval_secs,
                        ) {
                            Ok(v) => v,
                            Err(resp) => return resp,
                        };
                    }
                    if body.get("priceMaxPages").is_some() {
                        pr.max_pages = match parse_u32_field(&body, "priceMaxPages", pr.max_pages) {
                            Ok(v) => v,
                            Err(resp) => return resp,
                        };
                    }
                    if body.get("pricePageGapMs").is_some() {
                        pr.page_gap_ms =
                            match parse_u64_field(&body, "pricePageGapMs", pr.page_gap_ms) {
                                Ok(v) => v,
                                Err(resp) => return resp,
                            };
                    }
                    if let Some(v) = body.get("priceCurrency").filter(|v| !v.is_null()) {
                        match v.as_i64().and_then(a3_market::currency_id) {
                            Some(cur) => pr.currency = cur,
                            None => {
                                return invalid(
                                    "字段 priceCurrency 必须为有效的 Steam 币种 ID (1..=47)",
                                )
                            }
                        }
                    }
                    if body.get("priceRetentionHours").is_some() {
                        pr.retention_hours =
                            match parse_u64_field(&body, "priceRetentionHours", pr.retention_hours)
                            {
                                Ok(v) => v,
                                Err(resp) => return resp,
                            };
                    }
                    if let Some(v) = body.get("priceScanBeforeFirstRound").and_then(Value::as_bool)
                    {
                        pr.scan_before_first_round = v;
                    }
                    pr
                } else {
                    if req_loopback_origin.is_some() {
                        return invalid("未启用 enablePriceRefresh 时请勿传入 priceLoopbackOrigin");
                    }
                    PriceRefreshConfig {
                        enabled: false,
                        ..PriceRefreshConfig::default()
                    }
                }
            } else {
                // Live daemon MUST NEVER accept `priceLoopbackOrigin` and MUST respect server veto.
                if req_loopback_origin.is_some() {
                    return invalid("实网模式下禁止传入 priceLoopbackOrigin");
                }
                if req_enable_price_refresh {
                    let Some(mut server_cfg) = panel
                        .daemon
                        .server_price_config()
                        .filter(|cfg| cfg.enabled)
                    else {
                        return error(
                            StatusCode::CONFLICT,
                            "PRICE_REFRESH_UNAVAILABLE",
                            "服务端未启用价格扫描（需通过 serve --enable-price-refresh 开启）",
                        );
                    };
                    if body.get("priceRefreshIntervalSecs").is_some() {
                        server_cfg.interval_secs = match parse_u64_field(
                            &body,
                            "priceRefreshIntervalSecs",
                            server_cfg.interval_secs,
                        ) {
                            Ok(v) => v,
                            Err(resp) => return resp,
                        };
                    }
                    if body.get("priceMaxPages").is_some() {
                        server_cfg.max_pages =
                            match parse_u32_field(&body, "priceMaxPages", server_cfg.max_pages) {
                                Ok(v) => v,
                                Err(resp) => return resp,
                            };
                    }
                    if body.get("pricePageGapMs").is_some() {
                        server_cfg.page_gap_ms =
                            match parse_u64_field(&body, "pricePageGapMs", server_cfg.page_gap_ms) {
                                Ok(v) => v,
                                Err(resp) => return resp,
                            };
                    }
                    if let Some(v) = body.get("priceCurrency").filter(|v| !v.is_null()) {
                        match v.as_i64().and_then(a3_market::currency_id) {
                            Some(cur) => server_cfg.currency = cur,
                            None => {
                                return invalid(
                                    "字段 priceCurrency 必须为有效的 Steam 币种 ID (1..=47)",
                                )
                            }
                        }
                    }
                    if body.get("priceRetentionHours").is_some() {
                        server_cfg.retention_hours = match parse_u64_field(
                            &body,
                            "priceRetentionHours",
                            server_cfg.retention_hours,
                        ) {
                            Ok(v) => v,
                            Err(resp) => return resp,
                        };
                    }
                    if let Some(v) = body.get("priceScanBeforeFirstRound").and_then(Value::as_bool)
                    {
                        server_cfg.scan_before_first_round = v;
                    }
                    server_cfg
                } else {
                    let mut pr = PriceRefreshConfig {
                        enabled: false,
                        ..PriceRefreshConfig::default()
                    };
                    if let Some(server_cfg) = panel.daemon.server_price_config() {
                        pr.clash_config = server_cfg.clash_config;
                    }
                    pr
                }
            };

            let mut proxy_heal = platform_pool::proxy_heal::ProxyHealConfig::default();
            if panel.enable_proxy_self_heal && !loopback_mode {
                proxy_heal.enabled = true;
            }
            if let Some(ph) = body.get("proxyHeal").and_then(Value::as_object) {
                if let Some(max_per_exit) = ph
                    .get("maxAccountsPerExit")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                {
                    if !(1..=20).contains(&max_per_exit) {
                        return invalid("proxyHeal.maxAccountsPerExit 必须为 1..=20");
                    }
                    proxy_heal.max_accounts_per_exit = max_per_exit;
                }
                if let Some(probe_limit) = ph
                    .get("probeLimit")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                {
                    if !(1..=200).contains(&probe_limit) {
                        return invalid("proxyHeal.probeLimit 必须为 1..=200");
                    }
                    proxy_heal.probe_limit = probe_limit;
                }
            }
            let market_batch = match body.get("marketBatch").and_then(Value::as_object) {
                Some(mb) if mb.get("enabled").and_then(Value::as_bool).unwrap_or(false) => {
                    let mb_dry_run = mb.get("dryRun").and_then(Value::as_bool).unwrap_or(true);
                    if !mb_dry_run && (!panel.enable_live_market || !panel.enable_auto_list_market) {
                        return error(
                            StatusCode::FORBIDDEN,
                            "AUTO_LIST_MARKET_DISABLED",
                            "服务端未同时开启 --enable-live-market 与 --enable-auto-list-market，禁止启动实网自动批量上架",
                        );
                    }
                    let mut floors = BTreeMap::new();
                    if let Some(obj) = mb.get("currencyMinFloors").and_then(Value::as_object) {
                        for (k, v) in obj {
                            let Ok(cur) = k.trim().parse::<i64>() else {
                                return invalid("marketBatch.currencyMinFloors 币种键必须为整数 (1..=47)");
                            };
                            let Some(minor) = v.as_i64() else {
                                return invalid("marketBatch.currencyMinFloors 底价必须为正整数");
                            };
                            floors.insert(cur, minor);
                        }
                    }
                    let default_mb = crate::market_batch::MarketBatchConfig::default();
                    let mut mb_cfg = crate::market_batch::MarketBatchConfig {
                        enabled: true,
                        data_dir: panel.root.clone(),
                        dry_run: mb_dry_run,
                        enable_live_session: pool_args.enable_live_session,
                        enable_live_market: !mb_dry_run && panel.enable_live_market,
                        auto_confirm_2fa: mb
                            .get("autoConfirm2fa")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        max_listings_per_sweep: mb
                            .get("maxListingsPerSweep")
                            .and_then(Value::as_u64)
                            .and_then(|v| usize::try_from(v).ok())
                            .unwrap_or(default_mb.max_listings_per_sweep),
                        sweep_interval_secs: mb
                            .get("sweepIntervalSecs")
                            .and_then(Value::as_u64)
                            .unwrap_or(default_mb.sweep_interval_secs),
                        undercut_minor: mb
                            .get("undercutMinor")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mb.undercut_minor),
                        buy_mode_enabled: mb
                            .get("buyModeEnabled")
                            .and_then(Value::as_bool)
                            .unwrap_or(default_mb.buy_mode_enabled),
                        buy_mode_threshold_percent: mb
                            .get("buyModeThresholdPercent")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mb.buy_mode_threshold_percent),
                        buy_mode_min_buy_count: mb
                            .get("buyModeMinBuyCount")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mb.buy_mode_min_buy_count),
                        currency_min_floors: floors,
                        allow_any_price: mb
                            .get("allowAnyPrice")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stop_on_throttle: mb
                            .get("stopOnThrottle")
                            .and_then(Value::as_bool)
                            .unwrap_or(true),
                        clash_config: pool_args.clash_config.clone(),
                        allow_insecure_tls: pool_args.allow_insecure_tls,
                        ..default_mb
                    };
                    if !pool_args.all && !pool_args.profiles.is_empty() {
                        mb_cfg.allowed_profiles =
                            Some(pool_args.profiles.iter().cloned().collect());
                    }
                    mb_cfg
                }
                _ => crate::market_batch::MarketBatchConfig::default(),
            };
            let market_reprice = match body.get("marketReprice").and_then(Value::as_object) {
                Some(mr) if mr.get("enabled").and_then(Value::as_bool).unwrap_or(false) => {
                    let mr_dry_run = mr.get("dryRun").and_then(Value::as_bool).unwrap_or(true);
                    if !mr_dry_run && (!panel.enable_live_market || !panel.enable_auto_list_market) {
                        return error(
                            StatusCode::FORBIDDEN,
                            "AUTO_LIST_MARKET_DISABLED",
                            "服务端未同时开启 --enable-live-market 与 --enable-auto-list-market，禁止启动实网自动调价",
                        );
                    }
                    let mut floors = market_batch.currency_min_floors.clone();
                    if let Some(obj) = mr.get("currencyMinFloors").and_then(Value::as_object) {
                        floors.clear();
                        for (k, v) in obj {
                            let Ok(cur) = k.trim().parse::<i64>() else {
                                return invalid("marketReprice.currencyMinFloors 币种键必须为整数 (1..=47)");
                            };
                            let Some(minor) = v.as_i64() else {
                                return invalid("marketReprice.currencyMinFloors 底价必须为正整数");
                            };
                            floors.insert(cur, minor);
                        }
                    }
                    let default_mr = crate::market_reprice::MarketRepriceConfig::default();
                    let mut mr_cfg = crate::market_reprice::MarketRepriceConfig {
                        enabled: true,
                        data_dir: panel.root.clone(),
                        dry_run: mr_dry_run,
                        enable_live_session: pool_args.enable_live_session,
                        enable_live_market: !mr_dry_run && panel.enable_live_market,
                        auto_confirm_2fa: mr
                            .get("autoConfirm2fa")
                            .and_then(Value::as_bool)
                            .unwrap_or(market_batch.auto_confirm_2fa),
                        min_age_mins: mr
                            .get("minAgeMins")
                            .and_then(Value::as_u64)
                            .unwrap_or(default_mr.min_age_mins),
                        cooldown_mins: mr
                            .get("cooldownMins")
                            .and_then(Value::as_u64)
                            .unwrap_or(default_mr.cooldown_mins),
                        min_overprice_percent: mr
                            .get("minOverpricePercent")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mr.min_overprice_percent),
                        min_overprice_steps: mr
                            .get("minOverpriceSteps")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mr.min_overprice_steps),
                        max_reprices_per_item: mr
                            .get("maxRepricesPerItem")
                            .and_then(Value::as_u64)
                            .and_then(|v| u32::try_from(v).ok())
                            .unwrap_or(default_mr.max_reprices_per_item),
                        max_reprices_per_sweep: mr
                            .get("maxRepricesPerSweep")
                            .and_then(Value::as_u64)
                            .and_then(|v| usize::try_from(v).ok())
                            .unwrap_or(default_mr.max_reprices_per_sweep),
                        sweep_interval_secs: mr
                            .get("sweepIntervalSecs")
                            .and_then(Value::as_u64)
                            .unwrap_or(default_mr.sweep_interval_secs),
                        undercut_minor: mr
                            .get("undercutMinor")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mr.undercut_minor),
                        buy_mode_enabled: mr
                            .get("buyModeEnabled")
                            .and_then(Value::as_bool)
                            .unwrap_or(market_batch.buy_mode_enabled),
                        buy_mode_threshold_percent: mr
                            .get("buyModeThresholdPercent")
                            .and_then(Value::as_i64)
                            .unwrap_or(market_batch.buy_mode_threshold_percent),
                        buy_mode_min_buy_count: mr
                            .get("buyModeMinBuyCount")
                            .and_then(Value::as_i64)
                            .unwrap_or(market_batch.buy_mode_min_buy_count),
                        currency_min_floors: floors,
                        allow_any_price: mr
                            .get("allowAnyPrice")
                            .and_then(Value::as_bool)
                            .unwrap_or(market_batch.allow_any_price),
                        stop_on_throttle: mr
                            .get("stopOnThrottle")
                            .and_then(Value::as_bool)
                            .unwrap_or(true),
                        skip_equipment: mr
                            .get("skipEquipment")
                            .and_then(Value::as_bool)
                            .unwrap_or(default_mr.skip_equipment),
                        min_market_price_usd_cents: mr
                            .get("minMarketPriceUsdCents")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_mr.min_market_price_usd_cents),
                        clash_config: pool_args.clash_config.clone(),
                        allow_insecure_tls: pool_args.allow_insecure_tls,
                        ..default_mr
                    };
                    if !pool_args.all && !pool_args.profiles.is_empty() {
                        mr_cfg.allowed_profiles =
                            Some(pool_args.profiles.iter().cloned().collect());
                    }
                    mr_cfg
                }
                _ => crate::market_reprice::MarketRepriceConfig::default(),
            };
            let dynamic_threshold = match body.get("dynamicThreshold").and_then(Value::as_object) {
                Some(dt) => {
                    let def_dt = crate::daemon::DynamicThresholdConfig::default();
                    let enabled = dt
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let min_floor_minor = dt
                        .get("minFloorMinor")
                        .and_then(Value::as_i64)
                        .unwrap_or(def_dt.min_floor_minor);
                    let max_ceiling_minor = dt
                        .get("maxCeilingMinor")
                        .and_then(Value::as_i64)
                        .unwrap_or(def_dt.max_ceiling_minor);
                    let target_queue_low = dt
                        .get("targetQueueLow")
                        .and_then(Value::as_u64)
                        .and_then(|v| usize::try_from(v).ok())
                        .unwrap_or(def_dt.target_queue_low);
                    let target_queue_high = dt
                        .get("targetQueueHigh")
                        .and_then(Value::as_u64)
                        .and_then(|v| usize::try_from(v).ok())
                        .unwrap_or(def_dt.target_queue_high);
                    let adjust_interval_secs = dt
                        .get("adjustIntervalSecs")
                        .and_then(Value::as_u64)
                        .unwrap_or(def_dt.adjust_interval_secs);
                    let step_minor = dt
                        .get("stepMinor")
                        .and_then(Value::as_i64)
                        .unwrap_or(def_dt.step_minor);
                    crate::daemon::DynamicThresholdConfig {
                        enabled,
                        min_floor_minor,
                        max_ceiling_minor,
                        target_queue_low,
                        target_queue_high,
                        adjust_interval_secs,
                        step_minor,
                    }
                }
                None => crate::daemon::DynamicThresholdConfig::default(),
            };
            let cfg = DaemonConfig {
                pool_args,
                price_refresh,
                proxy_heal,
                market_batch,
                market_reprice,
                dynamic_threshold,
                round_interval_secs,
                max_rounds,
                consecutive_failure_pause_threshold,
                max_backoff_secs,
            };
            return match panel.daemon.start_background(cfg).await {
                Ok(snap) => {
                    panel.disk_cache.invalidate();
                    encode(
                        StatusCode::OK,
                        json!({ "ok": true, "daemon": trim_daemon_snapshot(snap) }),
                    )
                }
                Err(msg) if msg.contains("shutting down") || msg.contains("closed") => {
                    eprintln!("本机控制面板：守护启动被拒：{msg}");
                    error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "SERVICE_UNAVAILABLE",
                        "控制面板正在关闭，已停止接单",
                    )
                }
                Err(msg) if msg.contains("already running") || msg.contains("lock") => {
                    eprintln!("本机控制面板：守护启动冲突：{msg}");
                    error(
                        StatusCode::CONFLICT,
                        "DAEMON_ALREADY_RUNNING",
                        &sanitize_public_error(&msg),
                    )
                }
                Err(msg) => {
                    eprintln!("本机控制面板：守护启动参数错误：{msg}");
                    invalid(&sanitize_public_error(&msg))
                }
            };
        }
        (&Method::POST, "daemon/stop") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            let snap = panel.daemon.stop().await;
            panel.disk_cache.invalidate();
            return encode(
                StatusCode::OK,
                json!({ "ok": true, "daemon": trim_daemon_snapshot(snap) }),
            );
        }
        (&Method::POST, "daemon/market-pricing") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            let Some(percent) = body
                .get("buyModeThresholdPercent")
                .and_then(Value::as_i64)
                .filter(|v| (0..=99).contains(v))
            else {
                return invalid("buyModeThresholdPercent 必须为 0..=99 的整数");
            };
            return match panel.daemon.set_buy_mode_threshold_percent(percent) {
                Ok(snap) => {
                    panel.disk_cache.invalidate();
                    encode(
                        StatusCode::OK,
                        json!({
                            "ok": true,
                            "buyModeThresholdPercent": percent,
                            "daemon": trim_daemon_snapshot(snap),
                        }),
                    )
                }
                Err(_) => error(
                    StatusCode::CONFLICT,
                    "DAEMON_NOT_RUNNING",
                    "守护进程未运行，求购阈值只能在守护运行中热更新",
                ),
            };
        }
        (&Method::POST, "daemon/refresh-prices") => {
            if !panel.enable_pool_runtime {
                return unavailable();
            }
            if let Err(resp) = reject_forbidden_path_keys(&body) {
                return resp;
            }
            if body
                .get("priceLoopbackOrigin")
                .is_some_and(|v| !v.is_null())
                || body
                    .get("price_loopback_origin")
                    .is_some_and(|v| !v.is_null())
            {
                return invalid(
                    "/api/daemon/refresh-prices 仅使用服务端配置的取价源，不接受 priceLoopbackOrigin",
                );
            }
            if panel.daemon.is_running_loopback()
                || panel.orchestrator.is_running_loopback()
                || panel.market_supervisor.is_running_loopback()
            {
                return error(
                    StatusCode::CONFLICT,
                    "PRICE_REFRESH_UNAVAILABLE",
                    "loopback 任务运行中，禁止触发实网取价",
                );
            }
            if !panel
                .daemon
                .server_price_config()
                .is_some_and(|cfg| cfg.enabled)
            {
                return error(
                    StatusCode::CONFLICT,
                    "PRICE_REFRESH_UNAVAILABLE",
                    "服务端未启用价格扫描（需通过 serve --enable-price-refresh 开启）",
                );
            }
            return match panel.daemon.trigger_price_refresh_now(None).await {
                Ok(report) => {
                    panel.disk_cache.invalidate();
                    encode(
                        StatusCode::OK,
                        json!({
                            "ok": true,
                            "scan": {
                                "pagesScanned": report.pages_scanned,
                                "itemsParsed": report.items_parsed,
                                "baselinesUpdated": report.baselines_updated,
                                "targetCurrencyBaselinesUpdated": report.target_currency_baselines_updated,
                                "samplesInserted": report.samples_inserted,
                                "currencyId": report.currency_id,
                                "observedCurrencyIds": report.observed_currency_ids,
                                "throttled": report.throttled,
                                "proxySwitches": report.proxy_switches,
                                "lastError": report.last_error.as_deref().map(sanitize_public_error),
                            },
                            "daemon": trim_daemon_snapshot(panel.daemon.snapshot()),
                        }),
                    )
                }
                Err(msg) if msg.contains("shutting down") || msg.contains("closed") => {
                    eprintln!("本机控制面板：市场扫盘在关停阶段取消：{msg}");
                    error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "SERVICE_UNAVAILABLE",
                        "控制面板正在关闭，已取消价格扫描",
                    )
                }
                Err(msg) if msg.contains("already in progress") => error(
                    StatusCode::CONFLICT,
                    "PRICE_REFRESH_BUSY",
                    &sanitize_public_error(&msg),
                ),
                Err(msg)
                    if msg.contains("loopback")
                        || msg.contains("not enabled")
                        || msg.contains("unavailable") =>
                {
                    eprintln!("本机控制面板：市场扫盘被拒：{msg}");
                    error(
                        StatusCode::CONFLICT,
                        "PRICE_REFRESH_UNAVAILABLE",
                        &sanitize_public_error(&msg),
                    )
                }
                Err(msg) if msg.contains("invalid") => {
                    eprintln!("本机控制面板：市场扫盘参数无效：{msg}");
                    invalid(&sanitize_public_error(&msg))
                }
                Err(msg) => {
                    eprintln!("本机控制面板：市场扫盘失败：{msg}");
                    error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "PRICE_REFRESH_FAILED",
                        &sanitize_public_error(&msg),
                    )
                }
            };
        }
        (&Method::GET, "state" | "status") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let runtime_snap = panel.orchestrator.snapshot();
                let daemon_snap = panel.daemon.snapshot();
                let rows = project_live_state_rows(&disk, &runtime_snap, &daemon_snap, false);
                let jobs: Vec<_> = rows
                    .iter()
                    .filter_map(|row| {
                        row["tbh"]["job"]
                            .as_object()
                            .map(|_| row["tbh"]["job"].clone())
                    })
                    .collect();
                return encode(
                    StatusCode::OK,
                    json!({
                        "rows": rows,
                        "jobs": jobs,
                        "version": VERSION,
                        "reconciliations": [],
                        "runtimeConfig": platform_pool::pool_types::default_runtime_config_public_view(),
                        "automationConfig": platform_pool::pool_types::default_automation_config_public_view(),
                        "poolSummary": disk.pool_summary,
                        "poolStatusError": disk.pool_status_error,
                    }),
                );
            }
            return dispatch_sync(
                panel,
                method,
                route,
                query,
                body,
                disk.pool_summary.as_ref(),
                disk.pool_status_error.as_deref(),
            );
        }
        (&Method::GET, "state-detail") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let Some(acct) = query
                    .get("profile")
                    .copied()
                    .and_then(|key| find_live_account(&disk, key))
                else {
                    return invalid("账号不存在");
                };
                let runtime_snap = panel.orchestrator.snapshot();
                let daemon_snap = panel.daemon.snapshot();
                let row = project_live_state_row(&disk, acct, &runtime_snap, &daemon_snap, true);
                return encode(StatusCode::OK, json!({ "row": row }));
            }
        }
        (&Method::GET, "accounts") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let runtime_snap = panel.orchestrator.snapshot();
                let daemon_snap = panel.daemon.snapshot();
                return encode(
                    StatusCode::OK,
                    project_live_accounts_response(&disk, &runtime_snap, &daemon_snap),
                );
            }
        }
        (&Method::GET, "account-network") => {
            let disk = panel.load_disk_snapshot().await;
            if panel.enable_pool_runtime
                || disk.live_pool_populated
                || !disk.net_data.proxies.is_empty()
                || disk.net_error.is_some()
            {
                return encode(StatusCode::OK, project_live_account_network(&disk));
            }
        }
        (&Method::POST, "account-network-failover") => {
            if !panel.enable_pool_runtime {
                return error(
                    StatusCode::FORBIDDEN,
                    "POOL_RUNTIME_DISABLED",
                    "请先使用 --enable-pool-runtime 启动面板以修改代理自动切换配置",
                );
            }
            let Some(enabled) = body.get("enabled").and_then(Value::as_bool) else {
                return invalid("enabled 必须为布尔值");
            };
            let approved = body
                .get("approved")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if enabled && !approved {
                return invalid("开启代理自动故障转移需要显式确认 approved=true");
            }
            let root = panel.root.clone();
            let updated = tokio::task::spawn_blocking(move || {
                let store = a3_proxy::network_store::AccountNetworkStore::new(&root);
                store.update(|data| {
                    if enabled && data.failover.interrupted {
                        return (
                            Err("上次自动切换曾中断，请先关闭保存一次核对账号状态后再重新开启"
                                .to_string()),
                            false,
                        );
                    }
                    data.failover.enabled = enabled;
                    if !enabled {
                        data.failover.interrupted = false;
                    }
                    (Ok((data.failover.enabled, data.failover.interrupted)), true)
                })
            })
            .await;
            match updated {
                Ok(Ok(Ok((en, intr)))) => {
                    panel.invalidate_caches();
                    panel.daemon.invalidate_network_cache();
                    return encode(
                        StatusCode::OK,
                        json!({
                            "ok": true,
                            "failover": {
                                "enabled": en,
                                "interrupted": intr,
                            }
                        }),
                    );
                }
                Ok(Ok(Err(msg))) => return invalid(&msg),
                Ok(Err(e)) => {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "ACCOUNT_NETWORK_SAVE_FAILED",
                        &format!("保存代理自动切换配置失败: {e}"),
                    );
                }
                Err(e) => {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "ACCOUNT_NETWORK_TASK_FAILED",
                        &format!("保存代理自动切换配置任务异常: {e}"),
                    );
                }
            }
        }
        (&Method::GET, "market/status") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let runtime_snap = panel.orchestrator.snapshot();
                let daemon_snap = panel.daemon.snapshot();
                return encode(
                    StatusCode::OK,
                    project_live_market_status(
                        &disk,
                        &runtime_snap,
                        &daemon_snap,
                        panel.enable_live_market,
                    ),
                );
            }
        }
        (&Method::GET, "market/income") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let trades: Vec<platform_pool::market_history::MarketSaleTradeRecord> = disk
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
                return encode(
                    StatusCode::OK,
                    json!(platform_pool::market_history::aggregate_sales_summary(
                        &trades,
                        now() as i64
                    )),
                );
            }
        }
        (&Method::GET, "daily-statistics") => {
            let ts_ms = now() as i64;
            let today = platform_pool::market_history::china_day_from_ms(ts_ms);
            let from = query
                .get("from")
                .or_else(|| query.get("date"))
                .copied()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(today.as_str())
                .to_string();
            let to = query
                .get("to")
                .copied()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(from.as_str())
                .to_string();
            if let Err(msg) = platform_pool::statistics::resolve_income_range(&from, &to, ts_ms) {
                return invalid(&msg);
            }
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated || panel.only_steam_ids.is_some() {
                let mut needed_currencies = std::collections::BTreeSet::new();
                for s in &disk.market_sales {
                    needed_currencies.insert(platform_pool::statistics::steam_currency_iso_code(s.currency));
                }
                let fx = if needed_currencies.is_empty() {
                    platform_pool::statistics::FxRateSnapshot::cny_only(ts_ms, "无销售记录")
                } else {
                    match panel
                        .fx_service
                        .get_rates(&panel.root, &needed_currencies, true, ts_ms)
                        .await
                    {
                        Ok(snap) => snap,
                        Err(msg) => {
                            return error(StatusCode::SERVICE_UNAVAILABLE, "FX_UNAVAILABLE", &msg)
                        }
                    }
                };
                let accounts: Vec<platform_pool::statistics::StatisticsAccountInfo> = disk
                    .accounts
                    .accounts
                    .iter()
                    .filter(|a| !a.disabled)
                    .map(|a| platform_pool::statistics::StatisticsAccountInfo {
                        profile: a.profile.clone(),
                        steam_id: a.steam_id.clone(),
                        label: if a.account.trim().is_empty() {
                            a.profile.clone()
                        } else {
                            a.account.clone()
                        },
                        connected: true,
                        sync: disk.sales_sync_by_profile.get(&a.profile).cloned(),
                    })
                    .collect();
                return match platform_pool::statistics::build_daily_statistics_view(
                    &disk.market_sales,
                    &accounts,
                    &fx,
                    &from,
                    &to,
                    ts_ms,
                ) {
                    Ok(view) => encode(StatusCode::OK, view),
                    Err(msg) => invalid(&msg),
                };
            }
            // Pure local replay mode: strictly offline, zero external HTTP requests.
            let catalog_path = panel.catalog.clone();
            let root_dir = panel.root.clone();
            let local_res = tokio::task::spawn_blocking(move || {
                let accts = catalog::read(&catalog_path).map_err(|e| e.to_string())?;
                let market = Market::read(&root_dir).unwrap_or_default();
                let sales = market.sales_ledger_records(&accts);
                let fx = platform_pool::statistics::FxRateSnapshot::cny_only(ts_ms, "本地快照");
                let accounts: Vec<platform_pool::statistics::StatisticsAccountInfo> = accts
                    .iter()
                    .map(|a| {
                        let sid = a.steam_id();
                        let profile = a.profile();
                        platform_pool::statistics::StatisticsAccountInfo {
                            profile: profile.clone(),
                            steam_id: sid.clone(),
                            label: a.display().to_string(),
                            connected: true,
                            sync: Some(a3_ledger::MarketSalesSyncRecord {
                                profile,
                                steam_id: sid,
                                last_checked_at_ms: Some(ts_ms),
                                covered_from_ms: Some(0),
                                covered_through_ms: Some(ts_ms),
                                complete: true,
                                message: "本地快照已加载".into(),
                                updated_at_ms: ts_ms,
                            }),
                        }
                    })
                    .collect();
                platform_pool::statistics::build_daily_statistics_view(&sales, &accounts, &fx, &from, &to, ts_ms)
            })
            .await
            .map_err(|e| format!("local daily-statistics task failed: {e}"))
            .and_then(|r| r);
            return match local_res {
                Ok(view) => encode(StatusCode::OK, view),
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::GET, "market-price-history") => {
            let ts_ms = now() as i64;
            let hours: i64 = match query.get("hours").copied() {
                None | Some("") => 168,
                Some(raw) => match raw.parse::<i64>() {
                    Ok(v) if matches!(v, 24 | 168 | 720) => v,
                    _ => return invalid("价格曲线时间范围无效"),
                },
            };
            let selected_hash = query
                .get("hash")
                .copied()
                .map(decode_form_query_value)
                .unwrap_or_default();
            if selected_hash.len() > 500 {
                return invalid("价格曲线商品标识无效");
            }
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let mut active_weights: BTreeMap<String, u64> = BTreeMap::new();
                for item in &disk.market_listings {
                    if matches!(
                        item.listing_status.as_str(),
                        "export_pending"
                            | "awaiting_hold_release"
                            | "inventory_ready"
                            | "verified_active"
                    ) {
                        if let Some(hash) = item
                            .market_hash_name
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            *active_weights.entry(hash.to_string()).or_insert(0) += 1;
                        }
                    }
                }
                let prices_db = platform_pool::pool_types::market_prices_db_path_for_app(
                    &panel.root,
                    panel.primary_price_app_id(),
                    false,
                );
                let cur = disk.anchor_currency;
                let history_res = tokio::task::spawn_blocking(move || {
                    a3_market::load_price_history_series(&prices_db, cur, ts_ms)
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| format!("price history load task failed: {e}"))
                .and_then(|r| r);
                let history = match history_res {
                    Ok(map) => map,
                    Err(msg) => {
                        return error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "PRICE_HISTORY_UNAVAILABLE",
                            &sanitize_public_error(&msg),
                        );
                    }
                };
                return match platform_pool::statistics::build_price_history_view(
                    &history,
                    &active_weights,
                    cur,
                    hours,
                    &selected_hash,
                    ts_ms,
                ) {
                    Ok(view) => encode(StatusCode::OK, view),
                    Err(msg) => invalid(&msg),
                };
            }
            // Pure local replay mode: read local market.json quotes offline.
            let root_dir = panel.root.clone();
            let local_res = tokio::task::spawn_blocking(move || {
                let market = Market::read(&root_dir).unwrap_or_default();
                let (cur, history, weights) = market.local_price_history_inputs(ts_ms);
                platform_pool::statistics::build_price_history_view(
                    &history,
                    &weights,
                    cur,
                    hours,
                    &selected_hash,
                    ts_ms,
                )
            })
            .await
            .map_err(|e| format!("local price history task failed: {e}"))
            .and_then(|r| r);
            return match local_res {
                Ok(view) => encode(StatusCode::OK, view),
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::GET, "steam-gift") => {
            let disk = panel.load_disk_snapshot().await;
            return encode(StatusCode::OK, panel.steam_gift.view(Some(&disk)));
        }
        (&Method::POST, "steam-gift-refresh") => {
            if !panel.steam_gift.is_enabled() {
                return error(
                    StatusCode::FORBIDDEN,
                    "STEAM_GIFT_DISABLED",
                    "余额归集（批量采购与赠送）默认关闭，请在启动 serve 时添加 --enable-steam-gift 后使用",
                );
            }
            let ids: Vec<String> = body
                .get("ids")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            if ids.iter().any(|id| !panel.steam_id_allowed(id)) {
                return invalid("请求包含超出 --only-steam-ids 允许范围的账号");
            }
            let full_refresh = match body.get("fullRefresh") {
                None | Some(Value::Null) => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => return invalid("fullRefresh 参数须为布尔值"),
            };
            let disk = panel.load_disk_snapshot().await;
            return match panel
                .steam_gift
                .start_refresh_with_mode(ids, full_refresh, Some(&disk))
            {
                Ok(v) => encode(StatusCode::OK, v),
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::POST, "steam-gift-purchase-plan" | "steam-gift-gift-plan") => {
            if !panel.steam_gift.is_enabled() {
                return error(
                    StatusCode::FORBIDDEN,
                    "STEAM_GIFT_DISABLED",
                    "余额归集（批量采购与赠送）默认关闭，请在启动 serve 时添加 --enable-steam-gift 后使用",
                );
            }
            let Some(owner) = body
                .get("clientId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| s.len() >= 8 && s.len() <= 128)
            else {
                return invalid("缺少有效的 clientId");
            };
            let kind = if route == "steam-gift-purchase-plan" {
                crate::steam_gift::GiftBatchKind::Purchase
            } else {
                crate::steam_gift::GiftBatchKind::Gift
            };
            let disk = panel.load_disk_snapshot().await;
            return match panel
                .steam_gift
                .handle_preview_request(owner.to_string(), kind, body, Some(disk))
                .await
            {
                Ok(v) => encode(StatusCode::OK, v),
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::POST, "steam-gift-submit") => {
            if !panel.steam_gift.is_enabled() {
                return error(
                    StatusCode::FORBIDDEN,
                    "STEAM_GIFT_DISABLED",
                    "余额归集（批量采购与赠送）默认关闭，请在启动 serve 时添加 --enable-steam-gift 后使用",
                );
            }
            let Some(owner) = body
                .get("clientId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| s.len() >= 8 && s.len() <= 128)
            else {
                return invalid("缺少有效的 clientId");
            };
            let Some(plan_id) = body
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return invalid("缺少预览编号 id");
            };
            let approved = body.get("approved").and_then(Value::as_bool).unwrap_or(false);
            let disk = panel.load_disk_snapshot().await;
            return match panel.steam_gift.submit(owner, plan_id, approved, Some(&disk)) {
                Ok(v) => encode(StatusCode::OK, v),
                Err(msg) if msg.contains("预览已过期") => {
                    error(StatusCode::CONFLICT, "PREVIEW_PLAN_EXPIRED", &msg)
                }
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::POST, "steam-gift-control") => {
            if !panel.steam_gift.is_enabled() {
                return error(
                    StatusCode::FORBIDDEN,
                    "STEAM_GIFT_DISABLED",
                    "余额归集（批量采购与赠送）默认关闭，请在启动 serve 时添加 --enable-steam-gift 后使用",
                );
            }
            let Some(id) = body.get("id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
                return invalid("缺少批次编号 id");
            };
            let Some(action) = body.get("action").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
                return invalid("缺少批次操作 action");
            };
            let disk = panel.load_disk_snapshot().await;
            return match panel.steam_gift.control(id, action, Some(&disk)) {
                Ok(v) => encode(StatusCode::OK, v),
                Err(msg) => invalid(&msg),
            };
        }
        (&Method::GET | &Method::POST, "market/listings" | "market/inventory" | "accounts-inventory") => {
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let Some(acct) = query
                    .get("profile")
                    .copied()
                    .or_else(|| body["id"].as_str())
                    .and_then(|key| find_live_account(&disk, key))
                else {
                    return invalid("账号不存在");
                };
                if route == "market/listings" {
                    return encode(StatusCode::OK, project_live_market_listings(&disk, acct));
                }
                return encode(StatusCode::OK, project_live_market_inventory(&disk, acct));
            }
        }
        (&Method::POST, "discover" | "refresh") => {
            panel.disk_cache.invalidate();
            let disk = panel.load_disk_snapshot().await;
            if disk.live_pool_populated {
                let runtime_snap = panel.orchestrator.snapshot();
                let daemon_snap = panel.daemon.snapshot();
                let rows = project_live_state_rows(&disk, &runtime_snap, &daemon_snap, false);
                let found: Vec<String> = rows
                    .iter()
                    .filter_map(|r| r["profile"].as_str().map(str::to_string))
                    .collect();
                {
                    let mut model = panel.model.lock().unwrap_or_else(|e| e.into_inner());
                    for row in rows {
                        panel.event(&mut model, "upsert", json!({"row": row}));
                    }
                }
                return encode(
                    StatusCode::OK,
                    json!({ "ok": true, "found": found, "results": [] }),
                );
            }
        }
        _ => {}
    }

    dispatch_sync(panel, method, route, query, body, None, None)
}

fn dispatch_sync(
    panel: &Arc<Panel>,
    method: &Method,
    route: &str,
    query: &BTreeMap<&str, &str>,
    body: Value,
    pool_summary: Option<&platform_pool::pool_import::PoolStatusReport>,
    pool_status_error: Option<&str>,
) -> Response<Body> {
    let mut model = panel.model.lock().unwrap();
    let catalog = match catalog::read(&panel.catalog) {
        Ok(accounts) => accounts,
        Err(err) => return internal(err),
    };
    let market = match Market::read(&panel.root) {
        Ok(market) => market,
        Err(err) if route.starts_with("market/") => return internal(err),
        Err(_) => Market::default(),
    };
    let ok = |value| encode(StatusCode::OK, value);
    match (method, route) {
        (&Method::GET, "state" | "status") => {
            let rows: Vec<_> = catalog
                .iter()
                .filter(|row| !row.hidden)
                .map(|row| panel.row(row, &model, &market, false))
                .collect();
            let jobs: Vec<_> = rows
                .iter()
                .filter_map(|row| {
                    row["tbh"]["job"]
                        .as_object()
                        .map(|_| row["tbh"]["job"].clone())
                })
                .collect();
            ok(json!({
                "rows": rows,
                "jobs": jobs,
                "version": VERSION,
                "reconciliations": [],
                "runtimeConfig": platform_pool::pool_types::default_runtime_config_public_view(),
                "automationConfig": platform_pool::pool_types::default_automation_config_public_view(),
                "poolSummary": pool_summary,
                "poolStatusError": pool_status_error,
            }))
        }
        (&Method::GET, "state-detail") => {
            let Some(acct) = query
                .get("profile")
                .filter(|s| is_valid_profile(s))
                .and_then(|key| account_for(&catalog, key))
            else {
                return invalid("账号不存在");
            };
            ok(json!({"row": panel.row(acct, &model, &market, true)}))
        }
        (&Method::GET, "onboarding") | (&Method::POST, "onboarding") => {
            if method == Method::POST && body["accepted"] != true {
                return invalid("请确认首次运行说明");
            }
            match catalog::accepted(&panel.catalog, method == Method::POST) {
                Ok(accepted) => ok(json!({"accepted":accepted})),
                Err(err) => internal(err),
            }
        }
        (&Method::GET, "accounts") => {
            let accounts: Vec<_> = catalog.iter().map(|row| market.account_view(row)).collect();
            ok(json!({"accounts":accounts, "busy":false, "queued":0, "networkEnabled":false}))
        }
        (&Method::POST, "accounts-import" | "accounts-import-new") => {
            let Some(rows) = body.get("rows") else {
                return invalid("请使用本地账号导入");
            };
            let Ok(rows) = serde_json::from_value::<Vec<ImportRow>>(rows.clone()) else {
                return invalid("本地账号仅接受 account 和 remark");
            };
            match catalog::import(&panel.catalog, rows, route == "accounts-import-new") {
                Ok(count) => {
                    match catalog::read(&panel.catalog) {
                        Ok(accounts) => {
                            for account in accounts {
                                panel.publish(&account, &mut model, &market);
                            }
                        }
                        Err(err) => return internal(err),
                    }
                    ok(json!({"count":count}))
                }
                Err(platform_pool::WinError::Io(err))
                    if err.kind() == std::io::ErrorKind::InvalidInput =>
                {
                    invalid(&err.to_string())
                }
                Err(err) => internal(err),
            }
        }
        (&Method::POST, "accounts-remove") => {
            let Some(account) = body["id"].as_str().and_then(|s| account_for(&catalog, s)) else {
                return invalid("账号不存在");
            };
            let profile = account.profile();
            if model
                .jobs
                .get(&profile)
                .is_some_and(|job| job.state == "running" || job.state == "paused")
                || panel.simulation_path(&profile).is_file()
            {
                return error(
                    StatusCode::CONFLICT,
                    "ACCOUNT_REVIEW_REQUIRED",
                    "请先处理本地任务或账本",
                );
            }
            if let Err(err) = catalog::remove(&panel.catalog, account.id) {
                return internal(err);
            }
            model.jobs.remove(&profile);
            panel.event(&mut model, "remove", json!({"profile":profile}));
            ok(json!({"ok":true}))
        }
        (&Method::POST, "discover" | "refresh" | "read-alerts") => {
            if route == "discover" {
                if let Err(err) = catalog::set_hidden(&panel.catalog, None) {
                    return internal(err);
                }
            }
            for mut account in catalog {
                if route == "discover" {
                    account.hidden = false;
                }
                panel.publish(&account, &mut model, &market);
            }
            let found: Vec<_> = catalog::read(&panel.catalog)
                .unwrap_or_default()
                .iter()
                .map(Account::profile)
                .collect();
            ok(json!({"ok":true,"found":found,"results":[]}))
        }
        (&Method::POST, "stop-all") => {
            for account in &catalog {
                let profile = account.profile();
                if let Some(job) = model.jobs.get_mut(&profile) {
                    job.ticket = Uuid::nil();
                    job.state = "stopped";
                    job.replay = None;
                    panel.publish(account, &mut model, &market);
                }
            }
            ok(json!({"ok":true,"results":[]}))
        }
        (&Method::POST, "shutdown") => {
            drop(model);
            panel.stop_all();
            let _ = panel.shutdown.send(true);
            ok(json!({"ok":true,"results":[]}))
        }
        (
            &Method::POST,
            "start" | "run/start" | "pause" | "run/stop" | "client-control" | "rename" | "ack"
            | "accounts/reconcile" | "remove",
        ) => {
            let keys = body["profiles"]
                .as_array()
                .or(body["clientIds"].as_array())
                .or(body["ports"].as_array());
            let singles;
            let keys = match keys {
                Some(keys) if !keys.is_empty() && keys.len() <= 512 => keys,
                None if route == "accounts/reconcile" && body["profile"].is_string() => {
                    singles = vec![body["profile"].clone()];
                    &singles
                }
                _ => return invalid("请提供账号列表"),
            };
            let Some(keys) = keys
                .iter()
                .map(|key| key.as_str().filter(|key| key.len() <= 24))
                .collect::<Option<Vec<_>>>()
            else {
                return invalid("账号格式错误");
            };
            let mut results = Vec::new();
            let mut seen = std::collections::BTreeSet::new();
            for key in keys {
                let Some(acct) = account_for(&catalog, key) else {
                    results.push(json!({"clientId":key,"ok":false,"message":"账号不存在"}));
                    continue;
                };
                if !seen.insert(acct.id) {
                    continue;
                }
                let result = control(panel, &mut model, &market, acct, route, &body);
                results.push(json!({
                    "profile":acct.profile(), "clientId":format!("lite:{}",acct.steam_id()),
                    "ok":result.is_ok(), "message": result.err(),
                }));
            }
            let count = results.iter().filter(|r| r["ok"] == true).count();
            let status = if count == results.len() || !route.starts_with("run/") {
                StatusCode::OK
            } else if count == 0 {
                StatusCode::CONFLICT
            } else {
                StatusCode::MULTI_STATUS
            };
            let mut reply = json!({"ok":count==results.len(),"results":results});
            if status == StatusCode::CONFLICT {
                reply["error"] =
                    json!({"code":"MANAGEMENT_RUN_FAILED","message":"账号任务未能启动或停止"});
            }
            encode(status, reply)
        }
        (&Method::GET, "diagnostic-export") => {
            let events: Vec<_> = model
                .jobs
                .values()
                .enumerate()
                .flat_map(|(i, job)| {
                    job.logs.iter().map(move |log| json!({
                    "client":i+1, "at":log["at"], "kind":log["kind"], "message":log["message"],
                }))
                })
                .collect();
            ok(json!({
                "schema":"a3-diagnostic-export-v1", "product":"traymon-runner", "appVersion":VERSION,
                "mode":"local-replay","exportedAt":now(), "summary":{"includedClients":catalog.len()},
                "connectionHistory":{"events":events},
            }))
        }
        (&Method::GET, "templates") => ok(json!({"templates":[],"defaultTemplateId":null})),
        (&Method::GET, "market/status") => {
            ok(market.status(&catalog, &model.rules, &model.drafts, now() as i64))
        }
        (&Method::GET, "market/income") => ok(market.income(&catalog, now() as i64)),
        (
            &Method::GET | &Method::POST,
            "market/inventory" | "market/listings" | "accounts-inventory",
        ) => {
            let Some(account) = query
                .get("profile")
                .copied()
                .or_else(|| body["id"].as_str())
                .and_then(|key| account_for(&catalog, key))
            else {
                return invalid("账号不存在");
            };
            if route == "market/listings" {
                return ok(market.listings(account));
            }
            ok(market.inventory(account, model.rules.get(&account.profile())))
        }
        (&Method::POST, "market/policy") => {
            let Some(profiles) = body["profiles"].as_array() else {
                return invalid("请提供账号列表");
            };
            let Some(accounts) = profiles
                .iter()
                .map(|key| key.as_str().and_then(|key| account_for(&catalog, key)))
                .collect::<Option<Vec<_>>>()
            else {
                return invalid("账号不存在");
            };
            if body["enabled"] == true {
                return unavailable();
            }
            let threshold = if let Some(value) = body.get("threshold") {
                let Some(threshold) = value.as_str().filter(|text| {
                    platform_pool::market_pricing::parse_positive_price_minor(text).is_some()
                }) else {
                    return invalid("本地价格筛选阈值无效");
                };
                Some(threshold)
            } else {
                None
            };
            let rules = platform_pool::market_pricing::ListingPricingRule::from_policy_value(Some(&body));
            let mut updated = model.rules.clone();
            let mut results = Vec::new();
            for account in accounts {
                let profile = account.profile();
                let previous = updated
                    .get(&profile)
                    .and_then(|rule| rule["threshold"].as_str());
                let value =
                    json!({"enabled":false,"pricing":rules,"threshold":threshold.or(previous)});
                updated.insert(profile.clone(), value);
                results.push(json!({"profile":profile,"ok":true}));
            }
            if let Err(err) = catalog::save_market(&panel.catalog, &updated, &model.drafts) {
                return internal(err);
            }
            model.rules = updated;
            ok(json!({"ok":true,"results":results}))
        }
        (&Method::POST, "market/draft") => {
            let Some(acct) = body["profile"]
                .as_str()
                .and_then(|key| account_for(&catalog, key))
            else {
                return invalid("账号不存在");
            };
            let Some(id) = body["assetid"].as_str() else {
                return invalid("缺少资产编号");
            };
            let inventory = market.inventory(acct, model.rules.get(&acct.profile()));
            let Some(asset) = inventory["assets"]
                .as_array()
                .and_then(|assets| assets.iter().find(|a| a["assetid"] == id))
            else {
                return invalid("资产不在本地快照");
            };
            let Some(price) = asset["draft"]["buyerFen"].as_i64() else {
                return invalid("资产缺少可核对的本地报价");
            };
            if let Some(existing) = model.drafts.iter().rev().find(|draft| {
                draft["profile"] == acct.profile()
                    && draft["assetid"] == id
                    && draft["hash"] == asset["hash"]
                    && draft["amount"] == asset["amount"]
                    && draft["currency"] == inventory["currency"]
                    && draft["buyerFen"] == price
                    && draft["sellerFen"] == asset["draft"]["sellerFen"]
            }) {
                return ok(existing.clone());
            }
            if model.drafts.len() >= 512 {
                return invalid("本次面板已保存 512 件模拟草稿");
            }
            let draft = json!({"id":Uuid::new_v4().to_string(),"profile":acct.profile(),"assetid":id,
                "hash":asset["hash"],"name":asset["name"],"amount":asset["amount"],"currency":inventory["currency"],
                "at":now(),"buyerFen":price,"sellerFen":asset["draft"]["sellerFen"],"kind":"draft",
                "status":"complete","message":"本地模拟售价草稿"});
            let mut updated = model.drafts.clone();
            updated.push(draft.clone());
            if let Err(err) = catalog::save_market(&panel.catalog, &model.rules, &updated) {
                return internal(err);
            }
            model.drafts = updated;
            ok(draft)
        }
        _ => unavailable(),
    }
}

fn control(
    panel: &Arc<Panel>,
    model: &mut Model,
    market: &Market,
    account: &Account,
    route: &str,
    body: &Value,
) -> std::result::Result<(), &'static str> {
    let profile = account.profile();
    match route {
        "start" | "run/start" => panel.start(model, account)?,
        "pause" | "client-control" | "run/stop" => {
            if let Some(job) = model.jobs.get_mut(&profile) {
                let pause = route == "pause";
                job.ticket = Uuid::nil();
                job.state = if pause { "paused" } else { "stopped" };
                if !pause {
                    job.replay = None;
                }
                job.log(
                    "info",
                    if pause {
                        "已暂停本地回放。"
                    } else {
                        "已停止本地回放。"
                    }
                    .into(),
                );
            }
        }
        "rename" => catalog::rename(
            &panel.catalog,
            account.id,
            body["name"].as_str().ok_or("需要备注")?,
        )
        .map_err(|_| "无法保存备注")?,
        "ack" | "accounts/reconcile" => {
            let path = panel.simulation_path(&profile);
            let status = ledger::status(&path).map_err(|_| "没有可核对的本地模拟操作")?;
            if status.pending != 0 {
                let scenario = match status.scenario.as_str() {
                    "lost-reply" => Scenario::LostReply,
                    "unresolved" => Scenario::Unresolved,
                    "happy" => Scenario::Happy,
                    _ => return Err("无法识别原模拟场景"),
                };
                if ledger::simulate(&path, scenario)
                    .map_err(|_| "本地核对失败")?
                    .pending
                    != 0
                {
                    return Err("证据不足，原操作仍待核对");
                }
            }
        }
        "remove" => {
            if model
                .jobs
                .get(&profile)
                .is_some_and(|job| job.state == "running" || job.state == "paused")
            {
                return Err("请先停止任务");
            }
            catalog::set_hidden(&panel.catalog, Some(account.id))
                .map_err(|_| "无法更新监控记录")?;
        }
        _ => return Err("操作不可用"),
    }
    if matches!(route, "rename" | "remove") {
        if let Ok(rows) = catalog::read(&panel.catalog) {
            if let Some(updated) = account_for(&rows, &profile) {
                panel.publish(updated, model, market);
            }
        }
    } else {
        panel.publish(account, model, market);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::{HOST, ORIGIN};

    fn make_test_panel(root: PathBuf, enable_proxy_self_heal: bool) -> Arc<Panel> {
        let catalog = root.join("panel.sqlite");
        catalog::initialize(&catalog).unwrap();
        let (events, _) = broadcast::channel(JOURNAL_SIZE);
        let (shutdown, _) = watch::channel(false);
        let orchestrator = Arc::new(PoolOrchestrator::new(root.clone()));
        let daemon = Arc::new(DaemonSupervisor::new(root.clone(), orchestrator.clone()));
        let market_supervisor = Arc::new(MarketSellSupervisor::new(false));
        let steam_gift = Arc::new(crate::steam_gift::SteamGiftService::new(root.clone(), false));
        Arc::new(Panel {
            root,
            catalog,
            port: 18080,
            token: "test-token-123".into(),
            epoch: "test-epoch".into(),
            enable_pool_runtime: true,
            enable_live_market: false,
            enable_auto_list_market: false,
            enable_proxy_self_heal,
            clash_config: None,
            only_steam_ids: None,
            orchestrator,
            daemon,
            market_supervisor,
            steam_gift,
            worker_runtime_dirs: std::sync::RwLock::new(Vec::new()),
            disk_cache: LivePoolDiskCache::default(),
            fx_service: Arc::new(platform_pool::statistics::FxRateService::default()),
            control_lock: tokio::sync::Mutex::new(()),
            events,
            shutdown,
            model: Mutex::new(Model::default()),
        })
    }

    async fn call_handler(
        panel: &Arc<Panel>,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Vec<u8>) {
        let _peer_unused = ();
        let mut req_builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(HOST, format!("127.0.0.1:{}", panel.port))
            .header(ORIGIN, format!("http://127.0.0.1:{}", panel.port))
            .header("x-control-token", panel.token.as_str());
        let req_body = match body {
            Some(v) => {
                req_builder = req_builder.header("content-type", "application/json");
                Body::from(v.to_string())
            }
            None => Body::empty(),
        };
        let req = req_builder.body(req_body).unwrap();
        let resp = tbh_api_handler(State(panel.clone()), req).await;
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        (status, bytes.to_vec())
    }

    #[tokio::test]
    async fn favicon_returns_204_and_capabilities_expose_proxy_self_heal() {
        let tmp = std::env::temp_dir().join(format!(
            "a3-web-test-{}",
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let panel = make_test_panel(tmp.clone(), true);

        // Decoupled TBH API router serves only `/api/*` (static/favicon handled by `steam-core`).
        let (fav_status, _fav_body) = call_handler(&panel, Method::GET, "/favicon.ico", None).await;
        assert_eq!(fav_status, StatusCode::NOT_FOUND);

        let (ps_status, ps_body) = call_handler(&panel, Method::GET, "/api/pool/state", None).await;
        assert_eq!(ps_status, StatusCode::OK);
        let ps_json: Value = serde_json::from_slice(&ps_body).unwrap();
        assert_eq!(ps_json["capabilities"]["proxySelfHeal"], true);

        // Local empty pool mode preserves original /api/state & /api/accounts behavior.
        let (st_status, st_body) = call_handler(&panel, Method::GET, "/api/state", None).await;
        assert_eq!(st_status, StatusCode::OK);
        let st_json: Value = serde_json::from_slice(&st_body).unwrap();
        assert!(st_json["rows"].as_array().unwrap().is_empty());

        let (ac_status, ac_body) = call_handler(&panel, Method::GET, "/api/accounts", None).await;
        assert_eq!(ac_status, StatusCode::OK);
        let ac_json: Value = serde_json::from_slice(&ac_body).unwrap();
        assert_eq!(ac_json["networkEnabled"], false);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn live_pool_http_endpoints_and_cache_invalidation() {
        let tmp = std::env::temp_dir().join(format!(
            "a3-web-live-proj-test-{}",
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&tmp).unwrap();

        // Populate encrypted accounts.dpapi.json + account-network.dpapi.json via real DPAPI stores.
        let steam_id = "76561198000001234";
        let profile = format!("m-{steam_id}");
        let accounts_payload = json!({
            "schema": "a3-accounts-v1",
            "accounts": {
                steam_id: {
                    "profile": profile,
                    "steamId": steam_id,
                    "account": "live_tester",
                    "source": "unit-test",
                    "importedAtMs": 1_700_000_000_000i64,
                    "refreshToken": "fake-refresh-token",
                    "identitySecret": "fake-identity-secret",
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
            tmp.join("accounts.dpapi.json"),
            serde_json::to_vec_pretty(&envelope).unwrap(),
        )
        .unwrap();

        let net_store = a3_proxy::network_store::AccountNetworkStore::new(&tmp);
        let mut net_data = a3_proxy::network_store::AccountNetworkData::default();
        net_data.proxies.push(a3_proxy::network_store::ManagedProxy {
            id: "clash-testnode0001".into(),
            label: "SG-Node-01".into(),
            protocol: a3_proxy::network_store::ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 49100,
            username: Some("u".into()),
            password: Some("p".into()),
            fixed_exit: true,
            source: "clash-local-import".into(),
            clash_fingerprint: Some("testnode0001".into()),
            clash_group_id: None,
            clash_node_name: Some("SG-Node-01".into()),
            check: Some(a3_proxy::network_store::ProxyCheckRecord {
                at: 1_700_000_000_000,
                exit: "198.51.100.7".into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 42,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1_700_000_000_000,
        });
        net_data.bindings.insert(
            steam_id.into(),
            a3_proxy::network_store::AccountNetworkBinding {
                steam_id: steam_id.into(),
                mode: "proxy".into(),
                proxy_id: Some("clash-testnode0001".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        net_store.save(&net_data).unwrap();

        let panel = make_test_panel(tmp.clone(), false);

        // /api/state projects live pool account
        let (st_status, st_body) = call_handler(&panel, Method::GET, "/api/state", None).await;
        assert_eq!(st_status, StatusCode::OK);
        let st_json: Value = serde_json::from_slice(&st_body).unwrap();
        assert_eq!(st_json["rows"].as_array().unwrap().len(), 1);
        assert_eq!(st_json["rows"][0]["profile"], profile);
        assert_eq!(st_json["rows"][0]["clientId"], format!("lite:{steam_id}"));
        assert_eq!(st_json["rows"][0]["name"], "live_tester");

        // /api/accounts projects live pool with networkEnabled=true
        let (ac_status, ac_body) = call_handler(&panel, Method::GET, "/api/accounts", None).await;
        assert_eq!(ac_status, StatusCode::OK);
        let ac_json: Value = serde_json::from_slice(&ac_body).unwrap();
        assert_eq!(ac_json["networkEnabled"], true);
        assert_eq!(ac_json["accounts"][0]["connected"], true);
        assert_eq!(ac_json["accounts"][0]["box"], "SG-Node-01 (198.51.100.7) · 2FA");
        assert!(ac_json["accounts"][0]["message"].is_null());

        // POST /api/accounts-inventory works in live pool mode (Carbon P1-2)
        let (ai_status, ai_body) = call_handler(
            &panel,
            Method::POST,
            "/api/accounts-inventory",
            Some(json!({"id": steam_id})),
        )
        .await;
        assert_eq!(ai_status, StatusCode::OK);
        let ai_json: Value = serde_json::from_slice(&ai_body).unwrap();
        assert_eq!(ai_json["complete"], false);
        assert_eq!(ai_json["readState"], "not_read");
        assert!(ai_json["readAt"].is_null());

        // /api/account-network projects real proxy without password leak
        let (net_status, net_body) =
            call_handler(&panel, Method::GET, "/api/account-network", None).await;
        assert_eq!(net_status, StatusCode::OK);
        let net_json: Value = serde_json::from_slice(&net_body).unwrap();
        assert_eq!(net_json["proxies"][0]["id"], "clash-testnode0001");
        assert_eq!(net_json["accounts"][0]["exit"], "198.51.100.7");
        assert!(net_json["proxies"][0].get("password").is_none());

        // POST /api/account-network-failover fail-closed without approved=true, persists toggle
        let (fo_bad_st, _) = call_handler(
            &panel,
            Method::POST,
            "/api/account-network-failover",
            Some(json!({ "enabled": true, "approved": false })),
        )
        .await;
        assert_eq!(fo_bad_st, StatusCode::BAD_REQUEST);
        let (fo_on_st, fo_on_body) = call_handler(
            &panel,
            Method::POST,
            "/api/account-network-failover",
            Some(json!({ "enabled": true, "approved": true })),
        )
        .await;
        assert_eq!(fo_on_st, StatusCode::OK);
        let fo_on_json: Value = serde_json::from_slice(&fo_on_body).unwrap();
        assert_eq!(fo_on_json["failover"]["enabled"], true);
        let (fo_off_st, fo_off_body) = call_handler(
            &panel,
            Method::POST,
            "/api/account-network-failover",
            Some(json!({ "enabled": false, "approved": false })),
        )
        .await;
        assert_eq!(fo_off_st, StatusCode::OK);
        let fo_off_json: Value = serde_json::from_slice(&fo_off_body).unwrap();
        assert_eq!(fo_off_json["failover"]["enabled"], false);

        // /api/market/status, /api/market/listings, /api/market/inventory
        let (ms_status, ms_body) =
            call_handler(&panel, Method::GET, "/api/market/status", None).await;
        assert_eq!(ms_status, StatusCode::OK);
        let ms_json: Value = serde_json::from_slice(&ms_body).unwrap();
        assert_eq!(ms_json["profiles"][0]["profile"], profile);

        let (ml_status, ml_body) = call_handler(
            &panel,
            Method::GET,
            &format!("/api/market/listings?profile={profile}"),
            None,
        )
        .await;
        assert_eq!(ml_status, StatusCode::OK);
        let ml_json: Value = serde_json::from_slice(&ml_body).unwrap();
        assert_eq!(ml_json["complete"], true);

        let (mi_status, mi_body) = call_handler(
            &panel,
            Method::GET,
            &format!("/api/market/inventory?profile={profile}"),
            None,
        )
        .await;
        assert_eq!(mi_status, StatusCode::OK);
        let mi_json: Value = serde_json::from_slice(&mi_body).unwrap();
        assert_eq!(mi_json, ai_json);

        // POST /api/daemon/market-pricing validates bounds and requires a running daemon.
        let (mp_bad_status, _) = call_handler(
            &panel,
            Method::POST,
            "/api/daemon/market-pricing",
            Some(json!({ "buyModeThresholdPercent": 100 })),
        )
        .await;
        assert_eq!(mp_bad_status, StatusCode::BAD_REQUEST);
        let (mp_idle_status, mp_idle_body) = call_handler(
            &panel,
            Method::POST,
            "/api/daemon/market-pricing",
            Some(json!({ "buyModeThresholdPercent": 10 })),
        )
        .await;
        assert_eq!(mp_idle_status, StatusCode::CONFLICT);
        let mp_idle_json: Value = serde_json::from_slice(&mp_idle_body).unwrap();
        assert_eq!(mp_idle_json["error"]["code"], "DAEMON_NOT_RUNNING");
        assert_eq!(ms_json["livePricingEditable"], false);

        // POST /api/refresh invalidates cache & returns found profile
        let (rf_status, rf_body) =
            call_handler(&panel, Method::POST, "/api/refresh", Some(json!({}))).await;
        assert_eq!(rf_status, StatusCode::OK);
        let rf_json: Value = serde_json::from_slice(&rf_body).unwrap();
        assert_eq!(rf_json["ok"], true);
        assert_eq!(rf_json["found"][0], profile);

        // Decoupled TBH API router does not serve static assets (owned by `steam-core`).
        for asset_path in [
            "/daily-income.js",
            "/daily-income.css",
            "/price-history.js",
            "/price-history.css",
            "/steam-gift.js",
            "/steam-gift.css",
        ] {
            let (st, _) = call_handler(&panel, Method::GET, asset_path, None).await;
            assert_eq!(st, StatusCode::NOT_FOUND, "unexpected static asset route {asset_path}");
        }
        let (sg_get_st, sg_get_body) =
            call_handler(&panel, Method::GET, "/api/steam-gift", None).await;
        assert_eq!(sg_get_st, StatusCode::OK);
        let sg_json: Value = serde_json::from_slice(&sg_get_body).unwrap();
        assert_eq!(sg_json["enabled"], false);
        let (sg_post_st, sg_post_body) = call_handler(
            &panel,
            Method::POST,
            "/api/steam-gift-submit",
            Some(json!({"clientId": "test-client-1234", "id": "p1", "approved": true})),
        )
        .await;
        assert_eq!(sg_post_st, StatusCode::FORBIDDEN);
        let sg_err: Value = serde_json::from_slice(&sg_post_body).unwrap();
        assert_eq!(sg_err["error"]["code"], "STEAM_GIFT_DISABLED");
        let (ph_status, ph_body) = call_handler(
            &panel,
            Method::GET,
            "/api/market-price-history?hours=24",
            None,
        )
        .await;
        assert_eq!(ph_status, StatusCode::OK);
        let ph_json: Value = serde_json::from_slice(&ph_body).unwrap();
        assert_eq!(ph_json["hours"], 24);
        assert!(ph_json["products"].is_array());
        assert_eq!(
            decode_form_query_value("Experience+Bread+%28King%29"),
            "Experience Bread (King)"
        );
        assert_eq!(
            decode_form_query_value("Nature+Heart+Charm+%28%E2%98%85%E2%98%85%E2%98%85%29"),
            "Nature Heart Charm (★★★)"
        );

        // Seed a CNY sale in the account's primary ledger and verify /api/daily-statistics & /api/market/income.
        let now_ts = now() as i64;
        let today = platform_pool::market_history::china_day_from_ms(now_ts);
        let acct_db = platform_pool::pool_import::account_ledger_path_for_mode(&tmp, &profile, false).unwrap();
        std::fs::create_dir_all(acct_db.parent().unwrap()).unwrap();
        a3_ledger::upsert_market_sales(
            &acct_db,
            &[a3_ledger::MarketSaleLedgerRecord {
                trade_id: format!("{steam_id}:p100"),
                profile: profile.clone(),
                steam_id: steam_id.into(),
                purchase_id: "p100".into(),
                listing_id: "l100".into(),
                asset_id: "a100".into(),
                market_hash_name: "Experience Bread (King)".into(),
                item_name: "Experience Bread (King)".into(),
                amount: 1,
                currency: 23,
                seller_fen: 42,
                fee_fen: Some(6),
                buyer_fen: Some(48),
                sold_at_ms: now_ts.saturating_sub(1_000),
                day: today.clone(),
                state: "sold".into(),
                first_seen_at_ms: now_ts,
                checked_at_ms: now_ts,
            }],
        )
        .unwrap();
        // Pre-seed FX cache so test stays 100% offline.
        std::fs::write(
            tmp.join("daily-income-fx.json"),
            serde_json::to_vec(&platform_pool::statistics::FxRateSnapshot::cny_only(now_ts, "Frankfurter"))
                .unwrap(),
        )
        .unwrap();
        panel.disk_cache.invalidate();

        let (ds_status, ds_body) = call_handler(
            &panel,
            Method::GET,
            &format!("/api/daily-statistics?from={today}&to={today}"),
            None,
        )
        .await;
        assert_eq!(ds_status, StatusCode::OK);
        let ds_json: Value = serde_json::from_slice(&ds_body).unwrap();
        assert_eq!(ds_json["totalFen"], 42);
        assert_eq!(ds_json["count"], 1);
        assert_eq!(ds_json["rows"][0]["cnyFen"], 42);

        let (inc_status, inc_body) =
            call_handler(&panel, Method::GET, "/api/market/income", None).await;
        assert_eq!(inc_status, StatusCode::OK);
        let inc_json: Value = serde_json::from_slice(&inc_body).unwrap();
        assert_eq!(inc_json["totalTrades"], 1);
        assert_eq!(inc_json["byCurrency"][0]["netFen"], 42);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn server_pinned_clash_config_inherits_only_in_live_mode() {
        let tmp = std::env::temp_dir().join(format!("a3-web-clash-pin-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let pinned = PathBuf::from(r"E:\mock\single-airport.yaml");
        let base_panel = make_test_panel(tmp.clone(), true);
        let panel = Arc::new(Panel {
            root: base_panel.root.clone(),
            catalog: base_panel.catalog.clone(),
            port: base_panel.port,
            token: base_panel.token.clone(),
            epoch: base_panel.epoch.clone(),
            enable_pool_runtime: true,
            enable_live_market: false,
            enable_auto_list_market: false,
            enable_proxy_self_heal: true,
            clash_config: Some(pinned.clone()),
            only_steam_ids: None,
            orchestrator: base_panel.orchestrator.clone(),
            daemon: base_panel.daemon.clone(),
            market_supervisor: base_panel.market_supervisor.clone(),
            steam_gift: base_panel.steam_gift.clone(),
            worker_runtime_dirs: std::sync::RwLock::new(Vec::new()),
            disk_cache: LivePoolDiskCache::default(),
            fx_service: base_panel.fx_service.clone(),
            control_lock: tokio::sync::Mutex::new(()),
            events: base_panel.events.clone(),
            shutdown: base_panel.shutdown.clone(),
            model: Mutex::new(Model::default()),
        });

        let live_args = parse_pool_run_args(
            &panel,
            &json!({
                "all": true,
                "dryRun": true
            }),
        )
        .await
        .expect("live pool args should parse");
        assert_eq!(live_args.clash_config.as_deref(), Some(pinned.as_path()));

        let loopback_args = parse_pool_run_args(
            &panel,
            &json!({
                "all": true,
                "dryRun": true,
                "loopbackApiBase": "http://127.0.0.1:19999"
            }),
        )
        .await
        .expect("loopback pool args should parse");
        assert_eq!(loopback_args.clash_config, None);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn only_steam_ids_confines_panel_and_shutdown_signals_subscribers() {
        let tmp = std::env::temp_dir().join(format!("pm_scope_test_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();

        let mut scope = BTreeSet::new();
        scope.insert("76561198000000101".to_string());
        let opts = ServeOptions {
            enable_pool_runtime: true,
            only_steam_ids: Some(scope),
            ..ServeOptions::default()
        };
        let panel = WebPanelState::new(tmp.clone(), opts).expect("create scoped panel");
        assert!(panel.steam_id_allowed("76561198000000101"));
        assert!(panel.steam_id_allowed("m-76561198000000101"));
        assert!(!panel.steam_id_allowed("76561198000000202"));

        // parse_pool_run_args confines `all: true` strictly to the allowed steam IDs
        let args = parse_pool_run_args(&panel, &json!({ "all": true, "dryRun": true }))
            .await
            .expect("scoped all should confine to allowed profile");
        assert!(!args.all);
        assert_eq!(args.profiles, vec!["m-76561198000000101".to_string()]);

        // Out-of-scope profile is rejected fail-closed
        let rejected = parse_pool_run_args(
            &panel,
            &json!({ "profiles": ["m-76561198000000202"], "dryRun": true }),
        )
        .await;
        assert!(rejected.is_err());

        // POST /api/shutdown triggers subscribe_shutdown()
        let shutdown_rx = panel.subscribe_shutdown();
        assert!(!*shutdown_rx.borrow());
        let (status, _) = call_handler(&panel, Method::POST, "/api/shutdown", Some(json!({}))).await;
        assert_eq!(status, StatusCode::OK);
        assert!(*shutdown_rx.borrow());

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn only_steam_ids_scopes_market_ledger_before_truncation_and_blocks_stats_replay_fallback() {
        let tmp = std::env::temp_dir().join(format!("pm_scope_ledger_stats_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();

        let allowed_sid = "76561198000000501";
        let excluded_sid = "76561198000000502";
        let allowed_prof = format!("m-{allowed_sid}");
        let excluded_prof = format!("m-{excluded_sid}");

        // Seed 3 newer listings on the excluded account and 2 older listings on the allowed account.
        let excluded_db =
            platform_pool::pool_import::account_ledger_path_for_mode(&tmp, &excluded_prof, false)
                .unwrap();
        std::fs::create_dir_all(excluded_db.parent().unwrap()).unwrap();
        let allowed_db =
            platform_pool::pool_import::account_ledger_path_for_mode(&tmp, &allowed_prof, false)
                .unwrap();
        std::fs::create_dir_all(allowed_db.parent().unwrap()).unwrap();

        let mk_rec = |req_id: &str, prof: &str, ts: i64| a3_ledger::MarketListingLedgerRecord {
            request_id: req_id.into(),
            profile: prof.into(),
            asset_kind: "consumable".into(),
            instance_id: req_id.into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some(req_id.into()),
            market_hash_name: Some("Bread".into()),
            available_at_ms: Some(ts),
            steam_listing_id: None,
            currency: Some(1),
            buyer_fen: Some(50),
            seller_fen: None,
            fee_fen: None,
            listing_status: "inventory_ready".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: ts,
            updated_at_ms: ts,
        };

        for (i, ts) in [(1, 5000), (2, 6000), (3, 7000)] {
            a3_ledger::upsert_market_listing(
                &excluded_db,
                &mk_rec(&format!("excl-{i}"), &excluded_prof, ts),
            )
            .unwrap();
        }
        for (i, ts) in [(1, 1000), (2, 2000)] {
            a3_ledger::upsert_market_listing(
                &allowed_db,
                &mk_rec(&format!("allow-{i}"), &allowed_prof, ts),
            )
            .unwrap();
        }

        let mut scope = BTreeSet::new();
        scope.insert(allowed_sid.to_string());
        let opts = ServeOptions {
            enable_pool_runtime: true,
            only_steam_ids: Some(scope),
            ..ServeOptions::default()
        };
        let panel = WebPanelState::new(tmp.clone(), opts).expect("create scoped panel");

        // With limit=1, pre-truncation filtering must return the newest allowed listing (allow-2)
        // and report totalListings == 2 (not 0 hidden behind the 3 newer excluded listings).
        let (status, body_bytes) = call_handler(
            &panel,
            Method::GET,
            "/api/pool/market-ledger?limit=1",
            None,
        )
        .await;
        let body: Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(body["totalListings"].as_u64(), Some(2));
        let listings = body["listings"].as_array().expect("listings array");
        assert_eq!(listings.len(), 1);
        assert_eq!(listings[0]["requestId"].as_str(), Some("allow-2"));
        assert_eq!(listings[0]["profile"].as_str(), Some(allowed_prof.as_str()));

        // Seed an unrelated account in local replay panel.sqlite catalog.
        // With only_steam_ids set and 0 matching live accounts in accounts.dpapi.json,
        // /api/daily-statistics MUST NOT fall through to the unfiltered local replay catalog.
        platform_pool::catalog::import(
            &panel.catalog,
            vec![platform_pool::catalog::ImportRow {
                account: "replay_only_user".into(),
                remark: "ReplayAccount".into(),
            }],
            false,
        )
        .unwrap();

        let today = platform_pool::market_history::china_day_from_ms(now() as i64);
        let (st_status, st_bytes) = call_handler(
            &panel,
            Method::GET,
            &format!("/api/daily-statistics?from={today}&to={today}"),
            None,
        )
        .await;
        let st_body: Value = serde_json::from_slice(&st_bytes).unwrap();
        assert_eq!(st_status, StatusCode::OK, "body={st_body}");
        let st_coverage = st_body["coverage"]
            .as_array()
            .expect("statistics coverage array");
        assert!(
            st_coverage.is_empty(),
            "scoped daily-statistics must return empty live coverage, not replay catalog: {st_body}"
        );
        assert_eq!(st_body["rows"].as_array().map(Vec::len), Some(0));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
