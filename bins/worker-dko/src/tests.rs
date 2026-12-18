//! Loopback end-to-end tests for `worker-dko`:
//! 1. Read-only mode zero-write guarantee & immediate ticket release.
//! 2. Full gameplay lifecycle (`/auth/session` -> `/auth/terms` -> `/char/create` -> `CombatPacer` -> `/sync`).
//! 3. Steam export happy-path (`/op auction_upload` -> `/internal/market/enqueue` with AppID 5639130).
//! 4. `BlockedUnknown` atomic fence persistence & strict zero-resend across cycles & restarts.

use crate::fence::{fence_path, load_fence};
use crate::ipc_client::CoreIpcClient;
use crate::runner::{
    find_existing_char_slot, find_first_empty_slot, make_organic_hero_name, resolve_create_class,
    run_dko_account, DkoRunnerOptions, PendingTicketReleases,
};
use crate::telemetry::{now_utc_ms_u64, CachedPriceSnapshot, DkoAccountSnap};
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine as _;
use dko_protocol::constants::{DEFAULT_BUILD, DEFAULT_CLIENT_HASH, DEFAULT_TERMS_VER};
use dko_sim::items::make_kon;
use dko_sim::{tables, DkoLedger};
use platform_ipc::{
    AssignedAccountInfo, MarketEnqueueRequest, PriceSnapshotResponse, APP_ID_DKO, IDENTITY_DKO,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(Default)]
struct CoreMockState {
    presence_hits: AtomicUsize,
    ticket_hits: AtomicUsize,
    ticket_release_hits: AtomicUsize,
    enqueued: StdMutex<Vec<MarketEnqueueRequest>>,
}

#[derive(Default)]
struct DkoMockState {
    auth_hits: AtomicUsize,
    terms_hits: AtomicUsize,
    create_hits: AtomicUsize,
    select_hits: AtomicUsize,
    sync_hits: AtomicUsize,
    op_hits: AtomicUsize,
    segments_received: AtomicUsize,
}

async fn spawn_router(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{addr}")
}

async fn spawn_core_mock() -> (String, Arc<CoreMockState>) {
    let st = Arc::new(CoreMockState::default());
    let router = Router::new()
        .route(
            "/internal/steam/acquire-presence",
            post(
                |State(s): State<Arc<CoreMockState>>, Json(req): Json<Value>| async move {
                    s.presence_hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "ok": true,
                            "steamId": req["steamId"],
                            "sessionGeneration": "gen-1",
                            "activeAppIds": [APP_ID_DKO],
                            "sharedCmReused": true
                        })),
                    )
                },
            ),
        )
        .route(
            "/internal/steam/ticket",
            post(
                |State(s): State<Arc<CoreMockState>>, Json(req): Json<Value>| async move {
                    let n = s.ticket_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    let b64 = base64::engine::general_purpose::STANDARD.encode(b"dko-test-ticket");
                    (
                        StatusCode::OK,
                        Json(json!({
                            "ok": true,
                            "steamId": req["steamId"],
                            "appId": APP_ID_DKO,
                            "identity": IDENTITY_DKO,
                            "lease": format!("lease-{n}"),
                            "activeAppIds": [APP_ID_DKO],
                            "ticketB64": b64
                        })),
                    )
                },
            ),
        )
        .route(
            "/internal/steam/release-ticket",
            post(|State(s): State<Arc<CoreMockState>>| async move {
                s.ticket_release_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({ "ok": true })))
            }),
        )
        .route(
            "/internal/market/enqueue",
            post(
                |State(s): State<Arc<CoreMockState>>, Json(req): Json<MarketEnqueueRequest>| async move {
                    let key = format!("{}:{}:{}", req.steam_id, req.app_id, req.asset_id);
                    s.enqueued.lock().unwrap().push(req);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "ok": true,
                            "deduplicated": false,
                            "key": key,
                            "state": "queued",
                            "queueDepth": 1
                        })),
                    )
                },
            ),
        )
        .with_state(Arc::clone(&st));
    (spawn_router(router).await, st)
}

fn temp_test_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir()
        .join("worker-dko-tests")
        .join(format!("{tag}-{}-{}", std::process::id(), now_utc_ms_u64()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn test_account(sid: &str) -> AssignedAccountInfo {
    AssignedAccountInfo {
        steam_id: sid.to_string(),
        profile: sid.to_string(),
        account: "dko_test".into(),
        proxy_exit_ip: "127.0.0.1".into(),
        proxy_label: "mock".into(),
        local_proxy_port: 0,
        enabled: true,
    }
}

fn base_runner_opts(dko_url: String, data_dir: PathBuf) -> DkoRunnerOptions {
    DkoRunnerOptions {
        server_base_url: dko_url,
        build: DEFAULT_BUILD.into(),
        client_hash: DEFAULT_CLIENT_HASH.into(),
        worker_data_dir: Some(data_dir),
        allow_loopback: true,
        allow_host_tun: false,
        enable_live_session: true,
        enable_live_gameplay: false,
        enable_live_export: false,
        enable_manual_trade_house: false,
        trade_queues: None,
        allow_char_create: false,
        default_class: "knight".into(),
        min_export_value_minor: 0,
        market_currency: 1,
        synthetic_demo_market: false,
        step_interval_ms: 20,
        max_cycles: Some(2),
        request_timeout_ms: 2_000,
        op_timeout_ms: 2_000,
    }
}

#[tokio::test]
async fn readonly_mode_releases_ticket_and_never_writes() {
    let (core_url, core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());
    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.auth_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "tok_ro",
                        "steam_id": "76561198000010001",
                        "chars": [],
                        "market": true,
                        "trade": true,
                        "terms": 0,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": { "stars": 50, "unlocks": { "market": true } },
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/auth/terms",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.terms_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({ "terms": 3, "terms_ver": 3 })))
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({ "acks": [] })))
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("readonly");
    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    run_dko_account(
        ipc,
        test_account("76561198000010001"),
        base_runner_opts(dko_url, data_dir.clone()),
        prices,
        Arc::clone(&snaps),
        pending,
        rx,
    )
    .await;

    assert_eq!(core_st.presence_hits.load(Ordering::SeqCst), 1);
    assert_eq!(core_st.ticket_hits.load(Ordering::SeqCst), 1);
    assert_eq!(core_st.ticket_release_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.auth_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.terms_hits.load(Ordering::SeqCst), 0);
    assert_eq!(dko_st.sync_hits.load(Ordering::SeqCst), 0);

    let snap = snaps.read().unwrap().get("76561198000010001").unwrap().clone();
    assert_eq!(snap.shop_stars, 50);
    assert!(snap.shop_market_license);
    assert!(snap.last_error.is_none());
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn full_gameplay_loopback_creates_char_paces_and_syncs() {
    let (core_url, core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());

    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.auth_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "tok_gp",
                        "steam_id": "76561198000020002",
                        "chars": [],
                        "market": true,
                        "trade": true,
                        "terms": 0,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": { "stars": 0, "unlocks": {} },
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/auth/terms",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.terms_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({ "terms": DEFAULT_TERMS_VER, "terms_ver": DEFAULT_TERMS_VER })),
                )
            }),
        )
        .route(
            "/char/create",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.create_hits.fetch_add(1, Ordering::SeqCst);
                let l = DkoLedger::new_character(1_000_003, "knight", "Dko020002");
                (
                    StatusCode::OK,
                    Json(json!({
                        "slot": 0,
                        "state": l.st,
                        "now": 1796980000,
                        "seq": 0,
                        "seeds": { "0": 1000003, "1": 1007922, "2": 1015555 },
                        "holds": {},
                        "standing": { "strikes": 0, "next_ban": 0 }
                    })),
                )
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>, Json(body): Json<Value>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                let segs = body["segments"].as_array().cloned().unwrap_or_default();
                s.segments_received.fetch_add(segs.len(), Ordering::SeqCst);
                let acks: Vec<Value> = segs
                    .iter()
                    .map(|seg| {
                        let seq = seg["seq"].as_u64().unwrap_or(0);
                        assert!(!seg["h"].as_str().unwrap_or("").is_empty());
                        json!({
                            "seq": seq,
                            "seeds": { "3": 1022334, "4": 1033445 },
                            "packet": { "id": 8000 + seq, "gids": ["gold:25"] }
                        })
                    })
                    .collect();
                (StatusCode::OK, Json(json!({ "acks": acks, "wait_ms": 0 })))
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("gameplay");
    let mut opts = base_runner_opts(dko_url, data_dir.clone());
    opts.enable_live_gameplay = true;
    opts.allow_char_create = true;
    opts.max_cycles = Some(3);

    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    run_dko_account(
        ipc,
        test_account("76561198000020002"),
        opts,
        prices,
        Arc::clone(&snaps),
        pending,
        rx,
    )
    .await;

    assert_eq!(core_st.ticket_release_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.terms_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.create_hits.load(Ordering::SeqCst), 1);
    assert!(dko_st.sync_hits.load(Ordering::SeqCst) >= 1);
    assert!(dko_st.segments_received.load(Ordering::SeqCst) >= 1);

    let snap = snaps.read().unwrap().get("76561198000020002").unwrap().clone();
    assert_eq!(snap.char_slot, Some(0));
    assert_eq!(snap.char_class, "knight");
    assert!(snap.segments_synced >= 1);
    assert!(snap.current_tick >= 150);
    assert!(snap.last_error.is_none());
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn export_happy_path_enqueues_dko_appid_and_dedups() {
    let (core_url, core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());

    let kon_key = tables().kon_items.keys().next().expect("kon table non-empty");
    let mut kon = make_kon(kon_key);
    kon["id"] = json!(501);
    kon["name"] = json!("Flame Helm Kon");
    let mut initial_ledger = DkoLedger::new_character(1_000_003, "knight", "Dko030003");
    initial_ledger.st["inv"].as_array_mut().unwrap().push(kon.clone());
    let initial_state = initial_ledger.st.clone();

    let mut post_upload_state = initial_state.clone();
    post_upload_state["inv"] = json!([]);
    post_upload_state["auction"] = json!({
        "list": [{ "lid": 91, "iid": "5639130999001", "item": { "id": 501, "name": "Flame Helm Kon" } }],
        "recv": []
    });

    let init_st_clone = initial_state.clone();
    let post_st_clone = post_upload_state.clone();
    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.auth_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "tok_exp",
                        "steam_id": "76561198000030003",
                        "chars": [{ "slot": 0, "cls": "knight", "name": "Dko030003", "lvl": 10 }],
                        "market": true,
                        "trade": true,
                        "terms": DEFAULT_TERMS_VER,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": { "stars": 50, "unlocks": { "market": true } },
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/char/select",
            post(move |State(s): State<Arc<DkoMockState>>| {
                let st_json = init_st_clone.clone();
                async move {
                    s.select_hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "slot": 0,
                            "state": st_json,
                            "now": 1796980000,
                            "seq": 0,
                            "seeds": { "0": 1000003, "1": 1007922, "2": 1015555 },
                            "holds": {},
                            "standing": { "strikes": 0, "next_ban": 0 }
                        })),
                    )
                }
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>, Json(body): Json<Value>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                let acks: Vec<Value> = body["segments"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|seg| json!({ "seq": seg["seq"].as_u64().unwrap_or(0), "seeds": { "3": 1022334 } }))
                    .collect();
                (StatusCode::OK, Json(json!({ "acks": acks, "wait_ms": 0 })))
            }),
        )
        .route(
            "/op",
            post(move |State(s): State<Arc<DkoMockState>>, Json(body): Json<Value>| {
                let post_json = post_st_clone.clone();
                async move {
                    s.op_hits.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(body["op"], "auction_upload");
                    assert_eq!(body["id"], 501);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "slot": 0,
                            "state": post_json,
                            "now": 1796980005,
                            "seq": 10,
                            "seeds": { "0": 1000003, "1": 1007922, "2": 1015555, "3": 1022334 },
                            "holds": {}
                        })),
                    )
                }
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("export-ok");
    let mut opts = base_runner_opts(dko_url, data_dir.clone());
    opts.enable_live_gameplay = true;
    opts.enable_live_export = true;
    opts.min_export_value_minor = 10;
    opts.max_cycles = Some(2);

    let mut price_map = BTreeMap::new();
    price_map.insert("Flame Helm Kon".to_string(), 50i64);
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot {
        response: Some(PriceSnapshotResponse {
            app_id: APP_ID_DKO,
            currency_code: 1,
            updated_at_ms: now_utc_ms_u64(),
            export_threshold_minor: 10,
            dynamic_anchor_item: None,
            prices: price_map,
            thin_market_keys: vec![],
            raw_price_catalog_json: None,
            strategy_overrides: None,
        }),
        fetched_at_ms: now_utc_ms_u64(),
    }));

    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    run_dko_account(
        ipc,
        test_account("76561198000030003"),
        opts,
        prices,
        Arc::clone(&snaps),
        pending,
        rx,
    )
    .await;

    assert_eq!(dko_st.op_hits.load(Ordering::SeqCst), 1);
    let enqueued = core_st.enqueued.lock().unwrap().clone();
    assert_eq!(enqueued.len(), 1);
    assert_eq!(enqueued[0].app_id, APP_ID_DKO);
    assert_eq!(enqueued[0].asset_id, "5639130999001");
    assert_eq!(enqueued[0].market_hash_name, "Flame Helm Kon");
    assert_eq!(enqueued[0].currency, 1);

    let fence = load_fence(Some(&data_dir), "76561198000030003").unwrap();
    assert!(fence.blocked_unknown.is_none());
    assert!(fence.enqueued_iids.contains("5639130999001"));
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn blocked_unknown_persists_fence_and_halts_reupload_across_restart() {
    let (core_url, _core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());

    let kon_key = tables().kon_items.keys().next().expect("kon table non-empty");
    let mut kon = make_kon(kon_key);
    kon["id"] = json!(602);
    kon["name"] = json!("Void Blade Kon");
    let mut initial_ledger = DkoLedger::new_character(1_000_003, "knight", "Dko040004");
    initial_ledger.st["inv"].as_array_mut().unwrap().push(kon);
    let initial_state = initial_ledger.st.clone();

    let init_st_clone = initial_state.clone();
    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.auth_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "tok_blk",
                        "steam_id": "76561198000040004",
                        "chars": [{ "slot": 0, "cls": "knight", "name": "Dko040004", "lvl": 10 }],
                        "market": true,
                        "trade": true,
                        "terms": DEFAULT_TERMS_VER,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": { "stars": 50, "unlocks": { "market": true } },
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/char/select",
            post(move |State(s): State<Arc<DkoMockState>>| {
                let st_json = init_st_clone.clone();
                async move {
                    s.select_hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "slot": 0,
                            "state": st_json,
                            "now": 1796980000,
                            "seq": 0,
                            "seeds": { "0": 1000003, "1": 1007922, "2": 1015555 },
                            "holds": {}
                        })),
                    )
                }
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>, Json(body): Json<Value>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                let acks: Vec<Value> = body["segments"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|seg| json!({ "seq": seg["seq"].as_u64().unwrap_or(0), "seeds": { "3": 1022334 } }))
                    .collect();
                (StatusCode::OK, Json(json!({ "acks": acks, "wait_ms": 0 })))
            }),
        )
        .route(
            "/op",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.op_hits.fetch_add(1, Ordering::SeqCst);
                // Force client op timeout -> BlockedUnknown!
                tokio::time::sleep(Duration::from_millis(600)).await;
                (StatusCode::OK, Json(json!({})))
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("blocked-unknown");
    let mut opts = base_runner_opts(dko_url, data_dir.clone());
    opts.enable_live_gameplay = true;
    opts.enable_live_export = true;
    opts.min_export_value_minor = 0;
    opts.op_timeout_ms = 150;
    opts.max_cycles = Some(3);

    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    // Run 1: triggers timeout on cycle 1 -> persists BlockedUnknown -> cycles 2 & 3 MUST NOT resend!
    run_dko_account(
        ipc.clone(),
        test_account("76561198000040004"),
        opts.clone(),
        Arc::clone(&prices),
        Arc::clone(&snaps),
        Arc::clone(&pending),
        rx,
    )
    .await;

    assert_eq!(dko_st.op_hits.load(Ordering::SeqCst), 1);
    let fpath = fence_path(&data_dir, "76561198000040004").unwrap();
    assert!(fpath.exists());
    let fence = load_fence(Some(&data_dir), "76561198000040004").unwrap();
    assert_eq!(
        fence.blocked_unknown.as_ref().map(|b| b.op.as_str()),
        Some("auction_upload")
    );
    assert_eq!(
        fence.blocked_unknown.as_ref().and_then(|b| b.item_id),
        Some(602)
    );
    let snap = snaps.read().unwrap().get("76561198000040004").unwrap().clone();
    assert!(snap.blocked_unknown_reason.is_some());

    // Run 2 (simulated restart with same data_dir): MUST load persisted fence and still send 0 extra /op!
    let (_tx2, rx2) = watch::channel(false);
    run_dko_account(
        ipc,
        test_account("76561198000040004"),
        opts,
        prices,
        Arc::clone(&snaps),
        pending,
        rx2,
    )
    .await;
    assert_eq!(dko_st.op_hits.load(Ordering::SeqCst), 1);

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn transient_char_select_failure_recovers_without_zombifying() {
    let (core_url, core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());

    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.auth_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "tok_retry",
                        "steam_id": "76561198000050005",
                        "chars": [{ "slot": 0, "cls": "knight", "name": "Dko050005", "lvl": 5 }],
                        "market": true,
                        "trade": true,
                        "terms": DEFAULT_TERMS_VER,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": { "stars": 0, "unlocks": {} },
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/char/select",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                let n = s.select_hits.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        [("retry-after", "1")],
                        Json(json!({ "error": "overloaded" })),
                    );
                }
                let l = DkoLedger::new_character(1_000_003, "knight", "Dko050005");
                (
                    StatusCode::OK,
                    [("retry-after", "0")],
                    Json(json!({
                        "slot": 0,
                        "state": l.st,
                        "now": 1796980000,
                        "seq": 0,
                        "seeds": { "0": 1000003, "1": 1007922 },
                        "holds": {}
                    })),
                )
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>, Json(body): Json<Value>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                let acks: Vec<Value> = body["segments"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|seg| json!({ "seq": seg["seq"].as_u64().unwrap_or(0), "seeds": { "2": 1015555 } }))
                    .collect();
                (StatusCode::OK, Json(json!({ "acks": acks, "wait_ms": 0 })))
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("recover-select");
    let mut opts = base_runner_opts(dko_url, data_dir.clone());
    opts.enable_live_gameplay = true;
    opts.max_cycles = Some(3);

    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    run_dko_account(
        ipc,
        test_account("76561198000050005"),
        opts,
        prices,
        Arc::clone(&snaps),
        pending,
        rx,
    )
    .await;

    // Must authenticate once, retry /char/select after 503 without zombifying, and sync segments!
    assert_eq!(core_st.ticket_hits.load(Ordering::SeqCst), 1);
    assert_eq!(core_st.ticket_release_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.auth_hits.load(Ordering::SeqCst), 1);
    assert_eq!(dko_st.select_hits.load(Ordering::SeqCst), 2);
    assert!(dko_st.sync_hits.load(Ordering::SeqCst) >= 1);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn seven_slot_char_detection_and_organic_naming() {
    let all_empty = vec![Value::Null; 7];
    assert_eq!(find_existing_char_slot(&all_empty), None);
    assert_eq!(find_first_empty_slot(&all_empty), Some(0));

    // Real Godot server returns 7-element array where occupied entries omit `"slot"` field.
    let mut with_slot2 = vec![Value::Null; 7];
    with_slot2[2] = json!({ "cls": "ranger", "name": "Brynvale", "lvl": 8 });
    assert_eq!(find_existing_char_slot(&with_slot2), Some(2));
    assert_eq!(find_first_empty_slot(&with_slot2), Some(0));

    // Placeholder object with lvl=0 is NOT treated as an occupied character.
    let placeholder = vec![json!({ "slot": 0, "cls": "", "lvl": 0 }), Value::Null];
    assert_eq!(find_existing_char_slot(&placeholder), None);

    // Organic hero names stay <= 14 ASCII chars and vary across attempts.
    let n0 = make_organic_hero_name("76561198000011001", 0);
    let n1 = make_organic_hero_name("76561198000011001", 1);
    let n2 = make_organic_hero_name("76561198000011001", 2);
    for n in [&n0, &n1, &n2] {
        assert!(!n.is_empty() && n.len() <= 14);
        assert!(n.chars().all(|c| c.is_ascii_alphanumeric()));
    }
    assert_ne!(n0, n1);
    assert_ne!(n1, n2);

    // Starter class resolution respects FREE_CLASSES and supports "auto".
    assert_eq!(resolve_create_class("ranger", "76561198000011001"), "ranger");
    assert_eq!(resolve_create_class("assassin", "76561198000011001"), "knight");
    let auto_cls = resolve_create_class("auto", "76561198000011001");
    assert!(matches!(auto_cls.as_str(), "knight" | "ranger" | "mage"));
}

#[test]
fn growth_build_policy_plans_adv_difficulty_endless_life_paragon_gems_and_rare_charm() {
    use crate::policy::{item_score, plan_maintenance_intents};
    use dko_sim::items::make_bless;

    // 1. Fresh Knight: turns on `adv=true`, unlocks ls0 (Campfire) -> ls6 (Overflow Bags).
    let mut ledger = DkoLedger::new_character(42, "knight", "Aldblade");
    ledger.st["hero"]["gold"] = json!(500);
    let intents = plan_maintenance_intents(&ledger);
    assert!(intents.iter().any(|i| i["a"] == "adv" && i["on"] == true));
    assert!(intents.iter().any(|i| i["a"] == "life" && i["id"] == "ls0"));
    let is_godot_native_intent = |it: &Value| {
        matches!(
            it["a"].as_str(),
            Some("potion_at" | "potion_up" | "star_slot" | "skill" | "stone_get" | "asc" | "asc_node")
        )
    };
    for it in intents {
        if !is_godot_native_intent(&it) {
            assert_eq!(ledger.apply_intent(&it), "", "intent failed: {it}");
        }
    }
    assert_eq!(ledger.st["adv"].as_bool(), Some(true));
    assert_eq!(ledger.life_level("ls0"), 1);

    // Next window unlocks ls6 (Overflow Bags pinned at Pack[0]).
    let intents2 = plan_maintenance_intents(&ledger);
    assert!(intents2.iter().any(|i| i["a"] == "life" && i["id"] == "ls6"));
    for it in intents2 {
        if !is_godot_native_intent(&it) {
            assert_eq!(ledger.apply_intent(&it), "", "intent failed: {it}");
        }
    }
    assert_eq!(ledger.life_level("ls6"), 1);
    assert_eq!(ledger.lfv("f_fill"), 1);

    // 2. Lv70 Bloodmoon cleared: enters Endless-1, spends Zenith (`aspd`), crafts & sockets gems,
    //    wears non-binding Rare charm (`rar <= 2`), and refuses to auto-wear Legendary+ charms.
    ledger.st["hero"]["lvl"] = json!(70);
    ledger.st["hero"]["plvl"] = json!(60);
    ledger.st["hero"]["gold"] = json!(50000);
    ledger.st["rec"]["d2:10-7"] = json!([1, 100]);
    ledger.st["gems"] = json!({ "ruby1": 10, "diamond2": 1 });
    ledger.st["hero"]["equip"]["weapon"]["soc"] = json!([""]);

    let (rare_bid, leg_bid) = {
        let mut r = None;
        let mut l = None;
        for (bid, bd) in &tables().blessings {
            if !bd.cls.is_empty() && bd.cls != "knight" {
                continue;
            }
            if bd.rar <= 2 && r.is_none() {
                r = Some(bid.clone());
            } else if bd.rar >= 3 && l.is_none() {
                l = Some(bid.clone());
            }
        }
        (r.expect("rare charm exists"), l.expect("leg charm exists"))
    };
    let mut rare_c = make_bless(&rare_bid);
    rare_c["id"] = json!(801);
    let mut leg_c = make_bless(&leg_bid);
    leg_c["id"] = json!(802);
    ledger.st["inv"] = json!([rare_c, leg_c]);
    ledger.recompute();

    let intents3 = plan_maintenance_intents(&ledger);
    assert!(intents3.iter().any(|i| i["a"] == "endless" && i["n"] == 1));
    assert!(intents3.iter().any(|i| i["a"] == "paragon" && i["id"] == "aspd" && i["n"] == 50));
    assert!(intents3.iter().any(|i| i["a"] == "gem_craft" && i["gem"] == "ruby2"));
    assert!(intents3.iter().any(|i| i["a"] == "gem_set" && i["slot"] == "weapon" && i["gem"] == "diamond2"));
    assert!(intents3.iter().any(|i| i["a"] == "bless_equip" && i["id"] == 801));
    assert!(!intents3.iter().any(|i| i["a"] == "bless_equip" && i["id"] == 802));
    for it in intents3 {
        if !is_godot_native_intent(&it) {
            assert_eq!(ledger.apply_intent(&it), "", "intent failed: {it}");
        }
    }
    assert_eq!(ledger.st["endless"].as_i64(), Some(1));
    assert_eq!(ledger.paragon_rank("aspd"), 50);
    assert_eq!(ledger.st["hero"]["bless"][0]["id"].as_i64(), Some(801));

    // 3. Weapon DPS + MF scoring prefers higher DPS + MF over raw ilvl alone.
    let weak_w = json!({
        "slot": "weapon", "ilvl": 15, "rar": 2,
        "stats": { "wdmg": 20, "wspd": 90 }
    });
    let strong_w = json!({
        "slot": "weapon", "ilvl": 14, "rar": 2,
        "stats": { "wdmg": 34, "wspd": 115, "main": 12, "mf_bp": 400 }
    });
    assert!(item_score(&strong_w, "knight", 20) > item_score(&weak_w, "knight", 20));
}

#[test]
fn queue_state_renders_as_running_not_error() {
    use crate::telemetry::build_reports;

    let acc = test_account("76561198000011001");
    let mut snaps = BTreeMap::new();
    snaps.insert(
        acc.steam_id.clone(),
        DkoAccountSnap {
            online: true,
            queue_pos: Some(142),
            queue_eta_s: Some(360),
            last_error: None,
            ..Default::default()
        },
    );
    let reports = build_reports(&[acc], &snaps, "cls=knight", true, false, 10);
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].status, "running");
    assert!(reports[0].last_error.is_none());
    assert!(reports[0].stage_summary.contains("DKO 排队中 #142"));
}

#[test]
fn transport_guard_protects_shared_proxy_pool_on_upstream_outages_and_backs_off() {
    use crate::runner::{is_local_proxy_bridge_error, TransportGuard};

    // Upstream DO Railway timeouts or generic send_error must NOT be misclassified as local proxy failure.
    assert!(!is_local_proxy_bridge_error(
        "send_error: error sending request for url (https://dungekon-steam-server-production.up.railway.app/auth/session)"
    ));
    assert!(!is_local_proxy_bridge_error(
        "operation timed out waiting for response"
    ));
    // Definite local proxy bridge refusal IS classified as local proxy error.
    assert!(is_local_proxy_bridge_error(
        "error trying to connect: tcp connect error: 127.0.0.1:41234 connection refused (os error 10061)"
    ));
    assert!(is_local_proxy_bridge_error(
        "proxy tunnel unsuccessful: 502 Bad Gateway"
    ));

    let mut g = TransportGuard::default();
    // 5 consecutive upstream timeouts: NEVER report proxy failure, exponential backoff 8->16->32->60->60.
    let expected_backoffs = [8u64, 16, 32, 60, 60];
    for (i, &exp_b) in expected_backoffs.iter().enumerate() {
        let (rep, refresh, backoff) = g.record_transport_failure(
            "send_error: error sending request for url (https://dungekon-steam-server-production.up.railway.app/auth/session)",
            1000 + (i as i64) * 10,
        );
        assert!(!rep, "upstream outage must never report proxy error");
        assert_eq!(backoff, exp_b);
        assert_eq!(refresh, (i + 1) % 3 == 0);
    }

    // Success resets backoff cleanly.
    g.record_success();
    assert_eq!(g.consecutive_transport_failures, 0);

    // Local proxy failure requires >= 3 consecutive hits and enforces 300s cooldown.
    let (rep1, ref1, _) = g.record_transport_failure("127.0.0.1:50000 connection refused", 2000);
    assert!(!rep1 && ref1);
    let (rep2, ref2, _) = g.record_transport_failure("127.0.0.1:50000 connection refused", 2010);
    assert!(!rep2 && ref2);
    let (rep3, ref3, _) = g.record_transport_failure("127.0.0.1:50000 connection refused", 2020);
    assert!(rep3 && ref3, "3rd consecutive local proxy error should report once");
    // 4th hit within 300s cooldown must NOT spam core.
    let (rep4, _, _) = g.record_transport_failure("127.0.0.1:50000 connection refused", 2100);
    assert!(!rep4, "cooldown must suppress duplicate proxy report");
    // After 300s cooldown elapsed, reporting is permitted again.
    let (rep5, _, _) = g.record_transport_failure("127.0.0.1:50000 connection refused", 2325);
    assert!(rep5);
}

#[test]
fn sim_clock_anchor_and_anti_ban_circuit_breaker_enforce_strict_pacing_and_stop() {
    use crate::runner::{anti_ban_trip_reason, OutOfOrderTracker, SimClockAnchor};
    use dko_protocol::StandingWire;
    use std::time::{Duration, Instant};

    let t0 = Instant::now();
    let anchor = SimClockAnchor {
        anchored_at: t0,
        anchored_tick: 0,
    };
    // At t0 (0ms elapsed), advancing 150 ticks (15_000ms + 250ms cushion) must wait 15_250ms.
    assert_eq!(anchor.remaining_wait_ms(150, t0), 15_250);
    // After 10s elapsed, 5_250ms remain.
    assert_eq!(
        anchor.remaining_wait_ms(150, t0 + Duration::from_secs(10)),
        5_250
    );
    // After 15.3s elapsed, 0ms remain for tick 150, and ~14_950ms remain for tick 300.
    assert_eq!(
        anchor.remaining_wait_ms(150, t0 + Duration::from_millis(15_300)),
        0
    );
    assert_eq!(
        anchor.remaining_wait_ms(300, t0 + Duration::from_millis(15_300)),
        14_950
    );

    // Clean standing & no resync -> no trip.
    let clean = StandingWire {
        rank: None,
        trade: None,
        strikes: Some(0),
        next_ban: Some(0),
    };
    assert!(anti_ban_trip_reason(false, None, Some(&clean), 0).is_none());

    // Any non-out_of_order server resync trips circuit breaker immediately with exact reason.
    let trip_resync =
        anti_ban_trip_reason(true, Some("audit_digest_mismatch"), Some(&clean), 0).unwrap();
    assert!(trip_resync.contains("audit_digest_mismatch"));

    // Isolated zero-strike `out_of_order` resyncs self-heal up to 4x per 600s window, then trip on 5th.
    let mut ooo = OutOfOrderTracker::default();
    for (idx, ts) in [1000i64, 1060, 1120, 1180].into_iter().enumerate() {
        let c = ooo.record(ts);
        assert_eq!(c, idx + 1);
        assert!(anti_ban_trip_reason(true, Some("out_of_order"), Some(&clean), c).is_none());
    }
    let c5 = ooo.record(1240);
    assert_eq!(c5, 5);
    let trip_ooo =
        anti_ban_trip_reason(true, Some("out_of_order"), Some(&clean), c5).unwrap();
    assert!(trip_ooo.contains("repeated_out_of_order"));
    // Once the 600s window expires, isolated `out_of_order` recovers cleanly again.
    let c6 = ooo.record(1900);
    assert_eq!(c6, 1);
    assert!(anti_ban_trip_reason(true, Some("out_of_order"), Some(&clean), c6).is_none());

    // Non-zero strike trips IMMEDIATELY even on `out_of_order` or without resync.
    let struck = StandingWire {
        rank: None,
        trade: None,
        strikes: Some(1),
        next_ban: Some(86400),
    };
    let trip_strike = anti_ban_trip_reason(false, None, Some(&struck), 0).unwrap();
    assert!(trip_strike.contains("strikes=1"));
    let trip_strike_ooo =
        anti_ban_trip_reason(true, Some("out_of_order"), Some(&struck), 1).unwrap();
    assert!(trip_strike_ooo.contains("strikes=1"));

    // Rank/trade restriction trips immediately.
    let restricted = StandingWire {
        rank: Some(-1),
        trade: None,
        strikes: Some(0),
        next_ban: None,
    };
    assert!(anti_ban_trip_reason(false, None, Some(&restricted), 0).is_some());
}

#[test]
fn knight_build_policy_plans_potions_constellations_stones_ascendancy_and_adv_hold_breakout() {
    use crate::policy::plan_maintenance_intents;

    // 1. Fresh Lv3 Knight stuck in Z1-D1 with adv_hold=5 (retreat spiral) -> should raise potion_at=65,
    //    slot `titan`, spend 2 talent points in `st_titan_0_0`, and emit `adv=true` to clear adv_hold.
    let mut ledger = DkoLedger::new_character(1_000_003, "knight", "DkoKnight");
    ledger.st["hero"]["lvl"] = json!(3);
    ledger.st["adv"] = json!(true);
    ledger.st["auto"] = json!(true);
    ledger.st["adv_hold"] = json!(5);
    ledger.st["zone"] = json!(1);
    ledger.st["depth"] = json!(1);
    ledger.st["pot_at"] = json!(50);

    let intents = plan_maintenance_intents(&ledger);
    assert!(
        intents
            .iter()
            .any(|v| v["a"] == "potion_at" && v["pct"] == 65),
        "expected potion_at=65 in {intents:?}"
    );
    assert!(
        intents
            .iter()
            .any(|v| v["a"] == "star_slot" && v["idx"] == 0 && v["to"] == "titan"),
        "expected star_slot titan in {intents:?}"
    );
    let skill_count = intents.iter().filter(|v| v["a"] == "skill").count();
    assert_eq!(skill_count, 2, "expected 2 talent points per window in {intents:?}");
    assert!(
        intents
            .iter()
            .any(|v| v["a"] == "skill" && v["id"] == "st_titan_0_0"),
        "expected st_titan_0_0 in {intents:?}"
    );
    assert!(
        intents.iter().any(|v| v["a"] == "adv" && v["on"] == true),
        "expected adv=true breakout to clear adv_hold in {intents:?}"
    );

    // 2. Lv20 Knight with bloodroot herbs, 15 pts in titan, empty slot 1..3 stones, and no ascendancy yet:
    //    should emit potion_up, star_slot(1, conqueror_berserker), sp_titan_0 (free special),
    //    stone_get(k_tremor, slot=1), and asc(ironclad).
    ledger.st["hero"]["lvl"] = json!(20);
    ledger.st["pot_at"] = json!(65);
    ledger.st["pot_tier"] = json!(0);
    ledger.st["mats"]["bloodroot"] = json!(10);
    ledger.st["hero"]["stars"] = json!(["titan", "", "", ""]);
    ledger.st["hero"]["sk"] = json!({
        "st_titan_0_0": 3,
        "st_titan_0_2": 3,
        "st_titan_1_0": 3,
        "st_titan_1_2": 3,
        "st_titan_2_1": 2,
        "st_titan_3_0": 1
    });
    ledger.st["adv_hold"] = json!(0);

    let intents2 = plan_maintenance_intents(&ledger);
    assert!(
        intents2.iter().any(|v| v["a"] == "potion_up"),
        "expected potion_up in {intents2:?}"
    );
    assert!(
        intents2
            .iter()
            .any(|v| v["a"] == "star_slot" && v["idx"] == 1 && v["to"] == "conqueror_berserker"),
        "expected star_slot conqueror_berserker in {intents2:?}"
    );
    assert!(
        intents2
            .iter()
            .any(|v| v["a"] == "skill" && v["id"] == "sp_titan_0"),
        "expected free special sp_titan_0 in {intents2:?}"
    );
    assert!(
        intents2
            .iter()
            .any(|v| v["a"] == "stone_get" && v["id"] == "k_tremor" && v["slot"] == 1),
        "expected stone_get k_tremor slot 1 in {intents2:?}"
    );
    assert!(
        intents2
            .iter()
            .any(|v| v["a"] == "asc" && v["to"] == "ironclad"),
        "expected asc ironclad in {intents2:?}"
    );

    // 3. Once ironclad is active at Lv20, should emit asc_node(as_ironclad_1).
    ledger.st["hero"]["asc"] = json!("ironclad");
    ledger.st["hero"]["an"] = json!([]);
    let intents3 = plan_maintenance_intents(&ledger);
    assert!(
        intents3
            .iter()
            .any(|v| v["a"] == "asc_node" && v["id"] == "as_ironclad_1" && v["on"] == true),
        "expected asc_node as_ironclad_1 in {intents3:?}"
    );
}

#[test]
fn knight_never_equips_off_class_weapons_and_self_heals_mismatched_weapon() {
    use crate::policy::plan_maintenance_intents;

    // 1. Knight holding a starter sword must NEVER equip a higher-wdmg bow/staff/dagger.
    let mut ledger = DkoLedger::new_character(1_000_003, "knight", "DkoWeaponGuard");
    ledger.st["hero"]["lvl"] = json!(6);
    ledger.st["inv"] = json!([
        {
            "id": 901, "slot": "weapon", "wtype": "bow", "ilvl": 6, "rar": 2,
            "stats": { "wdmg": 40, "wspd": 120 }
        },
        {
            "id": 902, "slot": "weapon", "wtype": "staff", "ilvl": 6, "rar": 2,
            "stats": { "wdmg": 45, "wspd": 110 }
        }
    ]);
    let intents = plan_maintenance_intents(&ledger);
    assert!(
        !intents.iter().any(|v| v["a"] == "equip"),
        "Knight must never equip off-class bow/staff: {intents:?}"
    );

    // 2. Knight already stuck with an off-class bow and NO Knight weapon in inv:
    //    must temporarily slot `r_quick` into slot 0 so combat resumes immediately.
    ledger.st["hero"]["equip"]["weapon"] = json!({
        "id": 901, "slot": "weapon", "wtype": "bow", "ilvl": 6, "rar": 2,
        "stats": { "wdmg": 40, "wspd": 120 }
    });
    ledger.st["inv"] = json!([]);
    let intents_heal = plan_maintenance_intents(&ledger);
    assert!(
        intents_heal
            .iter()
            .any(|v| v["a"] == "stone_get" && v["id"] == "r_quick" && v["slot"] == 0),
        "expected emergency r_quick in slot 0 when holding bow with no Knight weapon: {intents_heal:?}"
    );

    // 3. As soon as ANY valid Knight weapon (even lower-wdmg Lv1 sword) enters inv,
    //    Knight immediately equips it to replace the broken bow.
    ledger.st["inv"] = json!([
        {
            "id": 903, "slot": "weapon", "wtype": "sword", "ilvl": 1, "rar": 0,
            "stats": { "wdmg": 8, "wspd": 100 }
        }
    ]);
    let intents_swap = plan_maintenance_intents(&ledger);
    assert!(
        intents_swap
            .iter()
            .any(|v| v["a"] == "equip" && v["id"] == 903),
        "expected immediate equip of valid Knight sword 903 over broken bow: {intents_swap:?}"
    );

    // 4. Once valid sword is equipped and slot 0 was temporarily `r_quick`, restore `k_hew` immediately.
    ledger.st["hero"]["equip"]["weapon"] = json!({
        "id": 903, "slot": "weapon", "wtype": "sword", "ilvl": 1, "rar": 0,
        "stats": { "wdmg": 8, "wspd": 100 }
    });
    ledger.st["hero"]["gems"][0]["g"]["sg"] = json!("r_quick");
    ledger.st["inv"] = json!([]);
    let intents_restore = plan_maintenance_intents(&ledger);
    assert!(
        intents_restore
            .iter()
            .any(|v| v["a"] == "stone_get" && v["id"] == "k_hew" && v["slot"] == 0),
        "expected restore of k_hew into slot 0 after equipping valid Knight weapon: {intents_restore:?}"
    );
}

#[test]
fn proactive_auto_salvage_cleans_clutter_early_while_protecting_upgrades_shiny_and_legendary() {
    use crate::policy::plan_maintenance_intents;

    let mut ledger = DkoLedger::new_character(1_000_003, "knight", "DkoSalvage");
    ledger.st["hero"]["lvl"] = json!(10);
    ledger.st["hero"]["equip"]["weapon"] = json!({
        "id": 1, "slot": "weapon", "wtype": "sword", "ilvl": 10, "rar": 2,
        "stats": { "wdmg": 30, "wspd": 100 }
    });
    ledger.st["hero"]["equip"]["chest"] = json!({
        "id": 2, "slot": "chest", "ilvl": 10, "rar": 2,
        "stats": { "hp": 60, "armor": 25 }
    });
    // Bag only has 6 items (well below 40 cap), yet proactive salvage should clean trash right away!
    ledger.st["inv"] = json!([
        // 101: inferior common chest -> SALVAGE
        { "id": 101, "slot": "chest", "ilvl": 4, "rar": 0, "stats": { "hp": 10 } },
        // 102: off-class Rare bow -> SALVAGE
        { "id": 102, "slot": "weapon", "wtype": "bow", "ilvl": 10, "rar": 2, "stats": { "wdmg": 50, "wspd": 110 } },
        // 103: inferior Rare chest -> SALVAGE
        { "id": 103, "slot": "chest", "ilvl": 8, "rar": 2, "stats": { "hp": 20, "armor": 10 } },
        // 104: strict upgrade sword -> EQUIP, NEVER salvage!
        { "id": 104, "slot": "weapon", "wtype": "sword", "ilvl": 10, "rar": 2, "stats": { "wdmg": 45, "wspd": 110 } },
        // 105: Shiny Rare chest (rar=2) -> SALVAGE (low-rarity shiny is no longer retained)
        { "id": 105, "slot": "chest", "ilvl": 5, "rar": 2, "sh": true, "stats": { "hp": 15 } },
        // 106: Legendary chest (rar=3) -> PROTECT (never salvage!)
        { "id": 106, "slot": "chest", "ilvl": 6, "rar": 3, "stats": { "hp": 15 } },
        // 107: GA Rare chest (rar=2, non-bulk_ok) -> SALVAGE
        { "id": 107, "slot": "chest", "ilvl": 5, "rar": 2, "ga": ["hp"], "stats": { "hp": 12 } }
    ]);

    let intents = plan_maintenance_intents(&ledger);
    assert!(
        intents.iter().any(|v| v["a"] == "equip" && v["id"] == 104),
        "expected upgrade 104 equipped: {intents:?}"
    );
    let salvaged: Vec<i64> = intents
        .iter()
        .filter(|v| v["a"] == "salvage")
        .filter_map(|v| v["id"].as_i64())
        .collect();
    assert!(salvaged.contains(&101), "expected common 101 salvaged: {salvaged:?}");
    assert!(salvaged.contains(&102), "expected off-class rare bow 102 salvaged: {salvaged:?}");
    assert!(salvaged.contains(&103), "expected inferior rare chest 103 salvaged: {salvaged:?}");
    assert!(!salvaged.contains(&104), "must never salvage upgrade 104: {salvaged:?}");
    assert!(salvaged.contains(&105), "expected inferior shiny 105 salvaged: {salvaged:?}");
    assert!(!salvaged.contains(&106), "must never salvage legendary 106: {salvaged:?}");
    assert!(salvaged.contains(&107), "expected inferior GA rare 107 salvaged: {salvaged:?}");
}

#[test]
fn adaptive_stage_farming_picks_d7_d4_loop_and_retreats_on_death() {
    use crate::policy::{plan_maintenance_intents_with_tracker, StageFarmTracker};

    let mut tracker = StageFarmTracker::default();
    let mut ledger = DkoLedger::new_character(1_000_003, "knight", "DkoFarmLoop");
    ledger.st["hero"]["lvl"] = json!(15);
    ledger.st["auto"] = json!(true);
    ledger.st["adv"] = json!(true);
    ledger.st["unlocked"] = json!([7, 7, 1, 0, 0, 0, 0, 0, 0, 0]);
    ledger.st["rec"] = json!({
        "d0:2-4": [3, 520],
        "d0:2-6": [2, 460],
        "d0:2-7": [2, 480]
    });

    // 1. Lv15 hero currently in sparse Z3-D1 (Lv20-21) with 2 keys -> frontier lv1=21 > 15+4,
    //    must disable `adv` and immediately goto Z2-D7 (peak XP + 3% Charm + 5% PetStone).
    ledger.st["zone"] = json!(3);
    ledger.st["depth"] = json!(1);
    ledger.st["wave"] = json!(0);
    ledger.st["keys"] = json!([2, 0, 0]);
    let intents_d7 = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        intents_d7.iter().any(|v| v["a"] == "adv" && v["on"] == false),
        "expected adv=false when farming Z2-D7: {intents_d7:?}"
    );
    assert!(
        intents_d7
            .iter()
            .any(|v| v["a"] == "goto" && v["zone"] == 2 && v["depth"] == 7 && v["diff"] == 0),
        "expected goto Z2-D7 with keys available: {intents_d7:?}"
    );

    // 2a. Mid-run inside paid Z2-D7 (key already deducted on entry -> keys=0, phase="fight" or "travel"):
    //     must NEVER yank the hero back to Z2-D4 and waste the paid boss key!
    ledger.st["zone"] = json!(2);
    ledger.st["depth"] = json!(7);
    ledger.st["wave"] = json!(0);
    ledger.st["phase"] = json!("travel");
    ledger.st["adv"] = json!(false);
    ledger.st["keys"] = json!([0, 0, 0]);
    let intents_mid_d7_travel = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        !intents_mid_d7_travel.iter().any(|v| v["a"] == "goto"),
        "must not abort paid Z2-D7 run during travel/wave=0 when keys=0: {intents_mid_d7_travel:?}"
    );
    ledger.st["phase"] = json!("fight");
    ledger.st["wave"] = json!(6);
    let intents_mid_d7_fight = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        !intents_mid_d7_fight.iter().any(|v| v["a"] == "goto"),
        "must not abort paid Z2-D7 run mid-fight when keys=0: {intents_mid_d7_fight:?}"
    );

    // 2b. Mid-run inside unbeaten frontier Z1-D7 (Lv17 hero pushing to unlock Z2, keys=0 after entry):
    //     must stay in Z1-D7 with adv=true so clearing Z1-D7 unlocks Z2-D1!
    let mut frontier_ledger = DkoLedger::new_character(1_000_003, "knight", "DkoFrontierD7");
    frontier_ledger.st["hero"]["lvl"] = json!(17);
    frontier_ledger.st["unlocked"] = json!([7, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    frontier_ledger.st["zone"] = json!(1);
    frontier_ledger.st["depth"] = json!(7);
    frontier_ledger.st["wave"] = json!(1);
    frontier_ledger.st["phase"] = json!("fight");
    frontier_ledger.st["adv"] = json!(true);
    frontier_ledger.st["keys"] = json!([0, 0, 0]);
    let mut t_front = StageFarmTracker::default();
    let intents_front_d7 = plan_maintenance_intents_with_tracker(&frontier_ledger, &mut t_front);
    assert!(
        !intents_front_d7.iter().any(|v| v["a"] == "goto"),
        "must NEVER yank hero out of unbeaten frontier Z1-D7 mid-run: {intents_front_d7:?}"
    );
    assert!(
        !intents_front_d7.iter().any(|v| v["a"] == "adv" && v["on"] == false),
        "must keep adv=true while clearing frontier Z1-D7: {intents_front_d7:?}"
    );

    // 2c. Keys depleted to 0 AFTER finishing Z2-D7 (phase="done" / "nokey") ->
    //     now key_blocked() is true, so immediately pivot to Z2-D4 (Mini-Boss) to restock keys.
    ledger.st["phase"] = json!("done");
    let intents_d4 = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        intents_d4
            .iter()
            .any(|v| v["a"] == "goto" && v["zone"] == 2 && v["depth"] == 4 && v["diff"] == 0),
        "expected goto Z2-D4 to restock keys once Z2-D7 is done with 0 keys: {intents_d4:?}"
    );
    ledger.st["phase"] = json!("travel");

    // 3. Over-leveled Lv16 hero stuck in Z3-D4 (Lv25, +9 levels!) mid-wave (wave=6) ->
    //    must immediately retreat to Z2-D7 without waiting to die!
    ledger.st["hero"]["lvl"] = json!(16);
    ledger.st["unlocked"] = json!([7, 7, 4, 0, 0, 0, 0, 0, 0, 0]);
    ledger.st["zone"] = json!(3);
    ledger.st["depth"] = json!(4);
    ledger.st["wave"] = json!(6);
    ledger.st["keys"] = json!([3, 0, 0]);
    let intents_retreat = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        intents_retreat
            .iter()
            .any(|v| v["a"] == "goto" && v["zone"] == 2 && v["depth"] == 7),
        "expected immediate mid-wave retreat from over-leveled Z3-D4 to Z2-D7: {intents_retreat:?}"
    );

    // 4. Single death while pushing Z3-D1 at Lv17 -> immediately marks Z3-D1 blocked until Lv18
    //    and falls back to Z2-D7; leveling to Lv18 unblocks pushing Z3-D1 again.
    let mut t2 = StageFarmTracker::default();
    ledger.st["hero"]["lvl"] = json!(17);
    ledger.st["unlocked"] = json!([7, 7, 1, 0, 0, 0, 0, 0, 0, 0]);
    ledger.st["zone"] = json!(3);
    ledger.st["depth"] = json!(1);
    ledger.st["wave"] = json!(4);
    ledger.st["stats"]["deaths"] = json!(10);
    let _ = plan_maintenance_intents_with_tracker(&ledger, &mut t2); // baseline prev_deaths=10
    ledger.st["stats"]["deaths"] = json!(11); // died once on Z3-D1!
    let intents_died = plan_maintenance_intents_with_tracker(&ledger, &mut t2);
    assert!(
        intents_died
            .iter()
            .any(|v| v["a"] == "goto" && v["zone"] == 2 && v["depth"] == 7),
        "expected immediate backoff to Z2-D7 after 1 death on Z3-D1: {intents_died:?}"
    );
    // Leveling up to Lv18 unblocks Z3-D1 frontier push.
    ledger.st["hero"]["lvl"] = json!(18);
    ledger.st["zone"] = json!(2);
    ledger.st["depth"] = json!(7);
    ledger.st["wave"] = json!(0);
    let intents_unblocked = plan_maintenance_intents_with_tracker(&ledger, &mut t2);
    assert!(
        intents_unblocked
            .iter()
            .any(|v| v["a"] == "goto" && v["zone"] == 3 && v["depth"] == 1),
        "expected Lv18 level-up to unblock pushing Z3-D1: {intents_unblocked:?}"
    );
}

#[test]
fn free_elixir_brew_respects_potion_upgrade_herb_reserve_and_death_guard() {
    use crate::policy::{plan_maintenance_intents_with_tracker, StageFarmTracker};

    let mut tracker = StageFarmTracker::default();
    let mut ledger = DkoLedger::new_character(1_000_003, "knight", "DkoElixir");
    ledger.st["hero"]["lvl"] = json!(12);
    ledger.st["pot_at"] = json!(65);
    ledger.st["pot_tier"] = json!(1); // next tier (tier 2 @ Lv15) reserves 12 bloodroot
    ledger.st["zone"] = json!(2);
    ledger.st["depth"] = json!(1);
    ledger.st["phase"] = json!("fight");
    ledger.st["elixir"] = json!({});

    // 1. Only 18 bloodroot: 12 reserved for potion tier 2 -> only 6 spare (< 10 needed for insight) -> NO brew.
    ledger.st["mats"]["bloodroot"] = json!(18);
    let intents_short = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        !intents_short.iter().any(|v| v["a"] == "brew"),
        "must not spend bloodroot reserved for next potion tier: {intents_short:?}"
    );

    // 2. 75 bloodroot: 75 - 12 = 63 spare (>= 60 for 8h dur=2 insight) -> brews 8h insight!
    ledger.st["mats"]["bloodroot"] = json!(75);
    let intents_brew = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        intents_brew
            .iter()
            .any(|v| v["a"] == "brew" && v["id"] == "insight" && v["dur"] == 2),
        "expected 8h insight elixir brew when spare herbs >= 60: {intents_brew:?}"
    );

    // 3. Dead phase -> must NEVER brew (death wipes active elixir immediately).
    ledger.st["phase"] = json!("dead");
    let intents_dead = plan_maintenance_intents_with_tracker(&ledger, &mut tracker);
    assert!(
        !intents_dead.iter().any(|v| v["a"] == "brew"),
        "must not brew while dead: {intents_dead:?}"
    );
}

#[tokio::test]
async fn char_create_bad_char_clears_token_reauths_and_selects_existing_slot() {
    let (core_url, _core_st) = spawn_core_mock().await;
    let dko_st = Arc::new(DkoMockState::default());

    let dko_router = Router::new()
        .route(
            "/auth/session",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                let n = s.auth_hits.fetch_add(1, Ordering::SeqCst) + 1;
                // 1st auth returns stale empty roster; 2nd auth (after bad_char reauth) reveals slot 0!
                let chars = if n == 1 {
                    json!([null, null, null, null, null, null, null])
                } else {
                    json!([{ "slot": 0, "cls": "knight", "lvl": 1, "name": "RecoveredK" }, null, null, null, null, null, null])
                };
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": format!("tok_rec_{n}"),
                        "steam_id": "76561198000010099",
                        "chars": chars,
                        "market": false,
                        "trade": false,
                        "terms": DEFAULT_TERMS_VER,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": {},
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/char/create",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.create_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "bad_char" })),
                )
            }),
        )
        .route(
            "/char/select",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.select_hits.fetch_add(1, Ordering::SeqCst);
                let l = DkoLedger::new_character(1_000_099, "knight", "RecoveredK");
                (
                    StatusCode::OK,
                    Json(json!({
                        "slot": 0,
                        "state": l.st,
                        "seq": 0,
                        "now": 1_700_000_000,
                        "seeds": { "0": 12345, "1": 67890 }
                    })),
                )
            }),
        )
        .route(
            "/sync",
            post(|State(s): State<Arc<DkoMockState>>| async move {
                s.sync_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({ "acks": [{ "seq": 0, "ok": true }] })))
            }),
        )
        .with_state(Arc::clone(&dko_st));
    let dko_url = spawn_router(dko_router).await;

    let data_dir = temp_test_dir("bad-char-recover");
    let ipc = CoreIpcClient::new(&core_url, "worker-dko-test", "tok", "dko", APP_ID_DKO).unwrap();
    let snaps = Arc::new(RwLock::new(BTreeMap::<String, DkoAccountSnap>::new()));
    let prices = Arc::new(RwLock::new(CachedPriceSnapshot::default()));
    let pending: PendingTicketReleases = Arc::new(StdMutex::new(VecDeque::new()));
    let (_tx, rx) = watch::channel(false);

    let mut opts = base_runner_opts(dko_url, data_dir.clone());
    opts.enable_live_gameplay = true;
    opts.allow_char_create = true;
    opts.max_cycles = Some(4);

    run_dko_account(
        ipc,
        test_account("76561198000010099"),
        opts,
        prices,
        Arc::clone(&snaps),
        pending,
        rx,
    )
    .await;

    assert_eq!(dko_st.create_hits.load(Ordering::SeqCst), 1, "should hit bad_char once");
    assert!(dko_st.auth_hits.load(Ordering::SeqCst) >= 2, "must re-authenticate after bad_char");
    assert!(dko_st.select_hits.load(Ordering::SeqCst) >= 1, "must select recovered slot 0");
    let snap = snaps.read().unwrap().get("76561198000010099").unwrap().clone();
    assert_eq!(snap.char_slot, Some(0));
    assert_eq!(snap.hero_name, "RecoveredK");
    assert!(snap.last_error.is_none(), "error must clear after recovery: {:?}", snap.last_error);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn bag_and_stash_hygiene_stashes_valuables_opens_small_pouches_and_clears_full_bag() {
    use crate::policy::{plan_maintenance_intents_with_prices, StageFarmTracker};

    let mut ledger = DkoLedger::new_character(1_000_099, "knight", "DkoStash");
    ledger.st["hero"]["lvl"] = json!(50);
    // Fill all unlocked charm slots so surplus rar=2 blue charms can be sold cleanly.
    let open_bless = ledger.bless_slots();
    let mut equipped_bless = Vec::new();
    for i in 0..open_bless {
        equipped_bless.push(json!({ "id": 10 + i, "slot": "bless", "bl": format!("eq_{i}"), "rar": 2 }));
    }
    ledger.st["hero"]["bless"] = Value::Array(equipped_bless);

    // Build a price snapshot: Mirrorplate Sigil = 3c (<10c), Burning Faith Sigil = 250c (>=10c).
    let now_ms = crate::telemetry::now_utc_ms_u64();
    let mut prices = BTreeMap::new();
    prices.insert("Mirrorplate Sigil".into(), 3);
    prices.insert("Burning Faith Sigil".into(), 250);
    let snap = CachedPriceSnapshot {
        response: Some(platform_ipc::PriceSnapshotResponse {
            app_id: 5_639_130,
            currency_code: 1,
            updated_at_ms: now_ms,
            prices,
            ..Default::default()
        }),
        fetched_at_ms: now_ms,
    };

    // Phase 1: Empty 40-slot stash + busy inv (28 items -> free < 20 triggers stashing!):
    // - 201: low-tier gold pouch (rar=3) -> pouch_open
    // - 202: high-tier pouch (rar=4) -> stash (NEVER opened!)
    // - 203: surplus blue charm (rar=2) -> sell
    // - 204: legendary charm (rar=3) -> stash (NEVER sold!)
    // - 205: support stone (sp_el_wisps_pack) -> stash (Tier 4 priority!)
    // - 206: KON item -> stash (Tier 3)
    // - 207: Mythic sigil (rar=4) -> stash (Tier 4)
    // - 210..230: 21x common Legendary sigils (to push inv past 20/40 stash trigger)
    let mut inv1 = vec![
        json!({ "id": 201, "slot": "pouch", "pouch": "gold_25k", "rar": 3, "lock": false }),
        json!({ "id": 202, "slot": "pouch", "pouch": "gold_1m", "rar": 4, "lock": false }),
        json!({ "id": 203, "slot": "bless", "bl": "kindling", "rar": 2, "lock": false }),
        json!({ "id": 204, "slot": "bless", "bl": "colossus", "rar": 3, "lock": false }),
        json!({ "id": 205, "slot": "stone", "sg": "sp_el_wisps_pack", "rar": 3, "gl": 1, "gq": 0, "gx": 0, "lock": false }),
        json!({ "id": 206, "slot": "helm", "kon": "twin_fates", "rar": 3, "lock": false }),
        json!({ "id": 207, "slot": "sigil", "sig": "myth_sig", "rar": 4, "lock": false }),
    ];
    for i in 0..21 {
        inv1.push(json!({ "id": 210 + i, "slot": "sigil", "sig": "mirrorplate", "rar": 3, "lock": false }));
    }
    ledger.st["inv"] = Value::Array(inv1);
    let mut tracker = StageFarmTracker::default();
    let intents = plan_maintenance_intents_with_prices(&ledger, &mut tracker, Some(&snap), 10, 1);

    assert!(intents.iter().any(|v| v["a"] == "pouch_open" && v["id"] == 201), "expected small pouch opened: {intents:?}");
    assert!(!intents.iter().any(|v| v["a"] == "pouch_open" && v["id"] == 202), "must never open rar>=4 pouch: {intents:?}");
    assert!(intents.iter().any(|v| v["a"] == "sell" && v["id"] == 203), "expected surplus blue charm sold: {intents:?}");
    assert!(!intents.iter().any(|v| v["a"] == "sell" && v["id"] == 204), "must never sell rar>=3 charm: {intents:?}");
    for valuable_id in [202, 204, 205, 206, 207] {
        assert!(
            intents.iter().any(|v| v["a"] == "stash" && v["id"] == valuable_id),
            "expected valuable item {valuable_id} stashed: {intents:?}"
        );
    }
    // Apply hygiene intents through DkoLedger and verify zero errors & stash populated!
    for it in intents.iter().filter(|v| matches!(v["a"].as_str(), Some("pouch_open" | "sell" | "stash"))) {
        let err = ledger.apply_intent(it);
        assert!(err.is_empty(), "intent {it:?} failed with {err}");
    }
    assert!(ledger.stash_gear_len() >= 5, "expected at least 5 valuables stashed, got {}", ledger.stash_gear_len());
    assert!(ledger.st["inv"].as_array().unwrap().len() <= 21);

    // Phase 2: Full stash (40/40) + full inv (40/40) of sigils:
    // - 301: Burning Faith Sigil (rar=3, priced 250c >= 10c) -> PROTECTED (never sold!)
    // - 302: Mythic Sigil (rar=4) -> PROTECTED (never sold!)
    // - 400..437: 38x Mirrorplate Sigil (rar=3, priced 3c < 10c) -> fallback sells 3c sigils to free space!
    let mut full_stash = Vec::new();
    for i in 0..40 {
        full_stash.push(json!({ "id": 5000 + i, "slot": "helm", "kon": "twin_fates", "rar": 3 }));
    }
    ledger.st["stash"] = Value::Array(full_stash);
    let mut full_inv = vec![
        json!({ "id": 301, "slot": "sigil", "sig": "burning_faith", "rar": 3, "lock": false }),
        json!({ "id": 302, "slot": "sigil", "sig": "myth_sig", "rar": 4, "lock": false }),
    ];
    for i in 0..38 {
        full_inv.push(json!({ "id": 400 + i, "slot": "sigil", "sig": "mirrorplate", "rar": 3, "lock": false }));
    }
    ledger.st["inv"] = Value::Array(full_inv);

    let intents2 = plan_maintenance_intents_with_prices(&ledger, &mut tracker, Some(&snap), 10, 1);
    let sold_ids: Vec<i64> = intents2
        .iter()
        .filter(|v| v["a"] == "sell")
        .filter_map(|v| v["id"].as_i64())
        .collect();
    assert!(!sold_ids.is_empty(), "expected 3c sigils sold when bag & stash are full: {intents2:?}");
    assert!(!sold_ids.contains(&301), "must never sell >=10c Burning Faith Sigil: {sold_ids:?}");
    assert!(!sold_ids.contains(&302), "must never sell rar=4 Mythic Sigil: {sold_ids:?}");
    assert!(sold_ids.iter().all(|&id| (400..438).contains(&id)), "only 3c sigils may be sold: {sold_ids:?}");
}

#[test]
fn sync_timeout_halves_chunk_and_http_pool_reset_preserves_bearer_token() {
    use crate::runner::{should_halve_sync_chunk_on_error, TransportGuard};
    use dko_backend::{DkoBackendClient, DkoBackendConfig, DkoBackendError};

    let err_413 = DkoBackendError::ServerRejected {
        endpoint: "/sync",
        status: 413,
        code: "too_large".into(),
        detail: "payload too large".into(),
    };
    assert!(should_halve_sync_chunk_on_error(&err_413));

    let err_timeout = DkoBackendError::Transport {
        endpoint: "/sync",
        detail: "send_timeout: operation timed out".into(),
    };
    assert!(should_halve_sync_chunk_on_error(&err_timeout));

    let err_connect = DkoBackendError::Transport {
        endpoint: "/sync",
        detail: "send_connect: connection reset".into(),
    };
    assert!(!should_halve_sync_chunk_on_error(&err_connect));

    // 3 consecutive send_timeouts trigger client refresh WITHOUT reporting/migrating shared proxy pool.
    let mut guard = TransportGuard::default();
    let (rep1, ref1, _) = guard.record_transport_failure("send_timeout: operation timed out", 100);
    let (rep2, ref2, _) = guard.record_transport_failure("send_timeout: operation timed out", 130);
    let (rep3, ref3, _) = guard.record_transport_failure("send_timeout: operation timed out", 160);
    assert!(!rep1 && !rep2 && !rep3);
    assert!(!ref1 && !ref2 && ref3);

    // reset_http_pool rebuilds reqwest::Client while keeping Bearer token intact.
    let cfg = DkoBackendConfig {
        server_base_url: "http://127.0.0.1:19999".into(),
        allow_loopback: true,
        ..DkoBackendConfig::default()
    };
    let mut client = DkoBackendClient::new(cfg).expect("init loopback client");
    client.set_token("tok-preserve-123");
    assert!(client.has_token());
    client.reset_http_pool().expect("reset http pool");
    assert!(client.has_token());
}
