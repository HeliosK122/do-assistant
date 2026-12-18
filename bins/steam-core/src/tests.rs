use crate::state::{CoreState, TempFileGuard, WorkerCap};
use crate::{build_admin_router, build_ipc_router};
use a3_win::layout::canonical_location;
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request as HttpRequest, StatusCode};
use axum::response::Response;
use axum::Router;
use platform_broker::SharedSteamBroker;
use platform_gate::SteamCommunityGate;
use platform_ipc::{
    PriceSnapshotResponse, ProxyLeaseResponse, APP_ID_A3, APP_ID_TBH, IDENTITY_A3, IDENTITY_TBH,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, RwLock};
use tower_service::Service;

fn make_test_state(enable_live: bool) -> Arc<CoreState> {
    let tmp_pub = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(".private/tmp/core_unit_pub");
    let _ = std::fs::create_dir_all(&tmp_pub);
    std::fs::write(
        tmp_pub.join("index.html"),
        "<meta name=\"control-token\" content=\"__TOKEN__\">",
    )
    .unwrap();
    std::fs::write(tmp_pub.join("ok.js"), "console.log('ok');").unwrap();

    Arc::new(CoreState {
        port: 18775,
        ipc_port: 19999,
        enable_live_session: enable_live,
        enable_live_gameplay: false,
        enable_live_market: false,
        allow_host_tun: false,
        allow_free_license_claim: false,
        synthetic_gate_mode: !enable_live,
        price_currency: 1,
        control_token: "plat-ctrl-secret-1234567890".into(),
        public_dir_canon: canonical_location(&tmp_pub).unwrap(),
        plugins_dir: tmp_pub.join("plugins"),
        stage_dir: tmp_pub.join("staged"),
        plugin_runtime_root: tmp_pub.join("plugin-runtime"),
        data_dir: None,
        lease_ttl_ms: 10_000,
        next_instance_seq: AtomicU64::new(0),
        broker: SharedSteamBroker::synthetic(),
        _bindings_guard: TempFileGuard(None),
        _admin_session_guard: TempFileGuard(None),
        gate: Arc::new(SteamCommunityGate::new(0, 0)),
        panel: None,
        accounts: RwLock::new(CoreState::seed_demo_accounts(6)),
        private_creds: RwLock::new(BTreeMap::new()),
        plugin_subsets: RwLock::new(BTreeMap::new()),
        subsets_io_lock: Mutex::new(()),
        runtime_secrets_lock: Mutex::new(()),
        cm_connect_locks: Mutex::new(BTreeMap::new()),
        cm_bridges: tokio::sync::Mutex::new(BTreeMap::new()),
        active_cm_routes: RwLock::new(BTreeMap::new()),
        desired_presence: RwLock::new(BTreeMap::new()),
        ticket_revisions: Mutex::new(BTreeMap::new()),
        worker_bridges: tokio::sync::Mutex::new(crate::state::WorkerBridgePool::default()),
        worker_tokens: RwLock::new(BTreeMap::new()),
        workers: RwLock::new(BTreeMap::new()),
        worker_liveness: RwLock::new(BTreeMap::new()),
        panel_sync_lock: Mutex::new(()),
        active_worker_code: RwLock::new("a3".into()),
        managed_plugins: Mutex::new(BTreeMap::new()),
        plugin_locks: Mutex::new(BTreeMap::new()),
        manifest_cache: Mutex::new(BTreeMap::new()),
        price_snapshot: RwLock::new(None),
        proxy_leases: RwLock::new(BTreeMap::new()),
        dko_oracle: crate::dko_oracle::DkoSimOracle::new(
            crate::dko_oracle::DkoSimOracleConfig::discover(std::path::Path::new("plugins")),
        ),
        dko_trade_orders: Mutex::new(Vec::new()),
        dko_runtime_dir: Mutex::new(None),
        standalone_game: None,
    })
}

async fn call_app(app: &mut Router, req: HttpRequest<Body>) -> Response {
    app.call(req).await.unwrap()
}

#[tokio::test]
async fn admin_blocks_dns_rebinding_unauth_reads_csrf_and_never_sets_cross_port_cookie() {
    let state = make_test_state(false);
    let mut app = build_admin_router(Arc::clone(&state));

    // 1. DNS rebinding Host header -> 403
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/")
            .header(header::HOST, "evil.attacker.com:18775")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 2. Direct loopback GET / -> 200 with token injected, NO Set-Cookie, no-referrer, frame-ancestors none
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/")
            .header(header::HOST, "127.0.0.1:18775")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(r.headers().get(header::SET_COOKIE).is_none());
    assert_eq!(
        r.headers().get(header::REFERRER_POLICY).unwrap(),
        "no-referrer"
    );
    assert_eq!(r.headers().get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
    let index_html = String::from_utf8(
        to_bytes(r.into_body(), 64 * 1024).await.unwrap().to_vec(),
    )
    .unwrap();
    assert!(index_html.contains("plat-ctrl-secret-1234567890"));

    // 2b. Top-level cross-site navigation to GET / allowed, but iframe & cross-site /api/* blocked
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/")
            .header(header::HOST, "127.0.0.1:18775")
            .header("sec-fetch-site", "cross-site")
            .header("sec-fetch-mode", "navigate")
            .header("sec-fetch-dest", "document")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/")
            .header(header::HOST, "127.0.0.1:18775")
            .header("sec-fetch-site", "cross-site")
            .header("sec-fetch-mode", "navigate")
            .header("sec-fetch-dest", "iframe")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/accounts")
            .header(header::HOST, "127.0.0.1:18775")
            .header("sec-fetch-site", "cross-site")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 3. Unauthenticated GET /api/accounts -> 401
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/accounts")
            .header(header::HOST, "127.0.0.1:18775")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // 5. Authenticated GET /api/accounts with x-control-token -> 200
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/accounts")
            .header(header::HOST, "127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    // 6. POST with cross-origin Origin -> 403
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/api/hub/active-worker")
            .header(header::HOST, "127.0.0.1:18775")
            .header(header::ORIGIN, "http://evil.com")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"gameCode":"a3"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 7. Static drive-relative path & ADS rejected -> 400
    for bad in ["/C:evil.txt", "/ok.js:ads", "/CON"] {
        let r = call_app(
            &mut app,
            HttpRequest::builder()
                .uri(bad)
                .header(header::HOST, "127.0.0.1:18775")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            r.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad}"
        );
    }
}

#[tokio::test]
async fn worker_ipc_enforces_account_subset_readonly_capabilities_and_live_sweep_block() {
    let state = make_test_state(true);
    state.worker_tokens.write().unwrap().insert(
        "worker-tbh-probe-g1".into(),
        WorkerCap {
            token: "tok-ro".into(),
            game_code: "tbh-probe".into(),
            app_id: APP_ID_TBH,
            identity: IDENTITY_TBH.into(),
            market_app_id: None,
            readonly_probe: true,
        },
    );
    state.worker_tokens.write().unwrap().insert(
        "worker-a3-g2".into(),
        WorkerCap {
            token: "tok-a3".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: None,
            readonly_probe: false,
        },
    );
    let mut sub = BTreeSet::new();
    sub.insert("76561198000000001".to_string());
    state
        .plugin_subsets
        .write()
        .unwrap()
        .insert("tbh-probe".into(), sub);

    let mut ipc = build_ipc_router(Arc::clone(&state));
    let mut admin = build_admin_router(Arc::clone(&state));

    // 1. Out-of-subset account rejected with 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/acquire-presence")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-ro")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-tbh-probe-g1","steamId":"76561198000000002","appId":3678970,"identity":"nugemstudio-tbh"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 2. Readonly probe attempting ensureFreeLicense=true -> 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-ro")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-tbh-probe-g1","steamId":"76561198000000001","appId":3678970,"identity":"nugemstudio-tbh","ensureFreeLicense":true}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 3. Readonly probe attempting report-429 -> 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/gate/report-429")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-ro")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-tbh-probe-g1","steamId":"76561198000000001","retryAfterSecs":60,"reason":"poison"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 4. Worker without market_app_id capability attempting market/enqueue -> 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/enqueue")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-a3-g2","steamId":"76561198000000001","appId":5045040,"assetId":"a1","marketHashName":"Pet","targetPriceMinor":11,"currency":1}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 5. Synthetic 2FA sweep blocked fail-closed in live mode -> 403
    let r = call_app(
        &mut admin,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/api/hub/gate/coalesce-sweep")
            .header(header::HOST, "127.0.0.1:18775")
            .header(header::ORIGIN, "http://127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 6. Corrupted plugin-subsets.json MUST fail-closed (never silently widen scope!)
    let bad_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(".private/tmp/bad_subset_test");
    let _ = std::fs::remove_dir_all(&bad_dir);
    std::fs::create_dir_all(&bad_dir).unwrap();
    std::fs::write(bad_dir.join("plugin-subsets.json"), b"{not valid json").unwrap();
    assert!(CoreState::load_persisted_subsets(&bad_dir).is_err());
    let _ = std::fs::remove_dir_all(&bad_dir);
}

#[tokio::test]
async fn worker_ipc_price_snapshot_and_proxy_lease_enforce_auth_scope_and_return_data() {
    let state = make_test_state(false);
    state.worker_tokens.write().unwrap().insert(
        "worker-a3-g1".into(),
        WorkerCap {
            token: "tok-a3".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    let mut sub = BTreeSet::new();
    sub.insert("76561198000000001".to_string());
    state.plugin_subsets.write().unwrap().insert("a3".into(), sub);

    let mut ipc = build_ipc_router(Arc::clone(&state));

    // 1. Missing/invalid token rejected on both new endpoints -> 403
    for (uri, body) in [
        (
            "/internal/market/price-snapshot",
            r#"{"workerId":"worker-a3-g1","appId":5045040}"#,
        ),
        (
            "/internal/proxy/lease",
            r#"{"workerId":"worker-a3-g1","steamId":"76561198000000001"}"#,
        ),
    ] {
        let r = call_app(
            &mut ipc,
            HttpRequest::builder()
                .method(Method::POST)
                .uri(uri)
                .header(header::HOST, "127.0.0.1:19999")
                .header("x-hub-worker-token", "wrong-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN, "expected 403 for {uri}");
    }

    // 2. Cross-appId rejected on price-snapshot -> 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/price-snapshot")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"workerId":"worker-a3-g1","appId":3678970}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 3. Out-of-subset account rejected on proxy/lease -> 403
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/proxy/lease")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-a3-g1","steamId":"76561198000000002"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // 4. Valid price-snapshot returns empty fallback before cache load, then populated snapshot
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/price-snapshot")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"workerId":"worker-a3-g1","appId":5045040}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let empty_snap: PriceSnapshotResponse =
        serde_json::from_slice(&to_bytes(r.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert!(empty_snap.prices.is_empty());

    let mut prices = BTreeMap::new();
    prices.insert("Common Egg".into(), 11);
    *state.price_snapshot.write().unwrap() = Some(PriceSnapshotResponse {
        app_id: APP_ID_A3,
        currency_code: 23,
        updated_at_ms: 1_700_000_001_000,
        export_threshold_minor: 9,
        dynamic_anchor_item: Some("Anchor Box".into()),
        prices,
        thin_market_keys: vec!["Thin Rare".into()],
        raw_price_catalog_json: Some("{\"items\":1}".into()),
        strategy_overrides: None,
    });
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/price-snapshot")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"workerId":"worker-a3-g1","appId":5045040}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let loaded_snap: PriceSnapshotResponse =
        serde_json::from_slice(&to_bytes(r.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(loaded_snap.currency_code, 23);
    assert_eq!(loaded_snap.export_threshold_minor, 9);
    assert_eq!(loaded_snap.prices.get("Common Egg"), Some(&11));

    // 5. Valid proxy/lease falls back to AssignedAccountInfo, then honors dynamic proxy_leases override
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/proxy/lease")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-a3-g1","steamId":"76561198000000001"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let fallback_lease: ProxyLeaseResponse =
        serde_json::from_slice(&to_bytes(r.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(fallback_lease.steam_id, "76561198000000001");
    assert_eq!(fallback_lease.local_proxy_port, Some(49100));
    assert!(fallback_lease.healthy);

    state.proxy_leases.write().unwrap().insert(
        "76561198000000001".into(),
        ProxyLeaseResponse {
            steam_id: "76561198000000001".into(),
            local_proxy_port: Some(50211),
            proxy_username: None,
            proxy_password: None,
            proxy_label: "JP-Dynamic-07".into(),
            exit_ip: "203.0.113.77".into(),
            healthy: true,
        },
    );
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/proxy/lease")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-a3-g1","steamId":"76561198000000001"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let dyn_lease: ProxyLeaseResponse =
        serde_json::from_slice(&to_bytes(r.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(dyn_lease.local_proxy_port, Some(50211));
    assert_eq!(dyn_lease.proxy_label, "JP-Dynamic-07");
    assert_eq!(dyn_lease.exit_ip, "203.0.113.77");
}

#[tokio::test]
async fn merged_web_panel_enforces_control_token_and_serves_both_hub_and_legacy_tbh_apis() {
    let tmp_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(".private/tmp/core_merged_panel_test");
    let _ = std::fs::remove_dir_all(&tmp_root);
    let panel = platform_market::WebPanelState::new(
        tmp_root.clone(),
        platform_market::ServeOptions {
            enable_pool_runtime: false,
            enable_live_market: false,
            enable_auto_list_market: false,
            enable_proxy_self_heal: false,
            enable_steam_gift: false,
            clash_config: None,
            price_refresh: None,
            only_steam_ids: None,
        },
    )
    .expect("init WebPanelState");

    let mut state = Arc::try_unwrap(make_test_state(false)).ok().unwrap();
    state.panel = Some(Arc::clone(&panel));
    let state = Arc::new(state);
    let mut app = build_admin_router(Arc::clone(&state));

    // 1. Anonymous GET to merged legacy TBH /api/state MUST fail-closed with 401
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/state")
            .header(header::HOST, "127.0.0.1:18775")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // 2. Authenticated GET to merged legacy /api/state returns 200 JSON
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/state")
            .header(header::HOST, "127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    // 3. Authenticated GET to /api/hub/overview takes precedence over /api/*rest wildcard
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .uri("/api/hub/overview")
            .header(header::HOST, "127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(r.into_body(), 128 * 1024).await.unwrap()).unwrap();
    assert_eq!(body.get("ok").and_then(|v| v.as_bool()), Some(true));

    // 4. DELETE without Origin MUST be blocked with 403 even with valid control token
    let r = call_app(
        &mut app,
        HttpRequest::builder()
            .method(Method::DELETE)
            .uri("/api/accounts/m-test")
            .header(header::HOST, "127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    panel.shutdown().await;
    let _ = std::fs::remove_dir_all(&tmp_root);
}

#[tokio::test]
async fn durable_presence_recovery_reacquires_after_disconnect_and_respects_revocation() {
    let state = make_test_state(false);
    state.worker_tokens.write().unwrap().insert(
        "worker-a3-g1".into(),
        WorkerCap {
            token: "tok-a3".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    let mut ipc = build_ipc_router(Arc::clone(&state));

    // 1. Worker acquires presence -> stored in CoreState::desired_presence AND broker session.
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/acquire-presence")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "workerId": "worker-a3-g1",
                    "steamId": "76561198000000001",
                    "appId": APP_ID_A3,
                    "identity": IDENTITY_A3,
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(
        state
            .desired_presence
            .read()
            .unwrap()
            .get("76561198000000001")
            .is_some_and(|m| m.contains_key(&("worker-a3-g1".into(), APP_ID_A3)))
    );

    // 2. Simulate physical CM session dropping active AppId without worker releasing its lease.
    state
        .broker
        .release_game("worker-a3-g1", "76561198000000001", APP_ID_A3, 0)
        .await
        .unwrap();
    let dropped_sess = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == "76561198000000001")
        .unwrap();
    assert!(dropped_sess.active_app_ids.is_empty());

    // 3. Recovery supervisor restores CM presence without forcing worker re-login.
    let sem = Arc::new(tokio::sync::Semaphore::new(6));
    let backoff = Arc::new(Mutex::new(BTreeMap::new()));
    let restored = state
        .recover_disconnected_presence_once(&sem, &backoff)
        .await;
    assert_eq!(restored, 1);
    let recovered_sess = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == "76561198000000001")
        .unwrap();
    assert_eq!(recovered_sess.active_app_ids, vec![APP_ID_A3]);

    // 4. After worker self-releases, desired_presence is cleared and recovery MUST NOT resurrect it.
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/release-client")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-a3")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"workerId":"worker-a3-g1"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(state.desired_presence.read().unwrap().is_empty());
    let restored_after = state
        .recover_disconnected_presence_once(&sem, &backoff)
        .await;
    assert_eq!(restored_after, 0);
}

#[tokio::test]
async fn concurrent_cross_game_plugin_subsets_updates_preserve_both_games_on_disk() {
    let dir = std::env::temp_dir().join(format!(
        "core_subsets_concurrent_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut raw_state = Arc::try_unwrap(make_test_state(false)).ok().unwrap();
    raw_state.data_dir = Some(dir.clone());
    let state = Arc::new(raw_state);

    for round in 0..8 {
        let mut app_a = build_admin_router(Arc::clone(&state));
        let mut app_b = build_admin_router(Arc::clone(&state));
        let body_a = if round % 2 == 0 {
            r#"{"steamIds":["76561198000000001","76561198000000002"]}"#
        } else {
            r#"{"steamIds":["76561198000000001"]}"#
        };
        let body_b = if round % 2 == 0 {
            r#"{"steamIds":["76561198000000003","76561198000000004"]}"#
        } else {
            r#"{"steamIds":["76561198000000005"]}"#
        };
        let req_a = HttpRequest::builder()
            .method(Method::POST)
            .uri("/api/hub/plugins/a3/accounts")
            .header(header::HOST, "127.0.0.1:18775")
            .header(header::ORIGIN, "http://127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_a))
            .unwrap();
        let req_b = HttpRequest::builder()
            .method(Method::POST)
            .uri("/api/hub/plugins/tbh-probe/accounts")
            .header(header::HOST, "127.0.0.1:18775")
            .header(header::ORIGIN, "http://127.0.0.1:18775")
            .header("x-control-token", "plat-ctrl-secret-1234567890")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_b))
            .unwrap();

        let (ra, rb) = tokio::join!(
            call_app(&mut app_a, req_a),
            call_app(&mut app_b, req_b),
        );
        assert_eq!(ra.status(), StatusCode::OK);
        assert_eq!(rb.status(), StatusCode::OK);

        let persisted = CoreState::load_persisted_subsets(&dir).expect("reload subsets");
        let in_mem = state.plugin_subsets.read().unwrap().clone();
        assert_eq!(persisted, in_mem, "disk and memory subsets must never diverge");
        assert!(persisted.contains_key("a3"), "a3 subset must be preserved");
        assert!(
            persisted.contains_key("tbh-probe"),
            "tbh-probe subset must be preserved"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn live_market_enqueue_rejects_non_a3_app_id_and_tracks_active_ticket_revision() {
    let mut raw_state = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    raw_state.enable_live_gameplay = true;
    raw_state.enable_live_market = true;
    raw_state.synthetic_gate_mode = false;
    let state = Arc::new(raw_state);

    state.worker_tokens.write().unwrap().insert(
        "worker-tbh-live-g1".into(),
        WorkerCap {
            token: "tok-tbh".into(),
            game_code: "tbh".into(),
            app_id: APP_ID_TBH,
            identity: IDENTITY_TBH.into(),
            market_app_id: Some(APP_ID_TBH),
            readonly_probe: false,
        },
    );
    let mut ipc = build_ipc_router(Arc::clone(&state));

    // B-P1-3: Non-A3 live market enqueue MUST fail-closed with 403 even if capability granted.
    let r = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/enqueue")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-tbh")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"workerId":"worker-tbh-live-g1","steamId":"76561198000000001","appId":3678970,"assetId":"12345","marketHashName":"Test Item","targetPriceMinor":15,"currency":1}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    let body = String::from_utf8(to_bytes(r.into_body(), 16 * 1024).await.unwrap().to_vec()).unwrap();
    assert!(body.contains("UNSUPPORTED_LIVE_MARKET_APP_ID"), "got {body}");

    // A-P1-4: Ticket release tracks active revision instead of stale startup 0.
    state.active_cm_routes.write().unwrap().insert(
        "76561198000000001".into(),
        crate::state::ActiveCmRoute {
            network_revision: 7,
            clash_fp: Some("fp-active".into()),
            upstream_url: Some("http://127.0.0.1:20001/".into()),
            cm_endpoint: Some("cmp2-sgp1.steamserver.net:443".into()),
        },
    );
    assert_eq!(state.active_network_revision("76561198000000001"), 7);
    state.record_ticket_revision("worker-tbh-live-g1", "76561198000000001", "lease-1", 1, 7);
    let rec = state
        .lookup_ticket_record("76561198000000001", "lease-1")
        .expect("ticket lease metadata must be retained until release");
    assert_eq!(rec.worker_id, "worker-tbh-live-g1");
    assert_eq!(rec.broker_process_epoch, 1);
    assert_eq!(rec.network_revision, 7);
    assert!(!rec.released);
    // Unknown lease falls back cleanly to active revision (7), never stale 0.
    assert!(state.lookup_ticket_record("76561198000000001", "lease-unknown").is_none());
    assert_eq!(state.active_network_revision("76561198000000001"), 7);
}

#[tokio::test]
async fn disconnect_event_immediately_triggers_presence_recovery_and_ignores_stale_generation() {
    let state = make_test_state(false);
    let sid = "76561198000000001";
    let wid = "worker-a3-evt-g1";
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: "tok-evt".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    state
        .broker
        .register_game(wid, APP_ID_A3, IDENTITY_A3)
        .await
        .unwrap();
    let acq = state
        .broker
        .acquire_game(wid, sid, APP_ID_A3, IDENTITY_A3, 1)
        .await
        .unwrap();
    let gen1 = acq.session_generation.clone();
    state.record_desired_presence(wid, sid, APP_ID_A3, IDENTITY_A3);

    let mut rx = state.broker.subscribe_disconnects();
    assert!(state.broker.simulate_disconnect(sid, "cm_ws_eof"));
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("expected disconnect event promptly")
        .expect("broadcast recv ok");
    assert_eq!(ev.steam_id, sid);
    assert_eq!(ev.session_generation, gen1);

    let sem = Arc::new(tokio::sync::Semaphore::new(6));
    let backoff = Arc::new(Mutex::new(BTreeMap::new()));
    let in_flight = Arc::new(Mutex::new(BTreeSet::new()));
    let handle = state
        .schedule_disconnect_recovery(&ev, &sem, &backoff, &in_flight)
        .expect("matching disconnect event must schedule immediate recovery");
    let reapplied = handle.await.unwrap();
    assert_eq!(reapplied, 1);

    let sess_after = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert!(sess_after.connected);
    assert_ne!(sess_after.session_generation, gen1);
    assert_eq!(sess_after.active_app_ids, vec![APP_ID_A3]);
    assert!(in_flight.lock().unwrap().is_empty());

    // Stale disconnect event referencing superseded gen1 MUST be ignored (no redundant reconnect).
    assert!(
        state
            .schedule_disconnect_recovery(&ev, &sem, &backoff, &in_flight)
            .is_none(),
        "stale generation disconnect event must be ignored"
    );

    // Revoked / unloaded worker MUST NOT be recovered on subsequent disconnect.
    state.worker_tokens.write().unwrap().remove(wid);
    assert!(state.broker.simulate_disconnect(sid, "after_unload"));
    let ev2 = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        state
            .schedule_disconnect_recovery(&ev2, &sem, &backoff, &in_flight)
            .is_none(),
        "unloaded worker disconnect must not recover presence"
    );
}

#[tokio::test]
async fn ensure_live_cm_connected_passes_route_fingerprint_and_rejects_stale_route_reuse() {
    let mut state_raw = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    state_raw.allow_host_tun = true;
    let state = Arc::new(state_raw);
    let sid = "76561198000000001";

    state.private_creds.write().unwrap().insert(
        sid.into(),
        crate::state::PrivateAccountCred {
            account: "acct_route_test".into(),
            refresh_token: "rt-test".into(),
            cm_endpoint: "cmp1-hkg1.steamserver.net:443".into(),
            network_profile: Some(serde_json::json!({
                "revision": 1,
                "mode": "proxy",
                "clashFingerprint": "fp-route-alpha",
                "proxy": { "uri": "http://127.0.0.1:49101" }
            })),
            network_revision: 1,
        },
    );

    // First connect establishes session #1.
    state.ensure_live_cm_connected(sid).await.unwrap();
    let s1 = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert_eq!(s1.cm_connect_count, 1);
    assert_eq!(s1.route_fingerprint.as_deref(), Some("fp-route-alpha"));

    // Second connect with identical route fingerprint reuses session #1.
    state.ensure_live_cm_connected(sid).await.unwrap();
    let s2 = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert_eq!(s2.cm_connect_count, 1);
    assert_eq!(s2.cm_reuse_count, 1);

    // Route fingerprint change MUST NOT reuse stale session #1 -> connects fresh session #2!
    state
        .private_creds
        .write()
        .unwrap()
        .get_mut(sid)
        .unwrap()
        .network_profile = Some(serde_json::json!({
            "revision": 1,
            "mode": "proxy",
            "clashFingerprint": "fp-route-beta",
            "proxy": { "uri": "http://127.0.0.1:49101" }
        }));
    state.ensure_live_cm_connected(sid).await.unwrap();
    let s3 = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert_eq!(s3.cm_connect_count, 2);
    assert_eq!(s3.route_fingerprint.as_deref(), Some("fp-route-beta"));
    assert_ne!(s3.session_generation, s1.session_generation);
}

#[test]
fn strategy_to_overrides_projects_all_admin_fields_and_deterministic_version() {
    let st = platform_pool::pool_types::AutomationStrategyConfig {
        auto_push_stages: true,
        auto_mastery: false,
        auto_open_boxes: true,
        auto_disassemble_low_value: false,
        auto_export_market: true,
        auto_farm_eggs: false,
        gold_reserve_floor: 18_500,
        max_mastery_purchases_per_cycle: 4,
        min_market_price_minor: 8,
        market_price_anchor_key: Some("bread:EXP-BREAD-KING".into()),
        push_target_difficulty: Some("nightmare".into()),
        max_push_stall_cycles: 6,
        egg_low_value_free_hatch: false,
        allow_list_high_tier_assets: false,
        export_equipment: false,
        export_bread: true,
        export_catalysts: false,
        export_monsters: true,
        export_legendary_eggs: false,
        egg_export_min_price_minor: Some(5),
    };
    let ov1 = crate::ipc_api::strategy_to_overrides(&st);
    let ov2 = crate::ipc_api::strategy_to_overrides(&st);
    assert_eq!(ov1, ov2);
    assert_ne!(ov1.strategy_version, 0);
    assert_eq!(ov1.auto_push_stages, Some(true));
    assert_eq!(ov1.auto_mastery, Some(false));
    assert_eq!(ov1.auto_open_boxes, Some(true));
    assert_eq!(ov1.auto_disassemble_low_value, Some(false));
    assert_eq!(ov1.auto_export_market, Some(true));
    assert_eq!(ov1.auto_farm_eggs, Some(false));
    assert_eq!(ov1.gold_reserve_floor, Some(18_500));
    assert_eq!(ov1.max_mastery_purchases_per_cycle, Some(4));
    assert_eq!(ov1.min_market_price_minor, Some(8));
    assert_eq!(
        ov1.market_price_anchor_key.as_deref(),
        Some("bread:EXP-BREAD-KING")
    );
    assert_eq!(ov1.push_target_difficulty.as_deref(), Some("nightmare"));
    assert_eq!(ov1.max_push_stall_cycles, Some(6));
    assert_eq!(ov1.egg_low_value_free_hatch, Some(false));
    assert_eq!(ov1.allow_list_high_tier_assets, Some(false));
    assert_eq!(ov1.export_equipment, Some(false));
    assert_eq!(ov1.export_bread, Some(true));
    assert_eq!(ov1.export_catalysts, Some(false));
    assert_eq!(ov1.export_monsters, Some(true));
    assert_eq!(ov1.export_legendary_eggs, Some(false));
    assert_eq!(ov1.egg_export_min_price_minor, Some(5));

    let mut st_changed = st.clone();
    st_changed.auto_export_market = false;
    let ov3 = crate::ipc_api::strategy_to_overrides(&st_changed);
    assert_ne!(ov3.strategy_version, ov1.strategy_version);
}

#[tokio::test]
async fn ensure_live_cm_connected_preserves_healthy_connected_endpoint_despite_slower_latency() {
    let mut state_raw = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    state_raw.allow_host_tun = true;
    let state = Arc::new(state_raw);
    let sid = "76561198000000001";
    let ep_a = "cmp1-hkg1.steamserver.net:443";

    state.private_creds.write().unwrap().insert(
        sid.into(),
        crate::state::PrivateAccountCred {
            account: "acct_sticky_cm".into(),
            refresh_token: "rt-test".into(),
            cm_endpoint: ep_a.into(),
            network_profile: Some(serde_json::json!({
                "revision": 3,
                "mode": "proxy",
                "clashFingerprint": "fp-sticky",
                "proxy": { "uri": "http://127.0.0.1:49201" }
            })),
            network_revision: 3,
        },
    );

    // 1. Initial connect establishes session on ep_a.
    state.ensure_live_cm_connected(sid).await.unwrap();
    let s1 = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert!(s1.connected);
    assert_eq!(s1.cm_connect_count, 1);
    let connected_ep = s1.endpoint.clone().expect("must record connected endpoint");

    // 2. Simulate a 2.5s logon latency on connected_ep (tier 4 > untested tier 3) and clear
    //    preferred cm_endpoint so a naive re-rank would pick a DIFFERENT endpoint and kill s1!
    platform_pool::resident_proxy::record_cm_endpoint_success(&connected_ep, 2_500);
    state
        .private_creds
        .write()
        .unwrap()
        .get_mut(sid)
        .unwrap()
        .cm_endpoint
        .clear();

    // 3. Subsequent ensure_live_cm_connected (e.g. from acquire-ticket) MUST keep connected_ep!
    state.ensure_live_cm_connected(sid).await.unwrap();
    let s2 = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .unwrap();
    assert_eq!(s2.cm_connect_count, 1, "healthy CM session must not be torn down");
    assert_eq!(s2.cm_reuse_count, 1, "healthy CM session must be reused in place");
    assert_eq!(s2.session_generation, s1.session_generation);
    assert_eq!(s2.endpoint.as_deref(), Some(connected_ep.as_str()));
}

#[tokio::test]
async fn broker_eof_confirms_original_owner_ticket_release_and_rejects_cross_owner() {
    let state = make_test_state(false);
    let sid = "76561198000000001";
    let w_owner = "worker-a3-owner-g1";
    let w_other = "worker-a3-other-g2";

    {
        let mut tokens = state.worker_tokens.write().unwrap();
        tokens.insert(
            w_owner.into(),
            WorkerCap {
                token: "tok-owner".into(),
                game_code: "a3".into(),
                app_id: APP_ID_A3,
                identity: IDENTITY_A3.into(),
                market_app_id: Some(APP_ID_A3),
                readonly_probe: false,
            },
        );
        tokens.insert(
            w_other.into(),
            WorkerCap {
                token: "tok-other".into(),
                game_code: "a3".into(),
                app_id: APP_ID_A3,
                identity: IDENTITY_A3.into(),
                market_app_id: Some(APP_ID_A3),
                readonly_probe: false,
            },
        );
    }
    let mut ipc = build_ipc_router(Arc::clone(&state));

    // 1. Owner acquires ticket at broker process_epoch == 1.
    let acq_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-owner")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"workerId":"{w_owner}","steamId":"{sid}","appId":{APP_ID_A3},"identity":"{IDENTITY_A3}","ensureFreeLicense":false}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(acq_resp.status(), StatusCode::OK);
    let acq_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(acq_resp.into_body(), 16 * 1024).await.unwrap()).unwrap();
    let lease = acq_json["lease"].as_str().unwrap().to_string();

    // 2. Simulate Broker process EOF -> in-process native lease ledger is wiped, epoch advances 1 -> 2.
    assert_eq!(state.broker.process_epoch(), 1);
    assert_eq!(state.broker.simulate_broker_eof(), 2);

    // 3. Cross-owner release AFTER Broker EOF MUST STILL be rejected with 403!
    let cross_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/release-ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-other")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"workerId":"{w_other}","steamId":"{sid}","lease":"{lease}"}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(cross_resp.status(), StatusCode::FORBIDDEN);
    let cross_body =
        String::from_utf8(to_bytes(cross_resp.into_body(), 16 * 1024).await.unwrap().to_vec())
            .unwrap();
    assert!(cross_body.contains("TICKET_LEASE_OWNER_MISMATCH"), "got {cross_body}");

    // 4. Original owner release AFTER Broker EOF MUST return idempotent ok=true, alreadyReleased=true!
    let owner_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/release-ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-owner")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"workerId":"{w_owner}","steamId":"{sid}","lease":"{lease}"}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(owner_resp.status(), StatusCode::OK);
    let owner_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(owner_resp.into_body(), 16 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(owner_json["ok"], true);
    assert_eq!(owner_json["alreadyReleased"], true);
    assert_eq!(owner_json["reason"], "broker_eof");

    // 5. Repeat owner release remains idempotently ok=true, alreadyReleased=true.
    let retry_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/release-ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-owner")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"workerId":"{w_owner}","steamId":"{sid}","lease":"{lease}"}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(retry_resp.status(), StatusCode::OK);
    let retry_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(retry_resp.into_body(), 16 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(retry_json["ok"], true);
    assert_eq!(retry_json["alreadyReleased"], true);
}

#[tokio::test]
async fn subset_revocation_coordinated_with_presence_recovery_leaves_zero_revoked_leases() {
    let state = make_test_state(false);
    let sid = "76561198000000001";
    let wid = "worker-a3-rev-g1";

    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: "tok-rev".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    state
        .broker
        .acquire_game(wid, sid, APP_ID_A3, IDENTITY_A3, 1)
        .await
        .unwrap();
    state.record_desired_presence(wid, sid, APP_ID_A3, IDENTITY_A3);
    assert!(state.broker.simulate_disconnect(sid, "network_drop"));

    // Hold per-account lock to simulate recovery paused right before execution while subset removes sid.
    let acct_lock = state.cm_connect_lock_for(sid);
    let hold = acct_lock.lock().await;
    state
        .plugin_subsets
        .write()
        .unwrap()
        .insert("a3".into(), BTreeSet::new());

    // Start both recovery and revocation concurrently waiting on the same per-account lock.
    let s1 = Arc::clone(&state);
    let t_recover = tokio::spawn(async move { s1.recover_account_presence(sid).await });
    let s2 = Arc::clone(&state);
    let t_revoke =
        tokio::spawn(async move { s2.revoke_worker_account_presence(wid, sid, APP_ID_A3).await });

    // Yield so both tasks are waiting, then release the account lock.
    tokio::task::yield_now().await;
    drop(hold);

    let reapplied = t_recover.await.unwrap().unwrap();
    t_revoke.await.unwrap().unwrap();
    assert_eq!(reapplied, 0, "revoked account must not have presence reapplied");
    assert!(!state.has_desired_presence(wid, sid, APP_ID_A3));
    let active_apps = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .find(|s| s.steam_id == sid)
        .map(|s| s.active_app_ids)
        .unwrap_or_default();
    assert!(
        active_apps.is_empty(),
        "broker must hold 0 active leases for revoked account, got {active_apps:?}"
    );
}

#[test]
fn plugin_subsets_persist_applies_acl_before_rename_and_keeps_disk_memory_atomic() {
    let dir = std::env::temp_dir().join(format!(
        "steam-core-subsets-acl-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut state_raw = Arc::try_unwrap(make_test_state(false)).ok().unwrap();
    state_raw.data_dir = Some(dir.clone());
    let state = Arc::new(state_raw);

    let set1: BTreeSet<String> = ["76561198000000001".to_string()].into_iter().collect();
    state
        .update_and_persist_plugin_subset_blocking("a3".into(), set1.clone())
        .expect("initial atomic subset persist must succeed");
    assert_eq!(state.plugin_subsets.read().unwrap().get("a3"), Some(&set1));
    let loaded = CoreState::load_persisted_subsets(&dir).expect("reload must pass ACL & parse");
    assert_eq!(loaded.get("a3"), Some(&set1));

    // Verify zero lingering temp files remain after atomic rename.
    let leftover_tmps: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(leftover_tmps.is_empty(), "leftover tmp files: {leftover_tmps:?}");

    // Force rename failure by replacing target with a directory -> memory MUST NOT diverge and tmp MUST be removed!
    let target_file = dir.join("plugin-subsets.json");
    std::fs::remove_file(&target_file).unwrap();
    std::fs::create_dir(&target_file).unwrap();
    let set2: BTreeSet<String> = ["76561198000000002".to_string()].into_iter().collect();
    assert!(
        state
            .update_and_persist_plugin_subset_blocking("a3".into(), set2)
            .is_err(),
        "rename over directory must fail closed"
    );
    assert_eq!(
        state.plugin_subsets.read().unwrap().get("a3"),
        Some(&set1),
        "failed persist must leave in-memory subset unchanged"
    );
    let leftover_after_err: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftover_after_err.is_empty(),
        "failed persist must clean up staged tmp file: {leftover_after_err:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ipc_deadline_bounds_account_lock_and_fails_fast_without_dispatching_doomed_rpc() {
    use crate::ipc_api::{
        internal_acquire_presence_with_deadline, internal_ticket_with_deadline,
        IPC_ACQUIRE_DEADLINE,
    };
    use axum::http::{HeaderMap, HeaderValue};
    use platform_ipc::{PresenceLeaseRequest, TicketLeaseRequest};
    use std::time::{Duration, Instant};

    // Leaves >= 7s response-delivery headroom inside Worker's 55s IPC_CM_TICKET_TIMEOUT_SECS.
    assert!(IPC_ACQUIRE_DEADLINE <= Duration::from_secs(48));

    let state = make_test_state(false);
    let sid = "76561198000000001";
    let wid = "worker-a3-dl-g1";
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: "tok-dl".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    let mut headers = HeaderMap::new();
    headers.insert("x-hub-worker-token", HeaderValue::from_static("tok-dl"));

    // 1. Contended per-account lock MUST time out inside the absolute deadline (never hang unbounded).
    let acct_lock = state.cm_connect_lock_for(sid);
    let _held = acct_lock.lock().await;

    let t0 = Instant::now();
    let pres_err = internal_acquire_presence_with_deadline(
        Arc::clone(&state),
        headers.clone(),
        PresenceLeaseRequest {
            worker_id: wid.into(),
            steam_id: sid.into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
        },
        Instant::now() + Duration::from_millis(120),
    )
    .await
    .unwrap_err();
    assert_eq!(pres_err.0, StatusCode::GATEWAY_TIMEOUT);
    assert!(t0.elapsed() < Duration::from_secs(2));

    let t1 = Instant::now();
    let tkt_lock_err = internal_ticket_with_deadline(
        Arc::clone(&state),
        headers.clone(),
        TicketLeaseRequest {
            worker_id: wid.into(),
            steam_id: sid.into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            ensure_free_license: false,
        },
        Instant::now() + Duration::from_millis(120),
    )
    .await
    .unwrap_err();
    assert_eq!(tkt_lock_err.0, StatusCode::BAD_GATEWAY);
    assert!(
        tkt_lock_err.1["error"]
            .as_str()
            .unwrap_or("")
            .contains("deadline exceeded"),
        "expected lock deadline error, got: {:?}",
        tkt_lock_err.1
    );
    assert!(t1.elapsed() < Duration::from_secs(2));
    drop(_held);

    // 2. When lock is free but < 1s remains before ticket RPC, fail fast WITHOUT dispatching ticket!
    let tkt_rem_err = internal_ticket_with_deadline(
        Arc::clone(&state),
        headers,
        TicketLeaseRequest {
            worker_id: wid.into(),
            steam_id: sid.into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            ensure_free_license: false,
        },
        Instant::now() + Duration::from_millis(250),
    )
    .await
    .unwrap_err();
    assert_eq!(tkt_rem_err.0, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(tkt_rem_err.1["error"], "TICKET_ACQUIRE_DEADLINE_EXCEEDED");
    assert!(
        state.broker.snapshot_sessions().is_empty(),
        "doomed ticket/presence RPC MUST NOT be dispatched after deadline exhaustion"
    );
}

#[tokio::test]
async fn internal_market_enqueue_repairs_synthetic_hash_and_forwards_to_market_ledger() {
    let tmp_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(format!(
            ".private/tmp/core_repair_hash_{}",
            uuid::Uuid::new_v4().simple()
        ));
    let _ = std::fs::remove_dir_all(&tmp_root);
    std::fs::create_dir_all(&tmp_root).unwrap();

    let gate_db = tmp_root.join("hub-market-gate.sqlite");
    let gate = Arc::new(SteamCommunityGate::open_with_sqlite(&gate_db, 0, 0, 1000).unwrap());
    let sid = "76561198000000001";
    let wid = "worker-a3-rep-g1";

    // Seed legacy queued synthetic `:` hash row in host gate.
    let (seeded, dedup0, _) = gate
        .enqueue_asset(
            wid,
            false,
            sid,
            "198.51.100.1",
            APP_ID_A3,
            "99887766",
            "monster:inst-1",
            0,
            1,
            1000,
        )
        .unwrap();
    assert!(!dedup0);
    assert_eq!(seeded.market_hash_name, "monster:inst-1");

    let panel = platform_market::WebPanelState::new(
        tmp_root.clone(),
        platform_market::ServeOptions {
            enable_pool_runtime: false,
            enable_live_market: true,
            enable_auto_list_market: false,
            enable_proxy_self_heal: false,
            enable_steam_gift: false,
            clash_config: None,
            price_refresh: None,
            only_steam_ids: None,
        },
    )
    .expect("init WebPanelState");

    let mut state_raw = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    state_raw.enable_live_gameplay = true;
    state_raw.enable_live_market = true;
    state_raw.synthetic_gate_mode = false;
    state_raw.data_dir = Some(tmp_root.clone());
    state_raw.gate = Arc::clone(&gate);
    state_raw.panel = Some(Arc::clone(&panel));
    let state = Arc::new(state_raw);
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: "tok-rep".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );

    let mut ipc = build_ipc_router(Arc::clone(&state));
    let resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/market/enqueue")
            .header(header::HOST, "127.0.0.1:19999")
            .header("x-hub-worker-token", "tok-rep")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"workerId":"{wid}","steamId":"{sid}","appId":{APP_ID_A3},"assetId":"99887766","marketHashName":"Superior Noxrea","targetPriceMinor":0,"currency":1}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["deduplicated"], true);
    assert_eq!(body["state"], "queued");

    // Host gate row is atomically upgraded to "Superior Noxrea".
    let (after, dedup_check, depth) = gate
        .enqueue_asset(
            wid,
            false,
            sid,
            "198.51.100.1",
            APP_ID_A3,
            "99887766",
            "Ignored Later",
            0,
            1,
            1005,
        )
        .unwrap();
    assert!(dedup_check);
    assert_eq!(depth, 1);
    assert_eq!(after.market_hash_name, "Superior Noxrea");

    // Market daemon's account SQLite ledger reflects the forwarded repaired hash "Superior Noxrea".
    let stored_hash = panel
        .daemon()
        .lookup_exported_asset_hash(sid, "99887766")
        .expect("lookup exported asset hash");
    assert_eq!(
        stored_hash.as_deref(),
        Some("Superior Noxrea"),
        "repaired auth_hash must be forwarded to market ledger"
    );

    drop(ipc);
    drop(state);
    drop(panel);
    drop(gate);
    let _ = std::fs::remove_dir_all(&tmp_root);
}

#[tokio::test]
async fn post_ack_revocation_bounds_inline_release_and_supervised_fallback_finishes_cleanup() {
    use crate::ipc_api::{internal_acquire_presence_with_deadline, spawn_supervised_release_game};
    use axum::http::{HeaderMap, HeaderValue};
    use platform_ipc::PresenceLeaseRequest;
    use std::time::{Duration, Instant};

    let state = make_test_state(false);
    let sid = "76561198000000001";
    let wid = "worker-a3-rev-dl-g1";
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: "tok-rev-dl".into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    let mut headers = HeaderMap::new();
    headers.insert("x-hub-worker-token", HeaderValue::from_static("tok-rev-dl"));

    // Acquire once normally so session exists, then revoke worker while account lock is held.
    state
        .broker
        .acquire_game(wid, sid, APP_ID_A3, IDENTITY_A3, 1)
        .await
        .unwrap();
    assert_eq!(
        state.broker.snapshot_sessions()[0].active_app_ids,
        vec![APP_ID_A3]
    );

    // 1. Verify post-CM revocation returns FORBIDDEN within deadline.
    let acct_lock = state.cm_connect_lock_for(sid);
    let hold = acct_lock.lock_owned().await;
    let state_bg = Arc::clone(&state);
    let revoker = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        state_bg
            .plugin_subsets
            .write()
            .unwrap()
            .insert("a3".into(), BTreeSet::new());
        drop(hold);
    });

    let t0 = Instant::now();
    let err = internal_acquire_presence_with_deadline(
        Arc::clone(&state),
        headers,
        PresenceLeaseRequest {
            worker_id: wid.into(),
            steam_id: sid.into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
        },
        Instant::now() + Duration::from_millis(800),
    )
    .await
    .unwrap_err();
    revoker.await.unwrap();
    assert_eq!(err.0, StatusCode::FORBIDDEN);
    assert_eq!(err.1["error"], "WORKER_REVOKED_OR_OUT_OF_SCOPE");
    assert!(t0.elapsed() < Duration::from_secs(2));

    // 2. Verify supervised background fallback releases the revoked lease non-blockingly once
    //    the per-account lock is freed (modeling inline release_game timeout handoff).
    let hold2 = state.cm_connect_lock_for(sid).lock_owned().await;
    spawn_supervised_release_game(Arc::clone(&state), wid.into(), sid.into(), APP_ID_A3, 1);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        state.broker.snapshot_sessions()[0].active_app_ids,
        vec![APP_ID_A3],
        "cleanup waits for account lock without blocking caller"
    );
    drop(hold2);
    for _ in 0..50 {
        if state.broker.snapshot_sessions()[0].active_app_ids.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        state.broker.snapshot_sessions()[0].active_app_ids.is_empty(),
        "supervised background release_game must finish releasing the revoked lease"
    );
}

#[tokio::test]
async fn ticket_acquire_guard_releases_lease_on_post_ack_worker_revocation() {
    let state = make_test_state(false);
    let sid = "76561198000000001";
    let wid = "worker-a3-tkt-guard-g1";

    let (res, guard) = state
        .broker
        .acquire_ticket_guarded_with_deadline(
            wid,
            sid,
            APP_ID_A3,
            IDENTITY_A3,
            false,
            1,
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert!(!res.lease.is_empty());
    assert_eq!(state.broker.snapshot_sessions()[0].active_ticket_count, 1);

    // Dropping armed guard without `.disarm()` automatically revokes the synthetic ticket lease.
    drop(guard);
    assert_eq!(state.broker.snapshot_sessions()[0].active_ticket_count, 0);
}

fn resident_handles_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[tokio::test]
async fn stale_background_failure_report_preserves_binding_and_bridge_after_reconnect_on_original_exit() {
    let _serial = resident_handles_test_lock().lock().await;
    use crate::state::ActiveCmRoute;
    use a3_proxy::bridge::LocalProxyBridge;
    use a3_proxy::network_store::{
        AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
        ManagedProxyProtocol, ProxyCheckRecord,
    };
    use a3_proxy::ProxySpec;
    use platform_market::{ServeOptions, WebPanelState};
    use platform_pool::pool_types::{ResidentSharedHandles, ResidentSharedHandlesGuard};
    use platform_pool::resident_proxy::{ResidentProxyNode, ResidentProxyRouter};
    use std::collections::{HashMap, HashSet};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let tmp_root = std::env::temp_dir().join(format!("core_stale_bg_{}", uuid::Uuid::new_v4()));
    let data_dir = tmp_root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let sid = "76561198000000077";
    let store = AccountNetworkStore::new(&data_dir);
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
    let mut net = AccountNetworkData::default();
    net.failover.enabled = true;
    net.proxies.push(mk_managed("p-orig", "fp-orig", "198.51.100.11"));
    net.proxies.push(mk_managed("p-alt", "fp-alt", "198.51.100.22"));
    net.bindings.insert(
        sid.into(),
        AccountNetworkBinding {
            steam_id: sid.into(),
            mode: "proxy".into(),
            proxy_id: Some("p-orig".into()),
            allocation: "shared".into(),
            enabled: true,
            revision: 3,
            previous_proxy_id: None,
        },
    );
    store.save(&net).unwrap();

    let mut assign = HashMap::new();
    assign.insert(format!("m-{sid}"), "fp-orig".into());
    let router = Arc::new(ResidentProxyRouter::new(
        data_dir.clone(),
        vec![
            ResidentProxyNode {
                proxy_id: Some("p-orig".into()),
                clash_fingerprint: "fp-orig".into(),
                label: "HK-ORIG".into(),
                proxy_spec: ProxySpec::Direct,
                exit_ip: Some("198.51.100.11".into()),
                region: Some("HK".into()),
                latency_ms: Some(30),
            },
            ResidentProxyNode {
                proxy_id: Some("p-alt".into()),
                clash_fingerprint: "fp-alt".into(),
                label: "JP-ALT".into(),
                proxy_spec: ProxySpec::Direct,
                exit_ip: Some("198.51.100.22".into()),
                region: Some("JP".into()),
                latency_ms: Some(40),
            },
        ],
        assign,
    ));
    let _handles_guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
        data_dir: data_dir.clone(),
        router: Some(Arc::clone(&router)),
        broker: None,
        broker_steam_ids: Arc::new(HashSet::new()),
    });

    let panel = WebPanelState::new(
        data_dir.clone(),
        ServeOptions {
            enable_pool_runtime: false,
            enable_live_market: false,
            enable_auto_list_market: false,
            enable_proxy_self_heal: false,
            enable_steam_gift: false,
            clash_config: None,
            price_refresh: None,
            only_steam_ids: None,
        },
    )
    .expect("init WebPanelState");

    let mut state_raw = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    state_raw.data_dir = Some(data_dir.clone());
    state_raw.panel = Some(Arc::clone(&panel));
    let state = Arc::new(state_raw);

    // Deterministic loopback probe server: pauses `/backend` on barrier while target probe runs.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (probe_entered_tx, probe_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_probe_tx, release_probe_rx) = tokio::sync::oneshot::channel::<()>();
    let entered_slot = Arc::new(Mutex::new(Some(probe_entered_tx)));
    let release_slot = Arc::new(Mutex::new(Some(release_probe_rx)));
    let srv = tokio::spawn(async move {
        for _ in 0..4 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let entered_slot = Arc::clone(&entered_slot);
            let release_slot = Arc::clone(&release_slot);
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

    // 1. Dispatch background failure report for `fp-orig` and wait until target probe pauses.
    let bg_task = state
        .spawn_transport_failure_report_with_endpoints(
            Arc::clone(&panel),
            sid.into(),
            "fp-orig".into(),
            "proxy transport error: connection reset".into(),
            endpoints,
        )
        .expect("background failure task spawned");

    tokio::time::timeout(Duration::from_secs(5), probe_entered_rx)
        .await
        .expect("target probe must reach backend barrier")
        .unwrap();

    // 2. While target probe is paused, reconnect succeeds on the ORIGINAL exit (`fp-orig`):
    //    installs healthy local bridge + active route + records connect success under commit_lock.
    let orig_spec = ProxySpec::parse(Some("http://127.0.0.1:49101/")).unwrap();
    let healthy_bridge = LocalProxyBridge::start(&orig_spec).await.unwrap();
    let healthy_bridge_uri = healthy_bridge.local_proxy().uri.clone();
    {
        let acct_lock = state.cm_connect_lock_for(sid);
        let _acct_guard = acct_lock.lock().await;
        state
            .cm_bridges
            .lock()
            .await
            .insert(sid.into(), ("http://127.0.0.1:49101/".into(), healthy_bridge));
        let accepted = panel
            .daemon()
            .record_account_connect_success(sid, "fp-orig", Some(3))
            .await
            .expect("record connect success");
        assert!(accepted);
        assert_eq!(panel.daemon().account_connect_success_gen(sid), 1);
        state.active_cm_routes.write().unwrap().insert(
            sid.into(),
            ActiveCmRoute {
                network_revision: 3,
                clash_fp: Some("fp-orig".into()),
                upstream_url: Some("http://127.0.0.1:49101/".into()),
                cm_endpoint: Some("ext1-hkg1.steamserver.net:443".into()),
            },
        );
    }

    // 3. Release the paused probe -> probe succeeds, but `persist_and_commit` MUST abort cleanly
    //    because `connect_success_gen` advanced, preserving BOTH binding and healthy bridge!
    let _ = release_probe_tx.send(());
    let migrated = tokio::time::timeout(Duration::from_secs(5), bg_task)
        .await
        .expect("background task completes")
        .unwrap();
    assert!(
        !migrated,
        "stale failure report MUST abort once account reconnected on original exit"
    );

    let final_net = store.load().unwrap();
    assert_eq!(
        final_net.bindings[sid].proxy_id.as_deref(),
        Some("p-orig"),
        "store binding MUST stay on original exit"
    );
    assert_eq!(final_net.bindings[sid].revision, 3);
    assert!(final_net.failover.history.is_empty());
    assert_eq!(
        router.profile_fingerprint(&format!("m-{sid}")).as_deref(),
        Some("fp-orig")
    );
    {
        let bridges = state.cm_bridges.lock().await;
        let (url, br) = bridges
            .get(sid)
            .expect("healthy bridge MUST NOT be torn down by stale failure report");
        assert_eq!(url, "http://127.0.0.1:49101/");
        assert_eq!(br.local_proxy().uri, healthy_bridge_uri);
    }
    assert_eq!(
        state
            .active_cm_routes
            .read()
            .unwrap()
            .get(sid)
            .and_then(|r| r.clash_fp.as_deref()),
        Some("fp-orig"),
        "active_cm_routes MUST preserve healthy original route"
    );

    srv.abort();
    drop(_handles_guard);
    drop(state);
    drop(panel);
    let _ = std::fs::remove_dir_all(&tmp_root);
}

#[tokio::test]
async fn stale_inflight_connect_ack_after_migration_is_rejected_and_disconnected_and_active_endpoint_advances_gen() {
    let _serial = resident_handles_test_lock().lock().await;
    use crate::state::{ConnectAckDisposition, PrivateAccountCred};
    use a3_proxy::bridge::LocalProxyBridge;
    use a3_proxy::network_store::{
        AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
        ManagedProxyProtocol, ProxyCheckRecord,
    };
    use a3_proxy::ProxySpec;
    use platform_market::{ServeOptions, WebPanelState};
    use platform_pool::pool_types::{ResidentSharedHandles, ResidentSharedHandlesGuard};
    use platform_pool::resident_proxy::{ResidentProxyNode, ResidentProxyRouter};
    use std::collections::{HashMap, HashSet};
    use std::time::{Duration, Instant};

    let tmp_root = std::env::temp_dir().join(format!(
        "a3-core-stale-connect-ack-{}",
        uuid::Uuid::new_v4()
    ));
    let data_dir = tmp_root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let sid = "76561198000000178";
    let store = AccountNetworkStore::new(&data_dir);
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
    let mut net = AccountNetworkData::default();
    net.failover.enabled = true;
    net.proxies.push(mk_managed("p-orig", "fp-orig", "198.51.100.31"));
    net.proxies.push(mk_managed("p-alt", "fp-alt", "198.51.100.32"));
    net.bindings.insert(
        sid.into(),
        AccountNetworkBinding {
            steam_id: sid.into(),
            mode: "proxy".into(),
            proxy_id: Some("p-orig".into()),
            allocation: "shared".into(),
            enabled: true,
            revision: 3,
            previous_proxy_id: None,
        },
    );
    store.save(&net).unwrap();

    let orig_url = "http://127.0.0.1:49201/";
    let alt_url = "http://127.0.0.1:49202/";
    let orig_spec = ProxySpec::parse(Some(orig_url)).unwrap();
    let alt_spec = ProxySpec::parse(Some(alt_url)).unwrap();

    let mut assign = HashMap::new();
    assign.insert(format!("m-{sid}"), "fp-orig".into());
    let router = Arc::new(ResidentProxyRouter::new(
        data_dir.clone(),
        vec![
            ResidentProxyNode {
                proxy_id: Some("p-orig".into()),
                clash_fingerprint: "fp-orig".into(),
                label: "HK-ORIG".into(),
                proxy_spec: orig_spec.clone(),
                exit_ip: Some("198.51.100.31".into()),
                region: Some("HK".into()),
                latency_ms: Some(30),
            },
            ResidentProxyNode {
                proxy_id: Some("p-alt".into()),
                clash_fingerprint: "fp-alt".into(),
                label: "JP-ALT".into(),
                proxy_spec: alt_spec.clone(),
                exit_ip: Some("198.51.100.32".into()),
                region: Some("JP".into()),
                latency_ms: Some(40),
            },
        ],
        assign,
    ));
    let _handles_guard = ResidentSharedHandlesGuard::install(ResidentSharedHandles {
        data_dir: data_dir.clone(),
        router: Some(Arc::clone(&router)),
        broker: None,
        broker_steam_ids: Arc::new(HashSet::new()),
    });

    let panel = WebPanelState::new(
        data_dir.clone(),
        ServeOptions {
            enable_pool_runtime: false,
            enable_live_market: false,
            enable_auto_list_market: false,
            enable_proxy_self_heal: false,
            enable_steam_gift: false,
            clash_config: None,
            price_refresh: None,
            only_steam_ids: None,
        },
    )
    .expect("init WebPanelState");

    let mut state_raw = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    state_raw.data_dir = Some(data_dir.clone());
    state_raw.panel = Some(Arc::clone(&panel));
    state_raw.private_creds.write().unwrap().insert(
        sid.into(),
        PrivateAccountCred {
            account: "acct178".into(),
            refresh_token: "rtok178".into(),
            cm_endpoint: "ext1-hkg1.steamserver.net:443".into(),
            network_profile: None,
            network_revision: 3,
        },
    );
    let state = Arc::new(state_raw);

    // 1. Old connect on `fp-orig` (rev 3) is dispatched and succeeds at the broker level.
    let staged_orig_bridge = LocalProxyBridge::start(&orig_spec).await.unwrap();
    let old_profile = CoreState::build_broker_proxy_profile(
        sid,
        3,
        &staged_orig_bridge.local_proxy(),
        Some("fp-orig"),
    );
    let (old_gen, old_reused) = state
        .broker
        .connect_live_with_route_deadline(
            sid,
            "acct178",
            "rtok178",
            "ext1-hkg1.steamserver.net:443",
            Some(old_profile),
            Some("fp-orig"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert!(!old_reused);
    assert!(state
        .broker
        .snapshot_sessions()
        .iter()
        .any(|s| s.steam_id == sid && s.connected && s.session_generation == old_gen));

    // 2. BEFORE the old connect ACK is validated/published, a background migration commits
    //    `fp-alt` (rev 4) under `commit_lock`.
    let mut reservation = router
        .reserve_failure_migration_with_exclusions(
            &format!("m-{sid}"),
            "fp-orig",
            "proxy transport error: connection reset",
            20_000,
            false,
            &HashSet::new(),
            None,
            false,
        )
        .await
        .expect("migration reservation acquired");
    reservation.route_mut().expected_source_revision = Some(3);
    reservation.route_mut().expected_connect_success_gen = Some(0);
    reservation
        .persist_and_commit(sid, 20_050)
        .await
        .expect("migration commits to fp-alt rev 4");

    // 3. Old connect ACK arrives -> `finalize_connect_success` MUST reject it without bumping
    //    `connect_success_gen`, MUST NOT publish the stale route or bridge, and MUST disconnect
    //    `old_gen` via broker!
    let mut staged_opt = Some((orig_url.to_string(), staged_orig_bridge));
    let disp = state
        .finalize_connect_success(
            sid,
            &old_gen,
            old_reused,
            "ext1-hkg1.steamserver.net:443",
            Instant::now(),
            3,
            Some("fp-orig"),
            Some(orig_url),
            false,
            &mut staged_opt,
            &[],
            Instant::now() + Duration::from_secs(10),
        )
        .await;
    assert_eq!(disp, ConnectAckDisposition::StaleBindingMigrated);
    assert!(staged_opt.is_none(), "stale staged bridge must be dropped");
    assert_eq!(
        panel.daemon().account_connect_success_gen(sid),
        0,
        "stale ACK MUST NOT increment connect_success_gen"
    );
    assert!(
        state.active_cm_routes.read().unwrap().get(sid).is_none(),
        "stale route MUST NOT be published"
    );
    assert!(
        state.cm_bridges.lock().await.get(sid).is_none(),
        "stale bridge MUST NOT be installed"
    );
    for _ in 0..25 {
        if state
            .broker
            .snapshot_sessions()
            .iter()
            .any(|s| s.steam_id == sid && !s.connected && s.last_close_reason.as_deref() == Some("disconnect_command"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        state
            .broker
            .snapshot_sessions()
            .iter()
            .any(|s| s.steam_id == sid && !s.connected && s.last_close_reason.as_deref() == Some("disconnect_command")),
        "stale CM generation MUST be disconnected via broker"
    );
    let net_after = store.load().unwrap();
    assert_eq!(net_after.bindings[sid].proxy_id.as_deref(), Some("p-alt"));
    assert_eq!(net_after.bindings[sid].revision, 4);

    // 4. Subsequent connect resolves the NEW current binding (`fp-alt`, rev 4), advances
    //    `connect_success_gen` to 1, and publishes the new route cleanly.
    let new_rev = state
        .ensure_live_cm_connected_locked_with_deadline(sid, Instant::now() + Duration::from_secs(10))
        .await
        .expect("connect on new binding succeeds");
    assert_eq!(new_rev, 4);
    assert_eq!(panel.daemon().account_connect_success_gen(sid), 1);
    {
        let routes = state.active_cm_routes.read().unwrap();
        let route = routes.get(sid).expect("new route published");
        assert_eq!(route.network_revision, 4);
        assert_eq!(route.clash_fp.as_deref(), Some("fp-alt"));
        assert_eq!(route.upstream_url.as_deref(), Some(alt_url));
    }

    // 5. Reused active-endpoint connect succeeds immediately without killing the live session.
    let rev_active = state
        .ensure_live_cm_connected_locked_with_deadline(sid, Instant::now() + Duration::from_secs(10))
        .await
        .expect("active-endpoint connect succeeds");
    assert_eq!(rev_active, 4);

    // 6. Proxy_heal keeps `fp-alt` and bumps persisted revision 4 -> 5: post-heal rev 5 succeeds.
    let mut healed_net = store.load().unwrap();
    healed_net.bindings.get_mut(sid).unwrap().revision = 5;
    store.save(&healed_net).unwrap();
    panel.daemon().invalidate_network_cache();

    let rev_post_heal = state
        .ensure_live_cm_connected_locked_with_deadline(sid, Instant::now() + Duration::from_secs(10))
        .await
        .expect("post-heal rev 5 connect MUST succeed");
    assert_eq!(rev_post_heal, 5);

    // 7. Regression: holding `commit_lock` MUST NOT block or kill healthy `finalize_connect_success`
    //    because connect-success accounting is now pure O(1) in-memory (zero DPAPI disk I/O).
    let staged_dl_bridge = LocalProxyBridge::start(&alt_spec).await.unwrap();
    let dl_profile = CoreState::build_broker_proxy_profile(
        sid,
        5,
        &staged_dl_bridge.local_proxy(),
        Some("fp-alt"),
    );
    let (fresh_gen, _fresh_reused) = state
        .broker
        .connect_live_with_route_deadline(
            sid,
            "acct178",
            "rtok178",
            "ext2-hkg1.steamserver.net:443",
            Some(dl_profile),
            Some("fp-alt"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let held_commit_guard = router.lock_commit_for_test().await;
    let mut staged_dl_opt = Some((alt_url.to_string(), staged_dl_bridge));
    let dl_start = Instant::now();
    let disp_dl = state
        .finalize_connect_success(
            sid,
            &fresh_gen,
            false,
            "ext2-hkg1.steamserver.net:443",
            Instant::now(),
            5,
            Some("fp-alt"),
            Some(alt_url),
            false,
            &mut staged_dl_opt,
            &[],
            Instant::now() + Duration::from_millis(180),
        )
        .await;
    let dl_elapsed = dl_start.elapsed();
    drop(held_commit_guard);
    assert_eq!(disp_dl, ConnectAckDisposition::Accepted(5));
    assert!(
        dl_elapsed < Duration::from_millis(150),
        "finalize_connect_success MUST NOT block on commit_lock (elapsed={dl_elapsed:?})"
    );
    assert!(
        state
            .broker
            .snapshot_sessions()
            .iter()
            .any(|s| s.steam_id == sid && s.connected && s.session_generation == fresh_gen),
        "healthy fresh generation MUST stay connected even while commit_lock is busy"
    );

    drop(_handles_guard);
    drop(state);
    drop(panel);
    let _ = std::fs::remove_dir_all(&tmp_root);
}

#[tokio::test]
async fn ping_keeps_worker_alive_while_workers_lock_held_and_preserves_telemetry_then_reaps_on_stop()
{
    use crate::ipc_api::run_watchdog_pass_once;
    use crate::state::ManagedPluginProcess;
    use platform_ipc::{
        WorkerAccountReport, WorkerHeartbeatRequest, WorkerIpcErrorKind, WorkerManifest,
        WorkerPingRequest, WorkerRegisterRequest, PROTOCOL_VERSION,
    };
    use std::time::{Duration, Instant};

    let mut state_raw = Arc::try_unwrap(make_test_state(false))
        .ok()
        .expect("unique Arc");
    state_raw.lease_ttl_ms = 350;
    let state = Arc::new(state_raw);
    let mut ipc = build_ipc_router(Arc::clone(&state));

    let wid = "worker-a3-g1";
    let tok = "tok-ping-decouple-test";
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: tok.into(),
            game_code: "a3".into(),
            app_id: APP_ID_A3,
            identity: IDENTITY_A3.into(),
            market_app_id: Some(APP_ID_A3),
            readonly_probe: false,
        },
    );
    state.managed_plugins.lock().unwrap().insert(
        "a3".into(),
        ManagedPluginProcess {
            manifest: WorkerManifest {
                game_code: "a3".into(),
                display_name: "A3 Traymon".into(),
                app_id: APP_ID_A3,
                ticket_identity: IDENTITY_A3.into(),
                market_app_id: Some(APP_ID_A3),
                market_context_id: Some(2),
                executable: "worker-a3.exe".into(),
                sha256: "0".repeat(64),
                readonly_probe: false,
                protocol_version: PROTOCOL_VERSION.into(),
                bos_runtime: None,
                dko_runtime: None,
            },
            instance_id: wid.into(),
            pid: 12345,
            started_at_ms: CoreState::now_ms(),
            started_at_mono: Instant::now(),
            staged_exe: PathBuf::from("unused-staged.exe"),
            proc_handle: None,
        },
    );

    // 1. Ping BEFORE register must fail with 404 and MUST NOT create a liveness record.
    let pre_ping = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    seq: Some(1),
                    last_ping_rtt_ms: None,
                    consecutive_ping_failures: None,
                    last_ping_error_kind: None,
                    last_telemetry_lock_wait_ms: None,
                    last_telemetry_rtt_ms: None,
                    last_telemetry_status: None,
                    consecutive_telemetry_failures: None,
                    last_telemetry_error_kind: None,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(pre_ping.status(), StatusCode::NOT_FOUND);
    assert!(
        !state.worker_liveness.read().unwrap().contains_key(wid),
        "ping before register MUST NOT create a liveness entry"
    );

    // 2. Register worker and post one full telemetry heartbeat to seed `workers[wid].accounts`.
    let reg_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/register")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerRegisterRequest {
                    worker_id: wid.into(),
                    game_code: "a3".into(),
                    display_name: "A3 Traymon".into(),
                    app_id: APP_ID_A3,
                    identity: IDENTITY_A3.into(),
                    pid: 12345,
                    protocol_version: PROTOCOL_VERSION.into(),
                    readonly_probe: false,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(reg_resp.status(), StatusCode::OK);

    let first_sid = state.accounts.read().unwrap()[0].steam_id.clone();
    let hb_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/heartbeat")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerHeartbeatRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    accounts: vec![WorkerAccountReport {
                        steam_id: first_sid.clone(),
                        status: "running".into(),
                        stage_summary: "stage-42".into(),
                        detail_summary: "active".into(),
                        cycle_count: 7,
                        active_app_ids: vec![APP_ID_A3],
                        ..Default::default()
                    }],
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(hb_resp.status(), StatusCode::OK);

    // 3. Hold `state.workers.write()` continuously across >2x lease_ttl_ms (700ms > 350ms)
    //    with ZERO telemetry heartbeats, while sending real `/internal/workers/ping` requests
    //    and executing `run_watchdog_pass_once`. Both MUST succeed without contending on `workers`!
    let workers_guard = state.workers.write().unwrap();
    let hold_start = Instant::now();
    let mut seq = 1u64;
    while hold_start.elapsed() < Duration::from_millis(700) {
        let ping_resp = call_app(
            &mut ipc,
            HttpRequest::builder()
                .method(Method::POST)
                .uri("/internal/workers/ping")
                .header(header::HOST, "127.0.0.1:19999")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-hub-worker-token", tok)
                .body(Body::from(
                    serde_json::to_string(&WorkerPingRequest {
                        worker_id: wid.into(),
                        pid: 12345,
                        seq: Some(seq),
                        last_ping_rtt_ms: Some(2),
                        consecutive_ping_failures: Some(0),
                        last_ping_error_kind: Some(WorkerIpcErrorKind::None),
                        last_telemetry_lock_wait_ms: Some(400),
                        last_telemetry_rtt_ms: Some(0),
                        last_telemetry_status: None,
                        consecutive_telemetry_failures: Some(1),
                        last_telemetry_error_kind: Some(WorkerIpcErrorKind::Timeout),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(ping_resp.status(), StatusCode::OK);
        seq += 1;

        let reaped = run_watchdog_pass_once(&state).await;
        assert_eq!(
            reaped, 0,
            "healthy worker sending pings MUST NOT be reaped while telemetry/workers lock is stalled"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    drop(workers_guard);

    // Verify previous telemetry account snapshot was preserved untouched (not overwritten empty)
    {
        let w = state.workers.read().unwrap();
        let entry = w.get(wid).expect("worker summary retained");
        assert!(entry.alive);
        assert_eq!(entry.accounts.len(), 1);
        assert_eq!(
            entry.accounts.get(&first_sid).map(|r| r.stage_summary.as_str()),
            Some("stage-42")
        );
    }

    // 4. Out-of-order seq ping must NOT regress monotonic timestamp or seq-ordered diagnostics.
    //    Also verify: (a) newer ping with HTTP 200 followed by transport-level Connect error with
    //    `last_telemetry_status: None` clears stale status 200 to `None`, and (b) repeat `/register`
    //    never moves `last_seen_mono` backward or wipes `ping_count`.
    let status_200_ping = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    seq: Some(seq),
                    last_ping_rtt_ms: Some(1),
                    consecutive_ping_failures: Some(0),
                    last_ping_error_kind: Some(WorkerIpcErrorKind::None),
                    last_telemetry_lock_wait_ms: Some(0),
                    last_telemetry_rtt_ms: Some(10),
                    last_telemetry_status: Some(200),
                    consecutive_telemetry_failures: Some(0),
                    last_telemetry_error_kind: Some(WorkerIpcErrorKind::None),
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status_200_ping.status(), StatusCode::OK);
    assert_eq!(
        state.worker_liveness.read().unwrap().get(wid).unwrap().last_telemetry_status,
        Some(200)
    );
    seq += 1;

    let transport_err_ping = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    seq: Some(seq),
                    last_ping_rtt_ms: Some(1),
                    consecutive_ping_failures: Some(0),
                    last_ping_error_kind: Some(WorkerIpcErrorKind::None),
                    last_telemetry_lock_wait_ms: Some(0),
                    last_telemetry_rtt_ms: Some(50),
                    last_telemetry_status: None,
                    consecutive_telemetry_failures: Some(1),
                    last_telemetry_error_kind: Some(WorkerIpcErrorKind::Connect),
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(transport_err_ping.status(), StatusCode::OK);
    {
        let lv = state.worker_liveness.read().unwrap();
        let rec = lv.get(wid).unwrap();
        assert_eq!(
            rec.last_telemetry_status, None,
            "transport-level telemetry failure MUST clear previous HTTP 200 status"
        );
        assert_eq!(rec.last_telemetry_error_kind, Some(WorkerIpcErrorKind::Connect));
    }

    let (prev_mono, prev_wall, prev_seq, prev_pings) = {
        let lv = state.worker_liveness.read().unwrap();
        let rec = lv.get(wid).unwrap();
        (
            rec.last_seen_mono,
            rec.last_seen_wall_ms,
            rec.last_ping_seq,
            rec.ping_count,
        )
    };
    let stale_seq_ping = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    seq: Some(1), // older than prev_seq
                    last_ping_rtt_ms: Some(9999),
                    consecutive_ping_failures: Some(99),
                    last_ping_error_kind: Some(WorkerIpcErrorKind::Connect),
                    last_telemetry_lock_wait_ms: None,
                    last_telemetry_rtt_ms: None,
                    last_telemetry_status: None,
                    consecutive_telemetry_failures: None,
                    last_telemetry_error_kind: None,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(stale_seq_ping.status(), StatusCode::OK);
    {
        let lv = state.worker_liveness.read().unwrap();
        let rec = lv.get(wid).unwrap();
        assert!(rec.last_seen_mono >= prev_mono);
        assert!(rec.last_seen_wall_ms >= prev_wall);
        assert_eq!(rec.last_ping_seq, prev_seq);
        assert_eq!(rec.consecutive_ping_failures, 0);
        assert_eq!(rec.ping_count, prev_pings + 1);
    }

    // Repeat `/internal/workers/register` must NOT regress `last_seen_mono` or clear `ping_count`.
    let before_rereg = state.worker_liveness.read().unwrap().get(wid).unwrap().clone();
    let rereg_resp = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/register")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerRegisterRequest {
                    worker_id: wid.into(),
                    game_code: "a3".into(),
                    display_name: "A3 Traymon".into(),
                    app_id: APP_ID_A3,
                    identity: IDENTITY_A3.into(),
                    pid: 12345,
                    protocol_version: PROTOCOL_VERSION.into(),
                    readonly_probe: false,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(rereg_resp.status(), StatusCode::OK);
    {
        let lv = state.worker_liveness.read().unwrap();
        let after_rereg = lv.get(wid).unwrap();
        assert!(after_rereg.last_seen_mono >= before_rereg.last_seen_mono);
        assert!(after_rereg.last_seen_wall_ms >= before_rereg.last_seen_wall_ms);
        assert_eq!(after_rereg.ping_count, before_rereg.ping_count);
    }

    // 5. Stop pings and wait past TTL (420ms > 350ms): Watchdog MUST reap on schedule,
    //    revoke token, and reject late pings & heartbeats (zero resurrection).
    tokio::time::sleep(Duration::from_millis(420)).await;
    let reaped = run_watchdog_pass_once(&state).await;
    assert_eq!(reaped, 1, "stalled worker with stopped pings MUST be reaped after TTL");
    assert!(!state.managed_plugins.lock().unwrap().contains_key("a3"));
    assert!(!state.worker_tokens.read().unwrap().contains_key(wid));
    assert!(!state.worker_liveness.read().unwrap().contains_key(wid));

    let late_ping = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    seq: Some(999),
                    last_ping_rtt_ms: None,
                    consecutive_ping_failures: None,
                    last_ping_error_kind: None,
                    last_telemetry_lock_wait_ms: None,
                    last_telemetry_rtt_ms: None,
                    last_telemetry_status: None,
                    consecutive_telemetry_failures: None,
                    last_telemetry_error_kind: None,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(late_ping.status(), StatusCode::FORBIDDEN);

    let late_hb = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/heartbeat")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerHeartbeatRequest {
                    worker_id: wid.into(),
                    pid: 12345,
                    accounts: vec![],
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(late_hb.status(), StatusCode::FORBIDDEN);
    assert!(!state.workers.read().unwrap().get(wid).unwrap().alive);
}

#[tokio::test]
async fn ping_rejects_wrong_token_and_legacy_tbh_probe_heartbeat_stays_compatible() {
    use crate::ipc_api::run_watchdog_pass_once;
    use crate::state::ManagedPluginProcess;
    use platform_ipc::{
        WorkerHeartbeatRequest, WorkerManifest, WorkerPingRequest, WorkerRegisterRequest,
        PROTOCOL_VERSION,
    };
    use std::time::{Duration, Instant};

    let mut state_raw = Arc::try_unwrap(make_test_state(false))
        .ok()
        .expect("unique Arc");
    state_raw.lease_ttl_ms = 300;
    let state = Arc::new(state_raw);
    let mut ipc = build_ipc_router(Arc::clone(&state));

    let wid = "worker-tbh-probe-g1";
    let tok = "tok-tbh-legacy-compat";
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: tok.into(),
            game_code: "tbh-probe".into(),
            app_id: APP_ID_TBH,
            identity: IDENTITY_TBH.into(),
            market_app_id: None,
            readonly_probe: true,
        },
    );
    state.managed_plugins.lock().unwrap().insert(
        "tbh-probe".into(),
        ManagedPluginProcess {
            manifest: WorkerManifest {
                game_code: "tbh-probe".into(),
                display_name: "TBH Probe".into(),
                app_id: APP_ID_TBH,
                ticket_identity: IDENTITY_TBH.into(),
                market_app_id: None,
                market_context_id: None,
                executable: "worker-tbh-probe.exe".into(),
                sha256: "1".repeat(64),
                readonly_probe: true,
                protocol_version: PROTOCOL_VERSION.into(),
                bos_runtime: None,
                dko_runtime: None,
            },
            instance_id: wid.into(),
            pid: 54321,
            started_at_ms: CoreState::now_ms(),
            started_at_mono: Instant::now(),
            staged_exe: PathBuf::from("unused-tbh.exe"),
            proc_handle: None,
        },
    );

    // Register probe
    let reg = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/register")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(
                serde_json::to_string(&WorkerRegisterRequest {
                    worker_id: wid.into(),
                    game_code: "tbh-probe".into(),
                    display_name: "TBH Probe".into(),
                    app_id: APP_ID_TBH,
                    identity: IDENTITY_TBH.into(),
                    pid: 54321,
                    protocol_version: PROTOCOL_VERSION.into(),
                    readonly_probe: true,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(reg.status(), StatusCode::OK);

    // Wrong token on ping -> 403 INVALID_WORKER_TOKEN
    let bad_tok = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/ping")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", "wrong-token")
            .body(Body::from(
                serde_json::to_string(&WorkerPingRequest {
                    worker_id: wid.into(),
                    pid: 54321,
                    seq: Some(1),
                    last_ping_rtt_ms: None,
                    consecutive_ping_failures: None,
                    last_ping_error_kind: None,
                    last_telemetry_lock_wait_ms: None,
                    last_telemetry_rtt_ms: None,
                    last_telemetry_status: None,
                    consecutive_telemetry_failures: None,
                    last_telemetry_error_kind: None,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(bad_tok.status(), StatusCode::FORBIDDEN);

    // Send ONLY legacy `/internal/workers/heartbeat` (zero `/internal/workers/ping`) for >500ms (>300ms TTL)
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(520) {
        let hb = call_app(
            &mut ipc,
            HttpRequest::builder()
                .method(Method::POST)
                .uri("/internal/workers/heartbeat")
                .header(header::HOST, "127.0.0.1:19999")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-hub-worker-token", tok)
                .body(Body::from(
                    serde_json::to_string(&WorkerHeartbeatRequest {
                        worker_id: wid.into(),
                        pid: 54321,
                        accounts: vec![],
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(hb.status(), StatusCode::OK);
        assert_eq!(run_watchdog_pass_once(&state).await, 0);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    {
        let lv = state.worker_liveness.read().unwrap();
        let rec = lv.get(wid).unwrap();
        assert_eq!(rec.ping_count, 0);
        assert!(rec.telemetry_count >= 4);
    }

    // Stop legacy heartbeats -> during drift grace (skip_stale_reap=true) healthy worker is spared,
    // while once grace ends (skip_stale_reap=false) it is reaped on schedule.
    tokio::time::sleep(Duration::from_millis(380)).await;
    assert_eq!(
        crate::ipc_api::run_watchdog_pass_once_with_options(&state, true).await,
        0
    );
    assert_eq!(run_watchdog_pass_once(&state).await, 1);
}

#[tokio::test]
async fn ipc_supports_empty_or_null_ticket_identity_and_enforces_exact_scope_match() {
    let state = make_test_state(false);
    let mut ipc = build_ipc_router(Arc::clone(&state));
    const APP_ID_BOS: u32 = 5_367_810;
    let wid = "worker-bos-g1";
    let tok = "bos-empty-identity-token";
    let sid = "76561198000000001";

    state
        .broker
        .register_game(wid, APP_ID_BOS, "")
        .await
        .expect("register empty-identity game");
    state.worker_tokens.write().unwrap().insert(
        wid.into(),
        WorkerCap {
            token: tok.into(),
            game_code: "bos".into(),
            app_id: APP_ID_BOS,
            identity: String::new(),
            market_app_id: None,
            readonly_probe: true,
        },
    );

    // Register with JSON `"identity": null` succeeds and normalizes to `""`.
    let reg = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/workers/register")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(format!(
                r#"{{"workerId":"{wid}","gameCode":"bos","displayName":"BoS","appId":{APP_ID_BOS},"identity":null,"pid":4242,"protocolVersion":"hub-ipc-v1","readonlyProbe":true}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(reg.status(), StatusCode::OK);

    // Mismatched non-empty identity on presence/ticket MUST be rejected with 403 APP_SCOPE_MISMATCH.
    let bad_pres = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/acquire-presence")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(format!(
                r#"{{"workerId":"{wid}","steamId":"{sid}","appId":{APP_ID_BOS},"identity":"spoofed"}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(bad_pres.status(), StatusCode::FORBIDDEN);

    // Matching empty/null identity succeeds end-to-end for presence and WebApi ticket.
    let ok_pres = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/acquire-presence")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(format!(
                r#"{{"workerId":"{wid}","steamId":"{sid}","appId":{APP_ID_BOS},"identity":""}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(ok_pres.status(), StatusCode::OK);

    let ok_tkt = call_app(
        &mut ipc,
        HttpRequest::builder()
            .method(Method::POST)
            .uri("/internal/steam/ticket")
            .header(header::HOST, "127.0.0.1:19999")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-hub-worker-token", tok)
            .body(Body::from(format!(
                r#"{{"workerId":"{wid}","steamId":"{sid}","appId":{APP_ID_BOS},"identity":null,"ensureFreeLicense":false}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(ok_tkt.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(ok_tkt.into_body(), usize::MAX)
        .await
        .unwrap();
    let tkt_resp: platform_ipc::TicketLeaseResponse = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(tkt_resp.app_id, APP_ID_BOS);
    assert_eq!(tkt_resp.identity, "");
    assert!(!tkt_resp.ticket_b64.is_empty());
}

#[tokio::test]
async fn admin_claim_free_license_enforces_flag_and_releases_leases() {
    let base_state = make_test_state(false);
    let sid = base_state.accounts.read().unwrap()[0].steam_id.clone();

    // Seed a valid bos-probe manifest under test plugins_dir.
    let plugin_dir = base_state.plugins_dir.join("bos-probe");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    let exe_path = plugin_dir.join("worker-bos-probe.exe");
    std::fs::write(&exe_path, b"dummy-bos-probe").unwrap();
    let sha = platform_ipc::sha256_file(&exe_path).unwrap();
    std::fs::write(
        plugin_dir.join("worker.manifest.json"),
        serde_json::json!({
            "gameCode": "bos-probe",
            "displayName": "BoS Probe",
            "appId": 5367810u32,
            "ticketIdentity": serde_json::Value::Null,
            "marketAppId": serde_json::Value::Null,
            "marketContextId": serde_json::Value::Null,
            "executable": "worker-bos-probe.exe",
            "readonlyProbe": true,
            "protocolVersion": "hub-ipc-v1",
            "sha256": sha,
        })
        .to_string(),
    )
    .unwrap();

    // 1. Disabled flag -> 403 FREE_LICENSE_CLAIM_DISABLED
    let mut app_disabled = build_admin_router(Arc::clone(&base_state));
    let req_disabled = HttpRequest::builder()
        .method(Method::POST)
        .uri("/api/hub/plugins/bos-probe/claim-free-license")
        .header(header::HOST, "127.0.0.1:18775")
        .header(header::ORIGIN, "http://127.0.0.1:18775")
        .header("sec-fetch-site", "same-origin")
        .header("x-control-token", &base_state.control_token)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(format!(r#"{{"steamIds":["{sid}"]}}"#)))
        .unwrap();
    let resp_disabled = app_disabled.call(req_disabled).await.unwrap();
    assert_eq!(resp_disabled.status(), StatusCode::FORBIDDEN);
    drop(app_disabled);

    // 2. Enabled flag -> 200 OK, synthetic broker claims license and leaves zero active leases.
    let mut enabled_core = Arc::try_unwrap(base_state).unwrap_or_else(|_| panic!("single ref"));
    enabled_core.allow_free_license_claim = true;
    let enabled_state = Arc::new(enabled_core);
    let mut app_enabled = build_admin_router(Arc::clone(&enabled_state));
    let req_ok = HttpRequest::builder()
        .method(Method::POST)
        .uri("/api/hub/plugins/bos-probe/claim-free-license")
        .header(header::HOST, "127.0.0.1:18775")
        .header(header::ORIGIN, "http://127.0.0.1:18775")
        .header("sec-fetch-site", "same-origin")
        .header("x-control-token", &enabled_state.control_token)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(format!(r#"{{"steamIds":["{sid}"]}}"#)))
        .unwrap();
    let resp_ok = app_enabled.call(req_ok).await.unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let body_bytes = to_bytes(resp_ok.into_body(), usize::MAX).await.unwrap();
    let val: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(val["ok"], true);
    assert_eq!(val["appId"], 5367810);
    assert_eq!(val["succeeded"], 1);
    assert_eq!(val["failed"], 0);
    let snaps = enabled_state.broker.snapshot_sessions();
    let s = snaps.iter().find(|x| x.steam_id == sid).unwrap();
    assert_eq!(s.active_ticket_count, 0);
    assert!(s.active_app_ids.is_empty());
}

#[tokio::test]
async fn p2_steam_inventory_ipc_enforces_scope_and_context() {
    use serde_json::json;
    let state = make_test_state(false);
    let sid = state.accounts.read().unwrap()[0].steam_id.clone();
    let other_sid = state.accounts.read().unwrap()[1].steam_id.clone();
    let wid_bos = "worker-bos-g1".to_string();
    let tok_bos = "tok-bos-g1".to_string();
    state
        .broker
        .register_game(&wid_bos, platform_ipc::APP_ID_BOS, platform_ipc::IDENTITY_BOS)
        .await
        .unwrap();
    // Scope BoS worker strictly to `sid` (leaving `other_sid` out of scope).
    state
        .plugin_subsets
        .write()
        .unwrap()
        .insert("bos".into(), [sid.clone()].into_iter().collect());
    state.worker_tokens.write().unwrap().insert(
        wid_bos.clone(),
        WorkerCap {
            token: tok_bos.clone(),
            game_code: "bos".into(),
            app_id: platform_ipc::APP_ID_BOS,
            identity: platform_ipc::IDENTITY_BOS.into(),
            market_app_id: Some(platform_ipc::APP_ID_BOS),
            readonly_probe: false,
        },
    );

    let mut ipc = build_ipc_router(Arc::clone(&state));

    // 1. P2: Authorized BoS Steam Inventory query -> 200 OK
    let req_inv_ok = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/steam/inventory")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "steamId": sid,
                "appId": platform_ipc::APP_ID_BOS,
                "contextId": 2,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_inv_ok = ipc.call(req_inv_ok).await.unwrap();
    assert_eq!(resp_inv_ok.status(), StatusCode::OK);
    let inv_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp_inv_ok.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(inv_json["ok"], true);
    assert_eq!(inv_json["appId"], platform_ipc::APP_ID_BOS);
    assert_eq!(inv_json["contextId"], 2);
    assert_eq!(inv_json["itemJson"], "[]");

    // 2. P2: Cross-game inventory snooping (BoS querying A3 5045040) -> 403 APP_SCOPE_MISMATCH
    let req_inv_cross = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/steam/inventory")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "steamId": sid,
                "appId": platform_ipc::APP_ID_A3,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_inv_cross = ipc.call(req_inv_cross).await.unwrap();
    assert_eq!(resp_inv_cross.status(), StatusCode::FORBIDDEN);
    let cross_body =
        String::from_utf8_lossy(&to_bytes(resp_inv_cross.into_body(), usize::MAX).await.unwrap())
            .to_string();
    assert!(cross_body.contains("APP_SCOPE_MISMATCH"), "got {cross_body}");

    // 3. P2: Unsupported contextId=6 -> 400 UNSUPPORTED_INVENTORY_CONTEXT_ID
    let req_inv_ctx = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/steam/inventory")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "steamId": sid,
                "appId": platform_ipc::APP_ID_BOS,
                "contextId": 6,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_inv_ctx = ipc.call(req_inv_ctx).await.unwrap();
    assert_eq!(resp_inv_ctx.status(), StatusCode::BAD_REQUEST);

    // 4. P2: Out-of-scope account -> 403
    let req_inv_acct = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/steam/inventory")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "steamId": other_sid,
                "appId": platform_ipc::APP_ID_BOS,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_inv_acct = ipc.call(req_inv_acct).await.unwrap();
    assert_eq!(resp_inv_acct.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn p3_multi_appid_live_market_enqueue_and_price_isolation() {
    use serde_json::json;
    let mut raw_state = Arc::try_unwrap(make_test_state(true)).ok().unwrap();
    raw_state.enable_live_session = true;
    raw_state.enable_live_gameplay = true;
    raw_state.enable_live_market = true;
    raw_state.synthetic_gate_mode = false;
    let state = Arc::new(raw_state);

    let sid = state.accounts.read().unwrap()[0].steam_id.clone();
    let wid_bos = "worker-bos-g1".to_string();
    let tok_bos = "tok-bos-g1".to_string();
    state
        .plugin_subsets
        .write()
        .unwrap()
        .insert("bos".into(), [sid.clone()].into_iter().collect());
    state.worker_tokens.write().unwrap().insert(
        wid_bos.clone(),
        WorkerCap {
            token: tok_bos.clone(),
            game_code: "bos".into(),
            app_id: platform_ipc::APP_ID_BOS,
            identity: platform_ipc::IDENTITY_BOS.into(),
            market_app_id: Some(platform_ipc::APP_ID_BOS),
            readonly_probe: false,
        },
    );
    let mut ipc = build_ipc_router(Arc::clone(&state));

    // 1. P3: BoS worker enqueuing BoS 5367810 asset in live mode -> 200 OK
    let req_enq_bos = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/market/enqueue")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "steamId": sid,
                "appId": platform_ipc::APP_ID_BOS,
                "assetId": "9988776655",
                "marketHashName": "Mythril Blade",
                "targetPriceMinor": 250,
                "currency": 23,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_enq_bos = ipc.call(req_enq_bos).await.unwrap();
    assert_eq!(resp_enq_bos.status(), StatusCode::OK);
    let enq_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp_enq_bos.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(enq_json["ok"], true);
    assert_eq!(enq_json["key"], format!("{sid}:5367810:9988776655"));
    assert_eq!(enq_json["state"], "queued");

    // 2. P3: BoS price-snapshot must NOT leak A3 fallback snapshot or A3 strategy overrides
    *state.price_snapshot.write().unwrap() = Some(platform_ipc::PriceSnapshotResponse {
        app_id: platform_ipc::APP_ID_A3,
        currency_code: 1,
        updated_at_ms: 1_796_800_000_000,
        export_threshold_minor: 50,
        dynamic_anchor_item: Some("Experience Bread (King)".into()),
        prices: [("Mythic Egg".into(), 120)].into_iter().collect(),
        thin_market_keys: Vec::new(),
        raw_price_catalog_json: None,
        strategy_overrides: Some(platform_ipc::StrategyOverrides::default()),
    });
    let req_price_bos = HttpRequest::builder()
        .method(Method::POST)
        .uri("/internal/market/price-snapshot")
        .header(header::HOST, "127.0.0.1:19999")
        .header("x-hub-worker-token", &tok_bos)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workerId": wid_bos,
                "appId": platform_ipc::APP_ID_BOS,
            })
            .to_string(),
        ))
        .unwrap();
    let resp_price_bos = ipc.call(req_price_bos).await.unwrap();
    assert_eq!(resp_price_bos.status(), StatusCode::OK);
    let p_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp_price_bos.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(p_json["appId"], platform_ipc::APP_ID_BOS);
    assert!(p_json["prices"].as_object().unwrap().is_empty());
    assert!(p_json["strategyOverrides"].is_null());
}

#[test]
fn presence_recovery_rate_limit_uses_long_backoff() {
    use crate::state::compute_presence_recovery_delay_ms;

    let d1 = compute_presence_recovery_delay_ms(
        "broker remote failure stage=logon result=84 (RateLimitExceeded)",
        1,
    );
    assert!(
        (15 * 60 * 1_000..=17 * 60 * 1_000).contains(&d1),
        "first RateLimitExceeded backoff should be 15m + <=10% jitter, got {d1}"
    );
    let d2 = compute_presence_recovery_delay_ms(
        "broker remote failure stage=logon result=84 (RateLimitExceeded)",
        2,
    );
    assert!(
        (30 * 60 * 1_000..=33 * 60 * 1_000).contains(&d2),
        "repeated RateLimitExceeded backoff should be 30m + <=10% jitter, got {d2}"
    );
    let d_net = compute_presence_recovery_delay_ms(
        "broker remote failure stage=connect result=0 (disconnected:remote_or_transport)",
        1,
    );
    assert!(
        (10_000..=12_500).contains(&d_net),
        "normal transport failure keeps short exponential backoff, got {d_net}"
    );
}
