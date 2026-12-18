//! Loopback mock-server integration and fail-closed safety tests for `dko-backend`.

use crate::{
    ActOutcome, DkoBackendClient, DkoBackendConfig, DkoBackendError, LocalProxyEndpoint, OpOutcome,
    Segment,
};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use dko_protocol::constants::{
    DEFAULT_BUILD, DEFAULT_CLIENT_HASH, DEFAULT_SERVER_URL, DEFAULT_TERMS_VER,
};
use dko_protocol::wire::ActRequest;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Default)]
struct MockServerState {
    auth_hits: AtomicUsize,
    terms_hits: AtomicUsize,
    select_hits: AtomicUsize,
    sync_hits: AtomicUsize,
    act_hits: AtomicUsize,
    op_hits: AtomicUsize,
    resync_hits: AtomicUsize,
    trade_hits: AtomicUsize,
    leave_hits: AtomicUsize,
}

fn sample_select_json(slot: i64, seq: u64, tick: u64) -> Value {
    json!({
        "slot": slot,
        "state": { "tick": tick, "gold": 500, "inv": [] },
        "now": 1796980000,
        "seq": seq,
        "seeds": { "0": 1000003, "1": 1007922 },
        "holds": { "42": 300 },
        "standing": { "strikes": 0, "next_ban": 0 }
    })
}

async fn spawn_mock_server(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{addr}")
}

fn loopback_config(base_url: String) -> DkoBackendConfig {
    DkoBackendConfig {
        server_base_url: base_url,
        allow_loopback: true,
        allow_gameplay_writes: true,
        allow_export_ops: true,
        allow_char_delete: false,
        request_timeout_ms: 2_000,
        op_timeout_ms: 2_000,
        ..DkoBackendConfig::default()
    }
}

fn sample_segment(seq: u64) -> Segment {
    Segment {
        seq,
        from: 0,
        to: 150,
        pk: vec![],
        inputs: vec![],
        h: "0.0.0".to_string(),
        hp: BTreeMap::new(),
        t: Some(json!({"rng": 1, "rng3": 2})),
        hf: None,
    }
}

#[test]
fn live_config_enforces_proxy_and_https_allowlist() {
    // Missing proxy in live mode -> ProxyRequired.
    let cfg = DkoBackendConfig::default();
    assert!(matches!(
        DkoBackendClient::new(cfg),
        Err(DkoBackendError::ProxyRequired)
    ));

    // Disallowed host in live mode -> InvalidConfig.
    let bad_host = DkoBackendConfig {
        server_base_url: "https://evil.example.com".into(),
        proxy: Some(LocalProxyEndpoint::loopback(18080, None, None)),
        ..DkoBackendConfig::default()
    };
    assert!(matches!(
        DkoBackendClient::new(bad_host),
        Err(DkoBackendError::InvalidConfig(_))
    ));

    // Loopback disallowed when allow_loopback == false.
    let bad_loopback = DkoBackendConfig {
        server_base_url: "http://127.0.0.1:8787".into(),
        allow_loopback: false,
        proxy: Some(LocalProxyEndpoint::loopback(18080, None, None)),
        ..DkoBackendConfig::default()
    };
    assert!(matches!(
        DkoBackendClient::new(bad_loopback),
        Err(DkoBackendError::InvalidConfig(_))
    ));

    // Valid live HTTPS URL + per-account proxy succeeds.
    let ok_live = DkoBackendConfig {
        server_base_url: DEFAULT_SERVER_URL.into(),
        allow_loopback: false,
        proxy: Some(
            LocalProxyEndpoint::from_uri(
                "socks5h://user1:secretpw@127.0.0.1:18081",
                None,
                None,
            )
            .expect("parse socks5h proxy"),
        ),
        ..DkoBackendConfig::default()
    };
    let dbg_str = format!("{:?}", ok_live.proxy.as_ref().unwrap());
    assert!(!dbg_str.contains("secretpw"));
    assert!(dbg_str.contains("has_password: true"));
    assert!(DkoBackendClient::new(ok_live).is_ok());
}

#[tokio::test]
async fn fail_closed_write_gates_and_forbidden_ops() {
    let state = Arc::new(MockServerState::default());
    let st_for_op = Arc::clone(&state);
    let router = Router::new().route(
        "/op",
        post(move || {
            let s = Arc::clone(&st_for_op);
            async move {
                s.op_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(sample_select_json(0, 1, 10)))
            }
        }),
    );
    let base = spawn_mock_server(router).await;

    // 1. Read-only client blocks all gameplay/export writes pre-send.
    let mut ro = DkoBackendClient::new(DkoBackendConfig {
        server_base_url: base.clone(),
        allow_loopback: true,
        allow_gameplay_writes: false,
        allow_export_ops: false,
        ..DkoBackendConfig::default()
    })
    .unwrap();
    ro.set_token("tok_ro");
    assert!(matches!(
        ro.accept_terms(DEFAULT_TERMS_VER).await,
        Err(DkoBackendError::GameplayWritesDisabled)
    ));
    assert!(matches!(
        ro.char_select(0).await,
        Err(DkoBackendError::GameplayWritesDisabled)
    ));
    assert!(matches!(
        ro.sync(&[sample_segment(0)]).await,
        Err(DkoBackendError::GameplayWritesDisabled)
    ));
    assert!(matches!(
        ro.op_steam_sync(10, &json!({}), "aabbccddeeff-1").await,
        Err(DkoBackendError::GameplayWritesDisabled)
    ));
    assert!(matches!(
        ro.op_auction_upload(10, &json!({}), "aabbccddeeff-2", 99).await,
        Err(DkoBackendError::GameplayWritesDisabled)
    ));

    // 2. Gameplay-writes client without export flag still blocks auction/th ops and char_delete.
    let mut gp = DkoBackendClient::new(DkoBackendConfig {
        server_base_url: base.clone(),
        allow_loopback: true,
        allow_gameplay_writes: true,
        allow_export_ops: false,
        allow_char_delete: false,
        ..DkoBackendConfig::default()
    })
    .unwrap();
    gp.set_token("tok_gp");
    assert!(matches!(
        gp.op_auction_upload(10, &json!({}), "aabbccddeeff-3", 99).await,
        Err(DkoBackendError::ExportOpsDisabled)
    ));
    assert!(matches!(
        gp.op_th_list(10, &json!({}), "aabbccddeeff-4", 99, 10_000, "gold", "fix", 0, 0)
            .await,
        Err(DkoBackendError::TradeHouseOpsDisabled)
    ));
    assert!(matches!(
        gp.op_th_cancel(10, &json!({}), "aabbccddeeff-4c", 77).await,
        Err(DkoBackendError::TradeHouseOpsDisabled)
    ));
    assert!(matches!(
        gp.op_th_collect(10, &json!({}), "aabbccddeeff-4d").await,
        Err(DkoBackendError::TradeHouseOpsDisabled)
    ));
    // Enabling TradeHouse ops MUST NOT unlock Steam auction_upload (and vice versa).
    let mut th_only = DkoBackendClient::new(DkoBackendConfig {
        server_base_url: base.clone(),
        allow_loopback: true,
        allow_gameplay_writes: true,
        allow_export_ops: false,
        allow_trade_house_ops: true,
        allow_char_delete: false,
        ..DkoBackendConfig::default()
    })
    .unwrap();
    th_only.set_token("tok_th");
    assert!(matches!(
        th_only
            .op_auction_upload(10, &json!({}), "aabbccddeeff-4e", 99)
            .await,
        Err(DkoBackendError::ExportOpsDisabled)
    ));
    assert!(matches!(
        th_only
            .op_th_list(10, &json!({}), "aabbccddeeff-4f", 99, 10_000, "gold", "fix", 24, 0)
            .await,
        Err(DkoBackendError::InvalidArgument(_))
    ));
    assert!(matches!(
        gp.char_delete(0).await,
        Err(DkoBackendError::CharDeleteDisabled)
    ));

    // 3. Even full-access client unconditionally blocks ForbiddenOp & empty rid pre-send.
    let mut full = DkoBackendClient::new(loopback_config(base)).unwrap();
    full.set_token("tok_full");
    for forbidden in ["shop_buy", "shop_txn", "shop_done", "dev"] {
        assert!(matches!(
            full.op(forbidden, 10, &json!({}), "aabbccddeeff-5", Map::new())
                .await,
            Err(DkoBackendError::ForbiddenOp { .. })
        ));
    }
    assert!(matches!(
        full.op_auction_upload(10, &json!({}), "   ", 99).await,
        Err(DkoBackendError::EmptyRid)
    ));
    assert!(matches!(
        full.act(&ActRequest {
            segments: vec![],
            tick: 10,
            intent: json!({"a": "upgrade", "id": 1}),
            rid: "".into(),
        })
        .await,
        Err(DkoBackendError::EmptyRid)
    ));
    assert_eq!(state.op_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn full_happy_path_session_sync_act_op_resync() {
    let state = Arc::new(MockServerState::default());

    let router = Router::new()
        .route(
            "/auth/session",
            post(|State(st): State<Arc<MockServerState>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                st.auth_hits.fetch_add(1, Ordering::SeqCst);
                assert!(headers.get("authorization").is_none());
                assert_eq!(body["build"], DEFAULT_BUILD);
                assert_eq!(body["ck"], DEFAULT_CLIENT_HASH);
                assert_eq!(body["ticket"], "deadbeef");
                (
                    StatusCode::OK,
                    Json(json!({
                        "token": "bearer_tok_123",
                        "steam_id": "76561198000000001",
                        "chars": [{"slot": 0, "cls": "warrior", "name": "Hero", "lvl": 12}],
                        "market": true,
                        "trade": true,
                        "dev": false,
                        "terms": 0,
                        "terms_ver": DEFAULT_TERMS_VER,
                        "shop": {"stars": 50, "unlocks": {"market": true}},
                        "pt": {}
                    })),
                )
            }),
        )
        .route(
            "/auth/terms",
            post(|State(st): State<Arc<MockServerState>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                st.terms_hits.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    headers.get("authorization").and_then(|v| v.to_str().ok()),
                    Some("Bearer bearer_tok_123")
                );
                assert_eq!(body["v"], DEFAULT_TERMS_VER);
                (StatusCode::OK, Json(json!({ "terms": DEFAULT_TERMS_VER, "terms_ver": DEFAULT_TERMS_VER })))
            }),
        )
        .route(
            "/char/select",
            post(|State(st): State<Arc<MockServerState>>, Json(body): Json<Value>| async move {
                st.select_hits.fetch_add(1, Ordering::SeqCst);
                assert_eq!(body["slot"], 0);
                (StatusCode::OK, Json(sample_select_json(0, 1, 0)))
            }),
        )
        .route(
            "/sync",
            post(|State(st): State<Arc<MockServerState>>, Json(body): Json<Value>| async move {
                st.sync_hits.fetch_add(1, Ordering::SeqCst);
                assert_eq!(body["segments"].as_array().unwrap().len(), 1);
                (
                    StatusCode::OK,
                    Json(json!({
                        "acks": [{
                            "seq": 1,
                            "seeds": { "2": 2003344 },
                            "packet": { "id": 7001, "gids": ["bless:kindling"] }
                        }],
                        "wait_ms": 1200,
                        "holds": { "42": 240 },
                        "standing": { "strikes": 0, "next_ban": 0 }
                    })),
                )
            }),
        )
        .route(
            "/act",
            post(|State(st): State<Arc<MockServerState>>, Json(body): Json<Value>| async move {
                st.act_hits.fetch_add(1, Ordering::SeqCst);
                assert_eq!(body["rid"], "aabbccddeeff-1");
                assert_eq!(body["intent"]["a"], "upgrade");
                (
                    StatusCode::OK,
                    Json(json!({
                        "acks": [],
                        "wait_ms": 0,
                        "roll": 778899,
                        "h": "1.2.3"
                    })),
                )
            }),
        )
        .route(
            "/op",
            post(|State(st): State<Arc<MockServerState>>, Json(body): Json<Value>| async move {
                st.op_hits.fetch_add(1, Ordering::SeqCst);
                // Verify caller-controlled `args` could not spoof protocol fields.
                assert_eq!(body["op"], "auction_upload");
                assert_eq!(body["rid"], "aabbccddeeff-2");
                assert_eq!(body["tick"], 150);
                assert_eq!(body["id"], 42);
                (StatusCode::OK, Json(sample_select_json(0, 3, 150)))
            }),
        )
        .route(
            "/trade",
            post(|State(st): State<Arc<MockServerState>>| async move {
                st.trade_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "rows": [{"lid": 1, "price": 500}],
                        "total": 1,
                        "page": 0,
                        "pages": 1,
                        "mine": [],
                        "bids": [],
                        "box": {"gold": 0, "stars": 0, "items": [], "log": []}
                    })),
                )
            }),
        )
        .route(
            "/resync",
            post(|State(st): State<Arc<MockServerState>>| async move {
                st.resync_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(sample_select_json(0, 3, 150)))
            }),
        )
        .route(
            "/char/leave",
            post(|State(st): State<Arc<MockServerState>>| async move {
                st.leave_hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({ "chars": [{"slot": 0}] })))
            }),
        )
        .with_state(Arc::clone(&state));

    let base = spawn_mock_server(router).await;
    let mut client = DkoBackendClient::new(loopback_config(base)).unwrap();

    let sess = client.auth_session(&[0xde, 0xad, 0xbe, 0xef]).await.unwrap();
    assert_eq!(sess.steam_id, "76561198000000001");
    assert!(client.has_token());

    let terms = client.accept_terms(DEFAULT_TERMS_VER).await.unwrap();
    assert_eq!(terms.terms, DEFAULT_TERMS_VER);

    let sel = client.char_select(0).await.unwrap();
    assert_eq!(sel.seq, 1);

    let ack = client.sync(&[sample_segment(1)]).await.unwrap();
    assert_eq!(ack.acks.len(), 1);
    assert_eq!(ack.acks[0].packet.as_ref().unwrap().id, 7001);
    assert_eq!(ack.wait_ms, Some(1200));

    let act_out = client
        .act(&ActRequest {
            segments: vec![],
            tick: 150,
            intent: json!({"a": "upgrade", "id": 1}),
            rid: "aabbccddeeff-1".into(),
        })
        .await
        .unwrap();
    match act_out {
        ActOutcome::Applied { response } => {
            assert_eq!(response.roll, 778899);
            assert_eq!(response.h, "1.2.3");
        }
        other => panic!("expected Applied, got {other:?}"),
    }

    // Attempt to spoof `op`/`rid` via args map -> client must overwrite them.
    let mut spoof_args = Map::new();
    spoof_args.insert("id".into(), json!(42));
    spoof_args.insert("op".into(), json!("dev"));
    spoof_args.insert("rid".into(), json!("spoofed"));
    let op_out = client
        .op(
            "auction_upload",
            150,
            &json!({"rng": 10, "rng3": 20}),
            "aabbccddeeff-2",
            spoof_args,
        )
        .await
        .unwrap();
    match op_out {
        OpOutcome::Adopted { response } => {
            assert_eq!(response.seq, 3);
            assert_eq!(response.slot, 0);
        }
        other => panic!("expected Adopted, got {other:?}"),
    }

    let trade = client.trade_view(&json!({"page": 0})).await.unwrap();
    assert_eq!(trade.total, 1);
    let resynced = client.resync().await.unwrap();
    assert_eq!(resynced.seq, 3);
    let left = client.char_leave().await.unwrap();
    assert_eq!(left.chars.len(), 1);

    assert_eq!(state.auth_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.terms_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.select_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.sync_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.act_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.op_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.trade_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.resync_hits.load(Ordering::SeqCst), 1);
    assert_eq!(state.leave_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn blocked_unknown_zero_resend_on_op_timeout_and_5xx_and_act_5xx() {
    let op_timeout_hits = Arc::new(AtomicUsize::new(0));
    let op_503_hits = Arc::new(AtomicUsize::new(0));
    let act_502_hits = Arc::new(AtomicUsize::new(0));

    let h1 = Arc::clone(&op_timeout_hits);
    let router_timeout = Router::new().route(
        "/op",
        post(move || {
            let h = Arc::clone(&h1);
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(600)).await;
                (StatusCode::OK, Json(sample_select_json(0, 9, 999)))
            }
        }),
    );
    let base_timeout = spawn_mock_server(router_timeout).await;
    let mut cfg_timeout = loopback_config(base_timeout);
    cfg_timeout.op_timeout_ms = 150;
    let mut client_timeout = DkoBackendClient::new(cfg_timeout).unwrap();
    client_timeout.set_token("tok");

    let out = client_timeout
        .op_auction_upload(150, &json!({"rng": 1}), "rid-timeout-1", 77)
        .await
        .expect("timeout must map to Ok(BlockedUnknown), not Err");
    assert!(matches!(
        out,
        OpOutcome::BlockedUnknown { ref op, ref rid, .. }
            if op == "auction_upload" && rid == "rid-timeout-1"
    ));
    // Give any hypothetical hidden retry time to fire; hit count MUST stay strictly 1.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(op_timeout_hits.load(Ordering::SeqCst), 1);

    let h2 = Arc::clone(&op_503_hits);
    let h3 = Arc::clone(&act_502_hits);
    let router_5xx = Router::new()
        .route(
            "/op",
            post(move || {
                let h = Arc::clone(&h2);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({ "error": "upstream_timeout" })),
                    )
                }
            }),
        )
        .route(
            "/act",
            post(move || {
                let h = Arc::clone(&h3);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({ "error": "bad_gateway" })),
                    )
                }
            }),
        );
    let base_5xx = spawn_mock_server(router_5xx).await;
    let mut client_5xx = DkoBackendClient::new(loopback_config(base_5xx)).unwrap();
    client_5xx.set_token("tok");

    let op_out = client_5xx
        .op_auction_upload(150, &json!({"rng": 1}), "rid-503-1", 77)
        .await
        .unwrap();
    assert!(op_out.is_blocked_unknown());
    assert_eq!(op_503_hits.load(Ordering::SeqCst), 1);

    let act_out = client_5xx
        .act(&ActRequest {
            segments: vec![],
            tick: 150,
            intent: json!({"a": "forge", "slot": "weapon"}),
            rid: "rid-act-502".into(),
        })
        .await
        .unwrap();
    assert!(act_out.is_blocked_unknown());
    assert_eq!(act_502_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resync_and_explicit_4xx_rejection_distinguished_from_blocked_unknown() {
    let router = Router::new()
        .route(
            "/act",
            post(|| async {
                (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "acks": [],
                        "rejected": { "reason": "hash_mismatch" },
                        "resync": sample_select_json(0, 7, 300)
                    })),
                )
            }),
        )
        .route(
            "/op",
            post(|Json(body): Json<Value>| async move {
                if body["id"] == 1 {
                    (
                        StatusCode::CONFLICT,
                        Json(json!({ "error": "busy" })),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "rejected": { "reason": "seq_mismatch" },
                            "resync": sample_select_json(0, 8, 450)
                        })),
                    )
                }
            }),
        );
    let base = spawn_mock_server(router).await;
    let mut client = DkoBackendClient::new(loopback_config(base)).unwrap();
    client.set_token("tok");

    let act_out = client
        .act(&ActRequest {
            segments: vec![],
            tick: 150,
            intent: json!({"a": "upgrade", "id": 1}),
            rid: "rid-act-resync".into(),
        })
        .await
        .unwrap();
    assert!(matches!(
        act_out,
        ActOutcome::Resync { ref reason, ref resync, .. }
            if reason == "hash_mismatch" && resync.seq == 7
    ));

    let op_busy = client
        .op_auction_upload(150, &json!({"rng": 1}), "rid-op-busy", 1)
        .await
        .unwrap();
    assert!(matches!(
        op_busy,
        OpOutcome::Rejected { status: 409, ref code, .. } if code == "busy"
    ));

    let op_resync = client
        .op_auction_upload(150, &json!({"rng": 1}), "rid-op-resync", 2)
        .await
        .unwrap();
    assert!(matches!(
        op_resync,
        OpOutcome::Resync { ref reason, ref resync }
            if reason == "seq_mismatch" && resync.seq == 8
    ));
}

#[tokio::test]
async fn error_classification_queue_rate_limit_ban_outdated_session() {
    let router = Router::new()
        .route(
            "/auth/session",
            post(|Json(body): Json<Value>| async move {
                match body["ticket"].as_str().unwrap_or("") {
                    "aa" => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({ "error": "queue", "pos": 42, "eta_s": 90, "retry_s": 12 })),
                    ),
                    "bb" => (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "error": "banned", "permanent": false, "remaining": 3600, "case": "CASE-7" })),
                    ),
                    "cc" => (
                        StatusCode::UPGRADE_REQUIRED,
                        Json(json!({ "error": "client_outdated" })),
                    ),
                    _ => (
                        StatusCode::TOO_MANY_REQUESTS,
                        Json(json!({ "error": "rate_limited" })),
                    ),
                }
            }),
        )
        .route(
            "/resync",
            post(|headers: HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth.contains("replaced") {
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({ "error": "session_replaced" })),
                    )
                } else if auth.contains("nochar") {
                    (StatusCode::CONFLICT, Json(json!({ "error": "no_char" })))
                } else {
                    (StatusCode::UNAUTHORIZED, Json(json!({ "error": "session" })))
                }
            }),
        );

    let base = spawn_mock_server(router).await;
    let mut client = DkoBackendClient::new(loopback_config(base)).unwrap();

    let err_q = client.auth_session_hex("aa").await.unwrap_err();
    assert!(matches!(
        err_q,
        DkoBackendError::Queue { pos: 42, eta_s: 90, retry_s: 12 }
    ));
    assert!(err_q.is_retryable_transient());
    assert_eq!(err_q.retry_delay_secs(), Some(12));

    let err_ban = client.auth_session_hex("bb").await.unwrap_err();
    assert!(matches!(
        err_ban,
        DkoBackendError::Banned { permanent: false, remaining_s: 3600, ref case_id }
            if case_id == "CASE-7"
    ));
    assert!(err_ban.is_hard_stop());

    let err_ver = client.auth_session_hex("cc").await.unwrap_err();
    assert!(matches!(err_ver, DkoBackendError::ClientOutdated { .. }));
    assert!(err_ver.is_hard_stop());

    let err_rl = client.auth_session_hex("dd").await.unwrap_err();
    assert!(matches!(err_rl, DkoBackendError::RateLimited { .. }));
    assert!(err_rl.is_retryable_transient());

    client.set_token("tok_replaced");
    let err_rep = client.resync().await.unwrap_err();
    assert!(matches!(err_rep, DkoBackendError::SessionReplaced));
    assert!(err_rep.is_hard_stop());

    client.set_token("tok_expired");
    let err_exp = client.resync().await.unwrap_err();
    assert!(matches!(err_exp, DkoBackendError::SessionExpired { .. }));
    assert!(err_exp.requires_reauth());

    client.set_token("tok_nochar");
    let err_nc = client.resync().await.unwrap_err();
    assert!(matches!(err_nc, DkoBackendError::NoChar));
}

#[tokio::test]
async fn redirects_are_never_followed_and_map_to_blocked_unknown_on_writes() {
    let redirect_target_hits = Arc::new(AtomicUsize::new(0));
    let target_hits_clone = Arc::clone(&redirect_target_hits);

    let router = Router::new()
        .route(
            "/op",
            post(|| async {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [("location", "/evil-target")],
                    Json(json!({})),
                )
            }),
        )
        .route(
            "/evil-target",
            post(move || {
                let h = Arc::clone(&target_hits_clone);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, Json(sample_select_json(0, 1, 1)))
                }
            }),
        );
    let base = spawn_mock_server(router).await;
    let mut client = DkoBackendClient::new(loopback_config(base)).unwrap();
    client.set_token("tok");

    let out = client
        .op_auction_upload(10, &json!({"rng": 1}), "rid-redir-1", 42)
        .await
        .unwrap();
    assert!(out.is_blocked_unknown());
    assert_eq!(redirect_target_hits.load(Ordering::SeqCst), 0);

    // Also verify allow_host_tun opt-in works while default remains ProxyRequired.
    let tun_cfg = DkoBackendConfig {
        allow_host_tun: true,
        ..DkoBackendConfig::default()
    };
    assert!(DkoBackendClient::new(tun_cfg).is_ok());
}
