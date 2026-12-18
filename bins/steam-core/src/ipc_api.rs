use crate::auth::ct_eq_str;
use crate::state::{CoreState, WorkerLivenessRecord};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use platform_gate::{GateError, MarketItemState};
use platform_ipc::{
    DkoSimStepRequest, DkoSimStepResponse, GateReport429Request, MarketEnqueueRequest,
    MarketEnqueueResponse, PresenceLeaseRequest, PresenceLeaseResponse, PriceSnapshotRequest,
    PriceSnapshotResponse, ProxyLeaseRequest, ProxyLeaseResponse, ProxyReportTransportErrorRequest,
    ProxyReportTransportErrorResponse, ReleaseClientRequest, ReleaseClientResponse,
    ReleaseTicketRequest, TbhReadonlyProbeRequest, TbhReadonlyProbeResponse, TicketLeaseRequest,
    TicketLeaseResponse, WorkerHeartbeatRequest, WorkerPingRequest, WorkerPingResponse,
    WorkerRegisterRequest, WorkerRegisterResponse, WorkerSummaryView, PROTOCOL_VERSION,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// End-to-end absolute budget for `/internal/presence/acquire` and `/internal/ticket`, leaving
/// 7s response-delivery headroom inside Worker's 55s `IPC_CM_TICKET_TIMEOUT_SECS`.
pub(crate) const IPC_ACQUIRE_DEADLINE: Duration = Duration::from_secs(48);

pub(crate) fn spawn_supervised_release_game(
    state: Arc<CoreState>,
    worker_id: String,
    steam_id: String,
    app_id: u32,
    initial_rev: i64,
) {
    let initial_epoch = state.broker.process_epoch();
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(100);
        for attempt in 0..10 {
            if state.broker.process_epoch() > initial_epoch || state.broker.is_eof() {
                return;
            }
            if state.is_worker_still_authorized(&worker_id, &steam_id) {
                return;
            }
            let acct_lock = state.cm_connect_lock_for(&steam_id);
            let _acct_guard = acct_lock.lock().await;
            if state.broker.process_epoch() > initial_epoch || state.broker.is_eof() {
                return;
            }
            if state.is_worker_still_authorized(&worker_id, &steam_id) {
                return;
            }
            let cur_rev = state.active_network_revision(&steam_id);
            let effective_rev = if cur_rev > 0 { cur_rev } else { initial_rev };
            let res = tokio::time::timeout(
                Duration::from_secs(5),
                state
                    .broker
                    .release_game(&worker_id, &steam_id, app_id, effective_rev),
            )
            .await;
            drop(_acct_guard);
            match res {
                Ok(Ok(_)) => return,
                Ok(Err(e)) => {
                    eprintln!(
                        "[steam-core-ipc] supervised release_game retry {}/10 failed for ({worker_id}, {steam_id}, {app_id}): {e}",
                        attempt + 1
                    );
                }
                Err(_) => {
                    eprintln!(
                        "[steam-core-ipc] supervised release_game retry {}/10 timed out for ({worker_id}, {steam_id}, {app_id})",
                        attempt + 1
                    );
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(2));
        }
    });
}

pub(crate) async fn internal_register(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<WorkerRegisterRequest>,
) -> Result<Json<WorkerRegisterResponse>, (StatusCode, Json<Value>)> {
    if req.protocol_version != PROTOCOL_VERSION {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "PROTOCOL_VERSION_MISMATCH" })),
        ));
    }
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    if req.game_code != cap.game_code
        || req.app_id != cap.app_id
        || req.identity != cap.identity
        || req.readonly_probe != cap.readonly_probe
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_IDENTITY_MISMATCH" })),
        ));
    }
    let now = CoreState::now_ms();
    let mut assigned = state.accounts_for_plugin(&cap.game_code, cap.readonly_probe);
    if let Some(ref panel) = state.panel {
        let panel_clone = Arc::clone(panel);
        let mut to_enrich = assigned;
        assigned = tokio::task::spawn_blocking(move || {
            for acc in &mut to_enrich {
                if let Some((port, label, exit_ip)) =
                    panel_clone.daemon().resolve_account_local_proxy(&acc.steam_id)
                {
                    if port > 0 {
                        acc.local_proxy_port = port;
                    }
                    if !label.is_empty() {
                        acc.proxy_label = label;
                    }
                    if !exit_ip.is_empty() {
                        acc.proxy_exit_ip = exit_ip;
                    }
                }
            }
            to_enrich
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    }
    // Re-verify worker token AFTER async proxy enrichment so a concurrent unload/watchdog reap
    // can NEVER be resurrected as `alive: true` by a late register completion.
    {
        let tokens = state.worker_tokens.read().unwrap();
        if !tokens.contains_key(&req.worker_id) {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "WORKER_REVOKED" })),
            ));
        }
        let mut workers = state.workers.write().unwrap();
        let mut liveness = state.worker_liveness.write().unwrap();
        // Capture timestamps INSIDE the locks so repeat registration can never move
        // `last_seen_mono` / `last_heartbeat_ms` backward or wipe existing ping counters.
        let now_mono = Instant::now();
        let now_wall = CoreState::now_ms().max(now);
        let prev_hb_ms = workers
            .get(&req.worker_id)
            .map(|w| w.last_heartbeat_ms)
            .unwrap_or(0);
        workers.insert(
            req.worker_id.clone(),
            WorkerSummaryView {
                worker_id: req.worker_id.clone(),
                game_code: cap.game_code,
                display_name: req.display_name,
                app_id: cap.app_id,
                identity: cap.identity,
                readonly_probe: cap.readonly_probe,
                pid: req.pid,
                alive: true,
                last_heartbeat_ms: prev_hb_ms.max(now_wall),
                assigned_count: assigned.len(),
                running_count: 0,
                error_count: 0,
                accounts: BTreeMap::new(),
            },
        );
        liveness
            .entry(req.worker_id.clone())
            .and_modify(|existing| {
                existing.pid = req.pid;
                existing.alive = true;
                if now_mono > existing.last_seen_mono {
                    existing.last_seen_mono = now_mono;
                }
                existing.last_seen_wall_ms = existing.last_seen_wall_ms.max(now_wall);
            })
            .or_insert_with(|| WorkerLivenessRecord::new_registered(req.pid, now_mono, now_wall));
    }
    state.sync_workers_to_panel_snapshot();
    Ok(Json(WorkerRegisterResponse {
        ok: true,
        worker_id: req.worker_id,
        heartbeat_interval_ms: 1_500,
        lease_ttl_ms: state.lease_ttl_ms,
        assigned_accounts: assigned,
    }))
}

/// Lightweight authenticated liveness ping endpoint (`POST /internal/workers/ping`).
/// Decoupled from `workers` (211-account telemetry map), `accounts_for_plugin`, and panel
/// snapshot projection so heavy telemetry or panel lock contention can NEVER stall liveness.
/// Only updates already-registered, non-revoked worker instances (never creates entries).
pub(crate) async fn internal_ping(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<WorkerPingRequest>,
) -> Result<Json<WorkerPingResponse>, (StatusCode, Json<Value>)> {
    let start = Instant::now();
    let got = headers
        .get("x-hub-worker-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let now_wall = CoreState::now_ms();
    let now_mono = Instant::now();

    let (ping_count, lock_elapsed_ms) = {
        let tokens = state.worker_tokens.read().unwrap();
        let Some(cap) = tokens.get(&req.worker_id) else {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "UNKNOWN_WORKER_ID" })),
            ));
        };
        if !ct_eq_str(got, &cap.token) {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "INVALID_WORKER_TOKEN" })),
            ));
        }
        let mut liveness = state.worker_liveness.write().unwrap();
        let Some(entry) = liveness.get_mut(&req.worker_id) else {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": "WORKER_NOT_REGISTERED" })),
            ));
        };
        if !entry.alive {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "WORKER_REVOKED" })),
            ));
        }
        entry.record_ping(&req, now_mono, now_wall);
        (entry.ping_count, start.elapsed().as_millis() as u64)
    };

    if lock_elapsed_ms >= 1_000 {
        eprintln!(
            "[steam-core-ipc] slow ping worker={} pid={} seq={:?} ping_count={} core_ms={}",
            req.worker_id, req.pid, req.seq, ping_count, lock_elapsed_ms
        );
    }

    Ok(Json(WorkerPingResponse {
        ok: true,
        now_ms: now_wall,
    }))
}

pub(crate) async fn internal_heartbeat(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<WorkerHeartbeatRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let t0 = Instant::now();
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    let allowed_sids: BTreeSet<String> = state
        .accounts_for_plugin(&cap.game_code, cap.readonly_probe)
        .into_iter()
        .map(|a| a.steam_id)
        .collect();
    let incoming_count = req.accounts.len();
    let filtered: Vec<_> = req
        .accounts
        .into_iter()
        .filter(|a| allowed_sids.contains(&a.steam_id))
        .collect();
    let filter_ms = t0.elapsed().as_millis() as u64;

    let t_lock = Instant::now();
    let now = CoreState::now_ms();
    let now_mono = Instant::now();
    {
        // Re-verify token under lock so a slow telemetry report racing with unload/revocation
        // can NEVER resurrect `alive = true` or renew liveness after revocation.
        let tokens = state.worker_tokens.read().unwrap();
        if !tokens.contains_key(&req.worker_id) {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "WORKER_REVOKED" })),
            ));
        }
        let mut map = state.workers.write().unwrap();
        let Some(entry) = map.get_mut(&req.worker_id) else {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": "WORKER_NOT_REGISTERED" })),
            ));
        };
        entry.pid = req.pid;
        entry.alive = true;
        entry.last_heartbeat_ms = entry.last_heartbeat_ms.max(now);
        entry.running_count = filtered.iter().filter(|a| a.status == "running").count();
        entry.error_count = filtered.iter().filter(|a| a.last_error.is_some()).count();
        entry.accounts = filtered
            .into_iter()
            .map(|a| (a.steam_id.clone(), a))
            .collect();
        drop(map);

        // Preserve backward compatibility for legacy/probe workers (e.g. worker-tbh-probe)
        // that only post `/internal/workers/heartbeat` without `/internal/workers/ping`.
        let mut liveness = state.worker_liveness.write().unwrap();
        if let Some(lv) = liveness.get_mut(&req.worker_id) {
            if lv.alive {
                lv.record_telemetry(req.pid, now_mono, now);
            }
        }
    }
    let lock_ms = t_lock.elapsed().as_millis() as u64;

    let t_sync = Instant::now();
    state.sync_workers_to_panel_snapshot();
    let sync_ms = t_sync.elapsed().as_millis() as u64;
    let total_ms = t0.elapsed().as_millis() as u64;
    if total_ms >= 2_000 {
        eprintln!(
            "[steam-core-ipc] slow heartbeat worker={} accounts={} total_ms={} filter_ms={} lock_ms={} panel_sync_ms={}",
            req.worker_id, incoming_count, total_ms, filter_ms, lock_ms, sync_ms
        );
    }
    Ok(Json(json!({ "ok": true, "nowMs": now })))
}

pub(crate) async fn internal_acquire_presence(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<PresenceLeaseRequest>,
) -> Result<Json<PresenceLeaseResponse>, (StatusCode, Json<Value>)> {
    internal_acquire_presence_with_deadline(
        state,
        headers,
        req,
        Instant::now() + IPC_ACQUIRE_DEADLINE,
    )
    .await
}

pub(crate) async fn internal_acquire_presence_with_deadline(
    state: Arc<CoreState>,
    headers: HeaderMap,
    req: PresenceLeaseRequest,
    op_deadline: Instant,
) -> Result<Json<PresenceLeaseResponse>, (StatusCode, Json<Value>)> {
    let (cap, _) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if req.app_id != cap.app_id || req.identity != cap.identity {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "APP_SCOPE_MISMATCH" })),
        ));
    }
    let lock_rem = op_deadline.saturating_duration_since(Instant::now());
    if lock_rem.is_zero() {
        return Err((
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({ "ok": false, "error": "PRESENCE_ACQUIRE_DEADLINE_EXCEEDED" })),
        ));
    }
    let acct_lock = state.cm_connect_lock_for(&req.steam_id);
    let _acct_guard = tokio::time::timeout(lock_rem, acct_lock.lock())
        .await
        .map_err(|_| {
            (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({ "ok": false, "error": "PRESENCE_ACQUIRE_DEADLINE_EXCEEDED" })),
            )
        })?;
    let rev = state
        .ensure_live_cm_connected_locked_with_deadline(&req.steam_id, op_deadline)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e })),
            )
        })?;
    // Re-verify worker authorization AFTER async CM connect to block in-flight post-unload leases.
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    let game_rem = op_deadline.saturating_duration_since(Instant::now());
    if game_rem < Duration::from_millis(500) {
        return Err((
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({ "ok": false, "error": "PRESENCE_ACQUIRE_DEADLINE_EXCEEDED" })),
        ));
    }
    let res = state
        .broker
        .acquire_game_with_deadline(
            &req.worker_id,
            &req.steam_id,
            req.app_id,
            &req.identity,
            rev,
            game_rem,
        )
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        let inline_budget = op_deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(2));
        let inline_ok = if inline_budget.is_zero() {
            false
        } else {
            tokio::time::timeout(
                inline_budget,
                state
                    .broker
                    .release_game(&req.worker_id, &req.steam_id, req.app_id, rev),
            )
            .await
            .is_ok_and(|r| r.is_ok())
        };
        if !inline_ok {
            spawn_supervised_release_game(
                Arc::clone(&state),
                req.worker_id.clone(),
                req.steam_id.clone(),
                req.app_id,
                rev,
            );
        }
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    state.record_desired_presence(&req.worker_id, &req.steam_id, req.app_id, &req.identity);
    Ok(Json(PresenceLeaseResponse {
        ok: true,
        steam_id: req.steam_id,
        session_generation: res.session_generation,
        active_app_ids: res.active_app_ids,
        shared_cm_reused: res.reused_session,
    }))
}

pub(crate) async fn internal_ticket(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<TicketLeaseRequest>,
) -> Result<Json<TicketLeaseResponse>, (StatusCode, Json<Value>)> {
    internal_ticket_with_deadline(state, headers, req, Instant::now() + IPC_ACQUIRE_DEADLINE).await
}

pub(crate) async fn internal_ticket_with_deadline(
    state: Arc<CoreState>,
    headers: HeaderMap,
    req: TicketLeaseRequest,
    op_deadline: Instant,
) -> Result<Json<TicketLeaseResponse>, (StatusCode, Json<Value>)> {
    let (cap, _) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if req.app_id != cap.app_id || req.identity != cap.identity {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "APP_SCOPE_MISMATCH" })),
        ));
    }
    if req.ensure_free_license {
        if cap.readonly_probe {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "READONLY_LICENSE_WRITE_FORBIDDEN" })),
            ));
        }
        if !state.allow_free_license_claim {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "FREE_LICENSE_CLAIM_DISABLED" })),
            ));
        }
    }
    let rev = state
        .ensure_live_cm_connected_with_deadline(&req.steam_id, op_deadline)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e })),
            )
        })?;
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    let ticket_rem = op_deadline.saturating_duration_since(Instant::now());
    if ticket_rem < Duration::from_secs(1) {
        return Err((
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({ "ok": false, "error": "TICKET_ACQUIRE_DEADLINE_EXCEEDED" })),
        ));
    }
    let (res, mut lease_guard) = state
        .broker
        .acquire_ticket_guarded_with_deadline(
            &req.worker_id,
            &req.steam_id,
            req.app_id,
            &req.identity,
            req.ensure_free_license,
            rev,
            ticket_rem,
        )
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        // Dropping `lease_guard` without disarming automatically dispatches compensatory release.
        drop(lease_guard);
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    lease_guard.disarm().map_err(|e| {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;
    state.record_ticket_revision(
        &req.worker_id,
        &req.steam_id,
        &res.lease,
        res.process_epoch,
        rev,
    );
    Ok(Json(TicketLeaseResponse {
        ok: true,
        steam_id: req.steam_id,
        app_id: res.app_id,
        identity: res.identity,
        lease: res.lease,
        active_app_ids: res.active_app_ids,
        ticket_b64: res.ticket_b64,
    }))
}

pub(crate) async fn internal_release_ticket(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<ReleaseTicketRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let _ = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    let maybe_rec = state.lookup_ticket_record(&req.steam_id, &req.lease);
    if let Some(ref rec) = maybe_rec {
        if rec.worker_id != req.worker_id {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "TICKET_LEASE_OWNER_MISMATCH" })),
            ));
        }
        if rec.released {
            return Ok(Json(json!({ "ok": true, "alreadyReleased": true })));
        }
        if rec.broker_process_epoch < state.broker.process_epoch() {
            state.mark_ticket_released(&req.worker_id, &req.steam_id, &req.lease);
            return Ok(Json(json!({
                "ok": true,
                "alreadyReleased": true,
                "reason": "broker_eof"
            })));
        }
    }
    let rev = maybe_rec
        .as_ref()
        .map(|r| r.network_revision)
        .unwrap_or_else(|| state.active_network_revision(&req.steam_id));
    match state
        .broker
        .release_ticket(&req.worker_id, &req.steam_id, &req.lease, rev)
        .await
    {
        Ok(()) => {
            state.mark_ticket_released(&req.worker_id, &req.steam_id, &req.lease);
            Ok(Json(json!({ "ok": true })))
        }
        Err(e) => {
            // If the issuing Broker process exited (EOF/respawn) while release was in flight,
            // verify original ownership via Core's durable record and return idempotent confirmation
            // so the Worker can drain its pending release queue cleanly.
            if let Some(ref rec) = maybe_rec {
                if rec.worker_id == req.worker_id
                    && rec.broker_process_epoch < state.broker.process_epoch()
                {
                    state.mark_ticket_released(&req.worker_id, &req.steam_id, &req.lease);
                    return Ok(Json(json!({
                        "ok": true,
                        "alreadyReleased": true,
                        "reason": "broker_eof"
                    })));
                }
            }
            Err((
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": e.to_string() })),
            ))
        }
    }
}

pub(crate) async fn internal_tbh_readonly_probe(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<TbhReadonlyProbeRequest>,
) -> Result<Json<TbhReadonlyProbeResponse>, (StatusCode, Json<Value>)> {
    let (cap, acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if cap.app_id != platform_ipc::APP_ID_TBH {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "TBH_SCOPE_REQUIRED" })),
        ));
    }
    let rev = state
        .ensure_live_cm_connected(&req.steam_id)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e })),
            )
        })?;
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    let r = state
        .broker
        .tbh_readonly_probe(&req.worker_id, &req.steam_id, &acc.account, rev)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    Ok(Json(TbhReadonlyProbeResponse {
        ok: true,
        steam_id: req.steam_id,
        sub_proof_ok: r.sub_proof_ok,
        sub_mask: r.sub_mask,
        inventory_ok: r.inventory_ok,
        inventory_bytes: r.inventory_bytes,
    }))
}

pub(crate) async fn internal_steam_inventory(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<platform_ipc::SteamInventoryRequest>,
) -> Result<Json<platform_ipc::SteamInventoryResponse>, (StatusCode, Json<Value>)> {
    let (cap, acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    let app_allowed = req.app_id == cap.app_id || cap.market_app_id == Some(req.app_id);
    if !app_allowed || req.app_id == 0 {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "APP_SCOPE_MISMATCH" })),
        ));
    }
    let context_id = req.context_id.unwrap_or(2);
    if context_id != 2 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "UNSUPPORTED_INVENTORY_CONTEXT_ID" })),
        ));
    }
    let rev = state
        .ensure_live_cm_connected(&req.steam_id)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e })),
            )
        })?;
    if !state.is_worker_still_authorized(&req.worker_id, &req.steam_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
        ));
    }
    let snap = state
        .broker
        .query_steam_inventory(
            &req.worker_id,
            &req.steam_id,
            &acc.account,
            req.app_id,
            &cap.identity,
            rev,
        )
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    Ok(Json(platform_ipc::SteamInventoryResponse {
        ok: true,
        steam_id: req.steam_id,
        app_id: snap.app_id,
        context_id,
        etag: snap.etag,
        item_json: snap.item_json,
        removed_item_ids: snap.removed_item_ids,
        inventory_bytes: snap.inventory_bytes,
        observed_at_ms: snap.observed_at_ms,
        source: snap.source,
    }))
}

pub(crate) async fn internal_release_client(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<ReleaseClientRequest>,
) -> Result<Json<ReleaseClientResponse>, (StatusCode, Json<Value>)> {
    let _ = state.verify_worker_cap(&headers, &req.worker_id)?;
    // Revoke worker token & drop desired presence immediately upon self-release.
    state.worker_tokens.write().unwrap().remove(&req.worker_id);
    if let Some(lv) = state.worker_liveness.write().unwrap().get_mut(&req.worker_id) {
        lv.alive = false;
    }
    state.remove_desired_presence_for_worker(&req.worker_id);
    let rel = state
        .broker
        .release_client(&req.worker_id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
    if let Some(w) = state.workers.write().unwrap().get_mut(&req.worker_id) {
        w.alive = false;
        w.running_count = 0;
    }
    state.sync_workers_to_panel_snapshot();
    Ok(Json(ReleaseClientResponse {
        ok: true,
        worker_id: req.worker_id,
        affected_accounts: rel.affected_accounts,
        released_tickets: rel.released_tickets,
    }))
}

pub(crate) async fn internal_market_enqueue(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<MarketEnqueueRequest>,
) -> Result<Json<MarketEnqueueResponse>, (StatusCode, Json<Value>)> {
    let (cap, acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if cap.readonly_probe {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "READONLY_MARKET_WRITE_FORBIDDEN" })),
        ));
    }
    if cap.market_app_id != Some(req.app_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "MARKET_CAPABILITY_NOT_GRANTED" })),
        ));
    }
    // Fail-closed live market AppID allowlist (A3 5045040 + BoS 5367810; rejects TBH/unknown AppIDs).
    if !state.synthetic_gate_mode && !platform_ipc::is_supported_live_market_app_id(req.app_id) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "UNSUPPORTED_LIVE_MARKET_APP_ID" })),
        ));
    }
    // Fail-closed: NEVER allow synthetic/offline or read-only live-session workers to enqueue
    // durable market writes into a persistent `data_dir` SQLite ledger!
    if !state.synthetic_gate_mode
        && !(state.enable_live_session && state.enable_live_gameplay && state.enable_live_market)
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "PERSISTENT_LEDGER_REQUIRES_LIVE_GAMEPLAY_AND_MARKET" })),
        ));
    }
    // Validate input fields BEFORE touching either host store.
    // `market_hash_name` may be empty when Traymon backend omits it; `run_market_sell`
    // resolves the authoritative `market_hash_name` directly from Steam inventory by exact `asset_id`.
    if platform_pool::pool_import::canonicalize_account_identity(&req.steam_id, Some(&req.steam_id))
        .is_err()
        || req.app_id == 0
        || req.asset_id.is_empty()
        || !req.asset_id.bytes().all(|b| b.is_ascii_digit())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "INVALID_MARKET_ENQUEUE_PARAMS" })),
        ));
    }
    let now = CoreState::now_ms();
    let gate_arc = Arc::clone(&state.gate);
    let synthetic = state.synthetic_gate_mode;
    let wid = req.worker_id.clone();
    let sid = req.steam_id.clone();
    let exit_ip = acc.proxy_exit_ip.clone();
    let req_app_id = req.app_id;
    let req_asset_id = req.asset_id.clone();
    let req_hash = req.market_hash_name.clone();
    let req_price = req.target_price_minor;
    let req_currency = req.currency;
    let (key, final_state, deduplicated, depth, auth_hash, auth_price, auth_currency) =
        tokio::task::spawn_blocking(move || {
            let (item, deduplicated, depth) = gate_arc.enqueue_asset(
                &wid,
                false,
                &sid,
                &exit_ip,
                req_app_id,
                &req_asset_id,
                &req_hash,
                req_price,
                req_currency,
                now,
            )?;
            let mut final_state = item.state;
            if synthetic && !deduplicated && gate_arc.begin_listing_intent(&item.key, now).is_ok() {
                if let Ok(updated) = gate_arc.finish_listing_submit(
                    &item.key,
                    true,
                    false,
                    Some("submitted_awaiting_coalesced_2fa".into()),
                    now,
                ) {
                    final_state = updated.state;
                }
            }
            Ok::<(String, MarketItemState, bool, usize, String, u64, u32), GateError>((
                item.key,
                final_state,
                deduplicated,
                depth,
                item.market_hash_name,
                item.target_price_minor,
                item.currency,
            ))
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;

    // Persist idempotently into the account's SQLite WAL market ledger using the gate's
    // authoritative item price/currency/hash so retries can NEVER diverge between the two stores.
    if state.enable_live_session && state.enable_live_gameplay && state.enable_live_market {
        if let Some(panel) = state.panel.clone() {
            let authoritative_req = MarketEnqueueRequest {
                worker_id: req.worker_id,
                steam_id: req.steam_id,
                app_id: req.app_id,
                asset_id: req.asset_id,
                market_hash_name: auth_hash,
                target_price_minor: auth_price,
                currency: auth_currency,
            };
            let panel_for_invalidate = Arc::clone(&panel);
            tokio::task::spawn_blocking(move || {
                panel.daemon().enqueue_exported_asset(&authoritative_req)
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": e.to_string() })),
                )
            })?
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": e })),
                )
            })?;
            panel_for_invalidate.invalidate_disk_cache();
        }
    }

    Ok(Json(MarketEnqueueResponse {
        ok: true,
        deduplicated,
        key,
        state: final_state.as_str().to_string(),
        queue_depth: depth,
    }))
}

pub(crate) fn strategy_to_overrides(
    st: &platform_pool::pool_types::AutomationStrategyConfig,
) -> platform_ipc::StrategyOverrides {
    let mut ov = platform_ipc::StrategyOverrides {
        strategy_version: 0,
        auto_push_stages: Some(st.auto_push_stages),
        auto_mastery: Some(st.auto_mastery),
        auto_open_boxes: Some(st.auto_open_boxes),
        auto_disassemble_low_value: Some(st.auto_disassemble_low_value),
        auto_export_market: Some(st.auto_export_market),
        auto_farm_eggs: Some(st.auto_farm_eggs),
        egg_low_value_free_hatch: Some(st.egg_low_value_free_hatch),
        allow_list_high_tier_assets: Some(st.allow_list_high_tier_assets),
        gold_reserve_floor: Some(st.gold_reserve_floor),
        max_mastery_purchases_per_cycle: Some(st.max_mastery_purchases_per_cycle),
        max_push_stall_cycles: Some(st.max_push_stall_cycles),
        push_target_difficulty: st.push_target_difficulty.clone(),
        market_price_anchor_key: st.market_price_anchor_key.clone(),
        export_equipment: Some(st.export_equipment),
        export_bread: Some(st.export_bread),
        export_catalysts: Some(st.export_catalysts),
        export_monsters: Some(st.export_monsters),
        export_legendary_eggs: Some(st.export_legendary_eggs),
        egg_export_min_price_minor: st.egg_export_min_price_minor,
        min_market_price_minor: Some(st.min_market_price_minor),
    };
    ov.strategy_version = ov.compute_version();
    ov
}

pub(crate) async fn internal_market_price_snapshot(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<PriceSnapshotRequest>,
) -> Result<Json<PriceSnapshotResponse>, (StatusCode, Json<Value>)> {
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    if cap.app_id != req.app_id {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "APP_SCOPE_MISMATCH" })),
        ));
    }
    if !platform_ipc::is_supported_live_market_app_id(req.app_id) {
        return Ok(Json(PriceSnapshotResponse {
            app_id: req.app_id,
            ..Default::default()
        }));
    }
    if let Some(ref panel) = state.panel {
        let currency = state.price_currency;
        let panel_clone = Arc::clone(panel);
        let req_app_id = req.app_id;
        let snap = tokio::task::spawn_blocking(move || {
            let live = panel_clone
                .daemon()
                .current_price_snapshot_for_app(req_app_id, currency);
            let is_a3 = req_app_id == platform_ipc::APP_ID_A3;
            let dyn_threshold = if is_a3 {
                panel_clone
                    .orchestrator()
                    .dynamic_export_threshold_minor()
                    .unwrap_or(0)
            } else {
                0
            };
            let active_strat = if is_a3 {
                panel_clone.orchestrator().active_strategy()
            } else {
                None
            };
            let dynamic_anchor_item = active_strat
                .as_ref()
                .and_then(|st| st.market_price_anchor_key.clone());
            let strategy_overrides = active_strat.as_ref().map(strategy_to_overrides);
            PriceSnapshotResponse {
                app_id: req_app_id,
                currency_code: live.currency_id.max(0) as u32,
                updated_at_ms: live.updated_at_ms.max(0) as u64,
                export_threshold_minor: dyn_threshold,
                dynamic_anchor_item,
                prices: live.prices,
                thin_market_keys: live.thin_market_keys,
                raw_price_catalog_json: None,
                strategy_overrides,
            }
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
        if !snap.prices.is_empty() || snap.updated_at_ms > 0 || snap.strategy_overrides.is_some() {
            return Ok(Json(snap));
        }
    }
    if req.app_id != platform_ipc::APP_ID_A3 {
        return Ok(Json(PriceSnapshotResponse {
            app_id: req.app_id,
            ..Default::default()
        }));
    }
    let snapshot = state
        .price_snapshot
        .read()
        .unwrap()
        .clone()
        .unwrap_or_default();
    Ok(Json(snapshot))
}

pub(crate) async fn internal_proxy_lease(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<ProxyLeaseRequest>,
) -> Result<Json<ProxyLeaseResponse>, (StatusCode, Json<Value>)> {
    let (_cap, acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if let Some(ref panel) = state.panel {
        let panel_clone = Arc::clone(panel);
        let sid = req.steam_id.clone();
        let resolved = tokio::task::spawn_blocking(move || {
            panel_clone.daemon().resolve_account_proxy_spec(&sid)
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
        })?;
        // Authoritative panel-mode lease: NEVER fall back to stale startup `acc.local_proxy_port`
        // when resident resolution rejects/quarantines/disables a proxy binding!
        // Authenticated resident Mihomo proxies are bridged via `LocalProxyBridge::start_backend_only`
        // so sandboxed Low-IL workers NEVER receive Mihomo's upstream credentials and can ONLY
        // reach `api.dungekon.com:443`.
        return match resolved {
            Some((a3_proxy::ProxySpec::ProxyUrl { url }, label, exit_ip)) => {
                let eff_label = if label.is_empty() {
                    acc.proxy_label
                } else {
                    label
                };
                let eff_exit = if exit_ip.is_empty() {
                    acc.proxy_exit_ip
                } else {
                    exit_ip
                };
                let unauth_loopback_port = url
                    .strip_prefix("http://127.0.0.1:")
                    .or_else(|| url.strip_prefix("HTTP://127.0.0.1:"))
                    .map(|rest| rest.trim_end_matches('/'))
                    .filter(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
                    .and_then(|digits| digits.parse::<u16>().ok())
                    .filter(|&p| p > 0);
                if let Some(port) = unauth_loopback_port {
                    state.worker_bridges.lock().await.release_account(&acc.steam_id);
                    Ok(Json(ProxyLeaseResponse {
                        steam_id: acc.steam_id,
                        local_proxy_port: Some(port),
                        proxy_username: None,
                        proxy_password: None,
                        proxy_label: eff_label,
                        exit_ip: eff_exit,
                        healthy: acc.enabled,
                    }))
                } else {
                    let mut bridges = state.worker_bridges.lock().await;
                    // Re-verify worker scope WHILE holding `worker_bridges` so an in-flight lease
                    // cannot re-insert a holder after `prune_unassigned_worker_bridges` ran.
                    if !state.is_worker_still_authorized(&req.worker_id, &acc.steam_id) {
                        return Err((
                            StatusCode::FORBIDDEN,
                            Json(json!({ "ok": false, "error": "WORKER_REVOKED_OR_OUT_OF_SCOPE" })),
                        ));
                    }
                    let (bport, username, password) = bridges
                        .lease_for_account(&acc.steam_id, &url)
                        .await
                        .map_err(|e| {
                            (
                                StatusCode::BAD_GATEWAY,
                                Json(json!({ "ok": false, "error": e })),
                            )
                        })?;
                    Ok(Json(ProxyLeaseResponse {
                        steam_id: acc.steam_id,
                        local_proxy_port: (bport > 0).then_some(bport),
                        proxy_username: Some(username),
                        proxy_password: Some(password),
                        proxy_label: eff_label,
                        exit_ip: eff_exit,
                        healthy: acc.enabled && bport > 0,
                    }))
                }
            }
            _ => {
                state.worker_bridges.lock().await.release_account(&acc.steam_id);
                Ok(Json(ProxyLeaseResponse {
                    steam_id: acc.steam_id,
                    local_proxy_port: None,
                    proxy_username: None,
                    proxy_password: None,
                    proxy_label: acc.proxy_label,
                    exit_ip: acc.proxy_exit_ip,
                    healthy: false,
                }))
            }
        };
    }
    if let Some(lease) = state.proxy_leases.read().unwrap().get(&req.steam_id).cloned() {
        return Ok(Json(lease));
    }
    Ok(Json(ProxyLeaseResponse {
        steam_id: acc.steam_id,
        local_proxy_port: (acc.local_proxy_port > 0).then_some(acc.local_proxy_port),
        proxy_username: None,
        proxy_password: None,
        proxy_label: acc.proxy_label,
        exit_ip: acc.proxy_exit_ip,
        healthy: acc.enabled && !state.allow_host_tun && acc.local_proxy_port > 0,
    }))
}

pub(crate) async fn internal_proxy_report_transport_error(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<ProxyReportTransportErrorRequest>,
) -> Result<Json<ProxyReportTransportErrorResponse>, (StatusCode, Json<Value>)> {
    let (cap, _acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if cap.readonly_probe {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "READONLY_PROXY_MUTATION_FORBIDDEN" })),
        ));
    }
    let clean_err: String = req
        .error
        .chars()
        .filter(|c| !c.is_control())
        .take(256)
        .collect();
    if !platform_pool::resident_proxy::ResidentProxyRouter::is_transport_error(&clean_err) {
        return Ok(Json(ProxyReportTransportErrorResponse {
            ok: true,
            steam_id: req.steam_id,
            accepted: false,
            scheduled: false,
        }));
    }
    let Some(ref panel) = state.panel else {
        return Ok(Json(ProxyReportTransportErrorResponse {
            ok: true,
            steam_id: req.steam_id,
            accepted: false,
            scheduled: false,
        }));
    };
    let panel_for_resolve = Arc::clone(panel);
    let sid_for_resolve = req.steam_id.clone();
    let resolved = tokio::task::spawn_blocking(move || {
        panel_for_resolve
            .daemon()
            .resolve_account_proxy_spec_with_fp(&sid_for_resolve)
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;
    let Some((_, _, current_exit_ip, Some(current_fp))) = resolved else {
        return Ok(Json(ProxyReportTransportErrorResponse {
            ok: true,
            steam_id: req.steam_id,
            accepted: false,
            scheduled: false,
        }));
    };
    // Stale-exit guard: if the worker reports an error on an older exit IP than the account's
    // current binding, the account already migrated — never penalize the new healthy node.
    if let Some(reported_exit) = req.exit_ip.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if !current_exit_ip.is_empty() && reported_exit != current_exit_ip {
            return Ok(Json(ProxyReportTransportErrorResponse {
                ok: true,
                steam_id: req.steam_id,
                accepted: false,
                scheduled: false,
            }));
        }
    }
    let scheduled = state.spawn_backend_transport_failure_report(
        Arc::clone(panel),
        req.steam_id.clone(),
        current_fp,
        clean_err,
    );
    Ok(Json(ProxyReportTransportErrorResponse {
        ok: true,
        steam_id: req.steam_id,
        accepted: true,
        scheduled,
    }))
}

pub(crate) async fn internal_report_429(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<GateReport429Request>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let (cap, acc) = state.authorize_worker_account(&headers, &req.worker_id, &req.steam_id)?;
    if cap.readonly_probe {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "READONLY_GATE_MUTATION_FORBIDDEN" })),
        ));
    }
    let now = CoreState::now_ms();
    let clamped = req.retry_after_secs.clamp(5, 3600);
    state.gate.record_429(
        &req.steam_id,
        &acc.proxy_exit_ip,
        clamped,
        &format!("{}:{}", req.worker_id, req.reason),
        now,
    );
    // Scoped response only: NEVER expose global pool backoffs / other accounts' SteamIDs to a worker!
    Ok(Json(json!({
        "ok": true,
        "steamId": req.steam_id,
        "retryAfterSecs": clamped,
    })))
}

pub(crate) async fn internal_dko_sim_step(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<DkoSimStepRequest>,
) -> Result<Json<DkoSimStepResponse>, (StatusCode, Json<Value>)> {
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    if cap.game_code != "dko" && cap.game_code != "dko-probe" {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "DKO_ORACLE_FORBIDDEN_FOR_GAME" })),
        ));
    }
    let resp = state.dko_oracle.step_segment(&req).await.map_err(|e| {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": e })),
        )
    })?;
    Ok(Json(resp))
}

#[cfg(test)]
pub(crate) async fn run_watchdog_pass_once(wd_state: &Arc<CoreState>) -> usize {
    run_watchdog_pass_once_with_options(wd_state, false).await
}

pub(crate) async fn run_watchdog_pass_once_with_options(
    wd_state: &Arc<CoreState>,
    skip_stale_reap: bool,
) -> usize {
    let now_mono = Instant::now();
    let ttl_ms = wd_state.lease_ttl_ms;
    // Scan ALL managed_plugins (catches unregistered timeouts, premature crashes, and self-released workers!).
    // Uses strictly monotonic `Instant` and `worker_liveness` (never blocks on `workers` telemetry map).
    let candidates: Vec<(String, String)> = {
        let managed = wd_state.managed_plugins.lock().unwrap();
        let tokens = wd_state.worker_tokens.read().unwrap();
        let liveness = wd_state.worker_liveness.read().unwrap();
        let mut out = Vec::new();
        for (gcode, mp) in managed.iter() {
            let exited = mp
                .proc_handle
                .as_ref()
                .and_then(|p| p.try_wait().ok())
                .flatten()
                .is_some();
            let token_gone = !tokens.contains_key(&mp.instance_id);
            let last_seen_mono = liveness
                .get(&mp.instance_id)
                .map(|l| l.last_seen_mono)
                .unwrap_or(mp.started_at_mono);
            let stale_ms = now_mono
                .saturating_duration_since(last_seen_mono)
                .as_millis() as u64;
            let stale_expired = !skip_stale_reap && stale_ms > ttl_ms;
            if exited || token_gone || stale_expired {
                out.push((mp.instance_id.clone(), gcode.clone()));
            }
        }
        out
    };

    let mut reaped_count = 0usize;
    for (expired_iid, gcode) in candidates {
        let lock_wait_start = Instant::now();
        let lock = wd_state.plugin_lock_for(&gcode);
        let _guard = lock.lock().await;
        let lock_wait_ms = lock_wait_start.elapsed().as_millis() as u64;
        let now_check = Instant::now();
        // Re-verify BOTH generation AND monotonic staleness/exit/revocation under per-game lock!
        let reap_reason: Option<(Option<u32>, bool, u64, Option<WorkerLivenessRecord>)> = {
            let managed = wd_state.managed_plugins.lock().unwrap();
            let tokens = wd_state.worker_tokens.read().unwrap();
            let liveness = wd_state.worker_liveness.read().unwrap();
            managed.get(&gcode).and_then(|mp| {
                if mp.instance_id != expired_iid {
                    return None;
                }
                let exit_code = mp
                    .proc_handle
                    .as_ref()
                    .and_then(|p| p.try_wait().ok())
                    .flatten();
                let exited = exit_code.is_some();
                let token_gone = !tokens.contains_key(&mp.instance_id);
                let lv_snap = liveness.get(&mp.instance_id).cloned();
                let last_seen_mono = lv_snap
                    .as_ref()
                    .map(|l| l.last_seen_mono)
                    .unwrap_or(mp.started_at_mono);
                let stale_ms = now_check
                    .saturating_duration_since(last_seen_mono)
                    .as_millis() as u64;
                let stale_expired = !skip_stale_reap && stale_ms > ttl_ms;
                if exited || token_gone || stale_expired {
                    Some((exit_code, token_gone, stale_ms, lv_snap))
                } else {
                    None
                }
            })
        };
        if let Some((exit_code, token_gone, stale_ms, lv_snap)) = reap_reason {
            let lv_view = lv_snap.as_ref().map(|lv| lv.to_view(now_check));
            match wd_state.hot_unload_plugin_locked(&gcode, false).await {
                Ok(_) => {
                    reaped_count += 1;
                    if let Some(v) = lv_view {
                        eprintln!(
                            "[watchdog] plugin '{gcode}' ({expired_iid}) reaped (exited={} exit_code={exit_code:?} token_gone={token_gone} stale_ms={stale_ms} ttl_ms={ttl_ms} lock_wait_ms={lock_wait_ms} ping_age_ms={:?} telemetry_age_ms={:?} ping_count={} telemetry_count={} last_ping_rtt_ms={:?} ping_fail_streak={} last_ping_err={:?} last_telemetry_lock_wait_ms={:?} last_telemetry_rtt_ms={:?} last_telemetry_status={:?} telemetry_fail_streak={} last_telemetry_err={:?}) -> token revoked, job terminated & CM leases released",
                            exit_code.is_some(),
                            v.last_ping_age_ms,
                            v.last_telemetry_age_ms,
                            v.ping_count,
                            v.telemetry_count,
                            v.last_ping_rtt_ms,
                            v.consecutive_ping_failures,
                            v.last_ping_error_kind,
                            v.last_telemetry_lock_wait_ms,
                            v.last_telemetry_rtt_ms,
                            v.last_telemetry_status,
                            v.consecutive_telemetry_failures,
                            v.last_telemetry_error_kind,
                        );
                    } else {
                        eprintln!(
                            "[watchdog] plugin '{gcode}' ({expired_iid}) reaped (exited={} exit_code={exit_code:?} token_gone={token_gone} stale_ms={stale_ms} ttl_ms={ttl_ms} lock_wait_ms={lock_wait_ms} registered=false) -> token revoked, job terminated & CM leases released",
                            exit_code.is_some()
                        );
                    }
                }
                Err(e) => eprintln!(
                    "[watchdog] plugin '{gcode}' ({expired_iid}) reap error (will retry): {e}"
                ),
            }
        }
    }
    reaped_count
}

pub(crate) fn spawn_supervisors(state: Arc<CoreState>) {
    let wd_state = Arc::clone(&state);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut prev_tick_mono: Option<Instant> = None;
        let mut stale_reap_grace_until: Option<Instant> = None;
        loop {
            tick.tick().await;
            let tick_mono = Instant::now();
            if let Some(prev) = prev_tick_mono {
                let gap_ms = tick_mono.saturating_duration_since(prev).as_millis() as u64;
                if gap_ms > 3_500 {
                    // Defer staleness-only reaps briefly after host/runtime stalls so healthy
                    // workers can land fresh pings instead of being falsely terminated.
                    let grace_ms = wd_state.lease_ttl_ms.min(10_000).max(4_000);
                    let next_grace = tick_mono + Duration::from_millis(grace_ms);
                    stale_reap_grace_until = Some(
                        stale_reap_grace_until.map_or(next_grace, |cur| cur.max(next_grace)),
                    );
                    eprintln!(
                        "[watchdog] scheduler tick drift detected: interval_ms={gap_ms} expected_ms=2000 (deferring stale-only reap for {grace_ms}ms)"
                    );
                }
            }
            prev_tick_mono = Some(tick_mono);
            let skip_stale_reap = stale_reap_grace_until.is_some_and(|until| tick_mono < until);
            let _ = run_watchdog_pass_once_with_options(&wd_state, skip_stale_reap).await;
        }
    });

    // A-P0-1: Event-driven + periodic (5s sweep) bounded-concurrency (<= 6) + jittered-backoff
    // CM presence recovery supervisor. Subscribes to `broker.subscribe_disconnects()` so matching-
    // generation disconnect events immediately trigger bounded `recover_account_presence` without
    // polling lag, while the 5s sweep catches any missed or backoff-expired accounts.
    let presence_state = Arc::clone(&state);
    tokio::spawn(async move {
        const MAX_CONCURRENT_RECOVERIES: usize = 6;
        let recovery_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_RECOVERIES));
        let recovery_backoff: Arc<Mutex<BTreeMap<String, (u32, i64)>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let recovery_in_flight: Arc<Mutex<BTreeSet<String>>> =
            Arc::new(Mutex::new(BTreeSet::new()));
        let mut disconnect_rx = presence_state.broker.subscribe_disconnects();
        let mut disconnect_open = true;
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                recv = disconnect_rx.recv(), if disconnect_open => {
                    match recv {
                        Ok(ev) => {
                            let _ = presence_state.schedule_disconnect_recovery(
                                &ev,
                                &recovery_sem,
                                &recovery_backoff,
                                &recovery_in_flight,
                            );
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            eprintln!(
                                "[presence-recovery] disconnect channel lagged by {skipped} event(s); running immediate sweep"
                            );
                            let _ = presence_state
                                .recover_disconnected_presence_with_dedup(
                                    &recovery_sem,
                                    &recovery_backoff,
                                    &recovery_in_flight,
                                )
                                .await;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            disconnect_open = false;
                        }
                    }
                }
                _ = tick.tick() => {
                    let _ = presence_state
                        .recover_disconnected_presence_with_dedup(
                            &recovery_sem,
                            &recovery_backoff,
                            &recovery_in_flight,
                        )
                        .await;
                }
            }
        }
    });

    let drain_state = Arc::clone(&state);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        let mut cycles = 0u64;
        loop {
            tick.tick().await;
            cycles += 1;
            let now = CoreState::now_ms();
            if drain_state.synthetic_gate_mode {
                let gate_arc = Arc::clone(&drain_state.gate);
                let _ = tokio::task::spawn_blocking(move || gate_arc.drain_queued_paced(now)).await;
            }
            if cycles % 150 == 0 {
                let compact_res = tokio::task::spawn_blocking(|| {
                    let t = Instant::now();
                    let largest_free = platform_win::compact_process_heap();
                    (largest_free, t.elapsed().as_millis() as u64)
                })
                .await;
                if let Ok((_, elapsed_ms)) = compact_res {
                    if elapsed_ms >= 200 {
                        eprintln!(
                            "[steam-core] heap compact took {elapsed_ms}ms (offloaded to blocking pool)"
                        );
                    }
                }
            }
        }
    });
}
