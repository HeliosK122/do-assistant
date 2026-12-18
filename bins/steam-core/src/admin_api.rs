use crate::state::CoreState;
use axum::{
    body::Body,
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use platform_gate::{GateError, MarketItemState};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Deserialize)]
pub(crate) struct StateQuery {
    worker: Option<String>,
}

fn resolve_active_worker_code(state: &CoreState, requested: Option<&str>) -> String {
    if let Some(code) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        return code.to_string();
    }
    let cur = state.active_worker_code.read().unwrap().clone();
    if !cur.is_empty() {
        return cur;
    }
    let workers = state.workers.read().unwrap();
    workers
        .values()
        .find(|w| w.alive)
        .map(|w| w.game_code.clone())
        .unwrap_or_else(|| "a3".into())
}

fn build_worker_state_rows(state: &CoreState, active_code: &str) -> (Vec<Value>, usize, usize) {
    let workers = state.workers.read().unwrap().clone();
    let sessions: BTreeMap<String, _> = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .map(|s| (s.steam_id.clone(), s))
        .collect();
    let accounts = state.accounts.read().unwrap().clone();
    let target_worker = state
        .managed_plugins
        .lock()
        .unwrap()
        .get(active_code)
        .and_then(|mp| workers.get(&mp.instance_id))
        .or_else(|| {
            workers
                .values()
                .find(|w| w.game_code == active_code && w.alive)
        });
    let readonly = target_worker.is_some_and(|w| w.readonly_probe);
    let display_name = target_worker
        .map(|w| w.display_name.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| active_code.to_string());
    let worker_updated_at = target_worker
        .map(|w| w.last_heartbeat_ms)
        .filter(|&ts| ts > 0)
        .unwrap_or_else(CoreState::now_ms);
    let subset_accounts = state.accounts_for_plugin(active_code, readonly);
    let subset_sids: BTreeSet<String> = subset_accounts.iter().map(|a| a.steam_id.clone()).collect();

    let mut rows = Vec::new();
    for acc in &accounts {
        if !subset_sids.contains(&acc.steam_id) {
            continue;
        }
        let sess = sessions.get(&acc.steam_id);
        let report = target_worker.and_then(|w| w.accounts.get(&acc.steam_id));
        let online = sess.is_some_and(|s| s.connected);
        let running = target_worker.is_some_and(|w| w.alive)
            && report.is_some_and(|r| r.status == "running");
        let state_text = if !acc.enabled {
            "已禁用"
        } else if report.and_then(|r| r.blocked_reason.as_ref()).is_some() {
            "需人工核对"
        } else if report.and_then(|r| r.last_error.as_ref()).is_some() {
            "运行异常"
        } else if running {
            if readonly {
                "探针只读中"
            } else {
                "协议运行中"
            }
        } else if online {
            "CM已就绪"
        } else {
            "待挂载"
        };
        let apps_desc = sess
            .map(|s| {
                s.active_app_ids
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join("+")
            })
            .unwrap_or_default();
        let stage_summary = report
            .map(|r| r.stage_summary.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "等待插件心跳".into());
        let proxy_label = report
            .and_then(|r| r.proxy_label.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| acc.proxy_label.clone());
        let detail_summary = report
            .map(|r| {
                if proxy_label.is_empty() {
                    r.detail_summary.clone()
                } else {
                    format!("{} · {}", r.detail_summary, proxy_label)
                }
            })
            .unwrap_or_else(|| format!("出口 {} ({})", acc.proxy_label, acc.proxy_exit_ip));

        let mut logs = Vec::new();
        logs.push(json!({
            "at": worker_updated_at,
            "kind": "info",
            "message": format!("插件 {} ({}) · 进度：{}", display_name, active_code, stage_summary)
        }));
        if let Some(r) = report {
            if !r.detail_summary.is_empty() {
                logs.push(json!({
                    "at": worker_updated_at,
                    "kind": "info",
                    "message": r.detail_summary
                }));
            }
            if !r.extra_metrics.is_empty() {
                let metrics_line = r
                    .extra_metrics
                    .iter()
                    .map(|m| format!("{}={}", m.label, m.value))
                    .collect::<Vec<_>>()
                    .join(" · ");
                logs.push(json!({
                    "at": worker_updated_at,
                    "kind": "info",
                    "message": format!("指标：{metrics_line}")
                }));
            }
            if let Some(ref err) = r.last_error {
                logs.push(json!({
                    "at": worker_updated_at,
                    "kind": "error",
                    "message": format!("异常：{err}")
                }));
            }
        }
        logs.push(json!({
            "at": worker_updated_at,
            "kind": "info",
            "message": format!(
                "共享CM连接={} · 活跃AppIds=[{}] · 出口={} ({})",
                sess.map(|s| s.cm_connect_count).unwrap_or(0),
                apps_desc,
                proxy_label,
                acc.proxy_exit_ip
            )
        }));

        let canonical_profile = if acc.profile.starts_with("m-") {
            acc.profile.clone()
        } else {
            format!("m-{}", acc.steam_id)
        };
        let level_val = report
            .and_then(|r| r.tamer_level)
            .map(Value::from)
            .unwrap_or(Value::Null);

        rows.push(json!({
            "profile": canonical_profile,
            "clientId": format!("lite:{}", acc.steam_id),
            "name": acc.account,
            "steamid": acc.steam_id,
            "enabled": acc.enabled,
            "state": state_text,
            "stale": false,
            "error": report.and_then(|r| r.last_error.clone()),
            "updatedAt": worker_updated_at,
            "monitorHidden": false,
            "lastResult": detail_summary,
            "logs": logs,
            "reviews": [],
            "accountSession": {
                "connected": online,
                "activeAppIds": sess.map(|s| s.active_app_ids.clone()).unwrap_or_default(),
                "box": proxy_label,
                "status": state_text,
            },
            "snapshot": {
                "loggedIn": online,
                "level": level_val,
                "stage": { "name": stage_summary },
                "extraMetrics": report.map(|r| r.extra_metrics.clone()).unwrap_or_default(),
            },
            "tbh": {
                "job": {
                    "profile": canonical_profile,
                    "state": if running { "running" } else { "idle" },
                    "progress": {
                        "completedCycles": report.map(|r| r.cycle_count).unwrap_or(0),
                    },
                    "automation": {
                        "phase": active_code,
                    },
                },
            }
        }));
    }

    let proxy_count = accounts
        .iter()
        .map(|a| &a.proxy_exit_ip)
        .collect::<BTreeSet<_>>()
        .len();
    (rows, accounts.len(), proxy_count)
}

pub(crate) async fn api_state(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Query(q): Query<StateQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let active_code = resolve_active_worker_code(&state, q.worker.as_deref());
    let (rows, total_accounts, proxy_count) = build_worker_state_rows(&state, &active_code);

    Ok(Json(json!({
        "version": 1,
        "activeWorker": active_code,
        "rows": rows,
        "jobs": {},
        "reconciliations": [],
        "poolSummary": {
            "accountCount": total_accounts,
            "boundAccountCount": total_accounts,
            "disabledAccountCount": 0,
            "proxyCount": proxy_count,
            "readyProxyCount": if state.allow_host_tun { 0 } else { proxy_count },
            "blockedAccounts": [],
            "ledgerErrors": [],
            "loopbackBlockedAccounts": [],
        },
        "runtimeConfig": {
            "mode": if state.enable_live_session { "steam-platform-live" } else { "steam-platform-core" },
            "activeWorker": active_code,
            "hostTunMode": state.allow_host_tun,
        },
        "automationConfig": {},
    })))
}

/// Active-worker-aware `/api/state` router:
/// - Active worker `"a3"` with live `WebPanelState` delegates to native A3/TBH projection (zero drift).
/// - Any non-`"a3"` plugin (e.g. `"bos"`, `"bos-probe"`, `"tbh-probe"`) or explicit `?worker=<code!=a3>`
///   projects that plugin's assigned subset and real-time heartbeat telemetry directly from `CoreState`.
pub(crate) async fn api_state_routed(
    State(state): State<Arc<CoreState>>,
    req: Request<Body>,
) -> Response {
    if let Err(err) = state.verify_control(req.headers()) {
        return err.into_response();
    }
    let query_worker = req.uri().query().and_then(|q| {
        q.split('&')
            .filter_map(|p| p.split_once('='))
            .find(|(k, _)| *k == "worker")
            .map(|(_, v)| v.to_string())
    });
    let active_code = resolve_active_worker_code(&state, query_worker.as_deref());
    if active_code == "a3" {
        if let Some(ref panel) = state.panel {
            return platform_market::forward_tbh_api(Arc::clone(panel), req).await;
        }
    }
    let headers = req.headers().clone();
    match api_state(
        State(state),
        headers,
        Query(StateQuery {
            worker: Some(active_code),
        }),
    )
    .await
    {
        Ok(json_resp) => json_resp.into_response(),
        Err(err) => err.into_response(),
    }
}

/// Active-worker-aware `/api/state-detail?profile=m-...` router.
pub(crate) async fn api_state_detail_routed(
    State(state): State<Arc<CoreState>>,
    req: Request<Body>,
) -> Response {
    if let Err(err) = state.verify_control(req.headers()) {
        return err.into_response();
    }
    let active_code = resolve_active_worker_code(&state, None);
    if active_code == "a3" {
        if let Some(ref panel) = state.panel {
            return platform_market::forward_tbh_api(Arc::clone(panel), req).await;
        }
    }
    let profile = req.uri().query().and_then(|q| {
        q.split('&')
            .filter_map(|p| p.split_once('='))
            .find(|(k, _)| *k == "profile")
            .map(|(_, v)| v.to_string())
    });
    let Some(profile) = profile else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "missing profile" })),
        )
            .into_response();
    };
    let (rows, _, _) = build_worker_state_rows(&state, &active_code);
    match rows
        .into_iter()
        .find(|r| r.get("profile").and_then(Value::as_str) == Some(profile.as_str()))
    {
        Some(row) => Json(json!({ "row": row })).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "account not in active plugin subset" })),
        )
            .into_response(),
    }
}

/// Active-worker-aware `/api/state-stream` NDJSON stream router:
/// - Active worker `"a3"` delegates directly to native A3/TBH incremental stream.
/// - Non-`"a3"` plugins emit standard `tbh-state-stream.js` frames (`snapshot-begin`/`snapshot-row`/
///   `snapshot-end`, then `upsert`/`remove`/`heartbeat`, and `resync` if `activeWorker` changes).
pub(crate) async fn api_state_stream_routed(
    State(state): State<Arc<CoreState>>,
    req: Request<Body>,
) -> Response {
    if let Err(err) = state.verify_control(req.headers()) {
        return err.into_response();
    }
    let active_code = resolve_active_worker_code(&state, None);
    if active_code == "a3" {
        if let Some(ref panel) = state.panel {
            return platform_market::forward_tbh_api(Arc::clone(panel), req).await;
        }
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<String>(64);
    let stream_state = Arc::clone(&state);
    let stream_code = active_code.clone();
    tokio::spawn(async move {
        let epoch = format!("hub-{}-{}", stream_code, CoreState::now_ms());
        let mut cursor: u64 = 0;

        let (initial_rows, _, _) = build_worker_state_rows(&stream_state, &stream_code);
        let meta = json!({ "version": 1, "activeWorker": stream_code });
        let mut init_buf = String::new();
        init_buf.push_str(
            &json!({
                "type": "snapshot-begin",
                "streamEpoch": epoch,
                "cursor": cursor,
                "meta": meta,
            })
            .to_string(),
        );
        init_buf.push('\n');

        let mut last_rows: BTreeMap<String, String> = BTreeMap::new();
        for row in &initial_rows {
            if let Some(prof) = row.get("profile").and_then(Value::as_str) {
                last_rows.insert(prof.to_string(), row.to_string());
            }
            init_buf.push_str(
                &json!({
                    "type": "snapshot-row",
                    "streamEpoch": epoch,
                    "cursor": cursor,
                    "row": row,
                })
                .to_string(),
            );
            init_buf.push('\n');
        }
        init_buf.push_str(
            &json!({
                "type": "snapshot-end",
                "streamEpoch": epoch,
                "cursor": cursor,
            })
            .to_string(),
        );
        init_buf.push('\n');

        if tx.send(init_buf).await.is_err() {
            return;
        }

        let mut ticker = tokio::time::interval(Duration::from_secs(2));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut idle_ticks: u32 = 0;

        loop {
            tokio::select! {
                _ = tx.closed() => break,
                _ = ticker.tick() => {
                    let cur_active = resolve_active_worker_code(&stream_state, None);
                    if cur_active != stream_code {
                        let frame = format!(
                            "{}\n",
                            json!({
                                "type": "resync",
                                "streamEpoch": epoch,
                                "cursor": cursor,
                                "reason": "active-worker-changed",
                            })
                        );
                        let _ = tx.send(frame).await;
                        break;
                    }

                    let (now_rows, _, _) = build_worker_state_rows(&stream_state, &stream_code);
                    let mut next_map: BTreeMap<String, (String, Value)> = BTreeMap::new();
                    for row in now_rows {
                        if let Some(prof) = row.get("profile").and_then(Value::as_str) {
                            let serialized = row.to_string();
                            next_map.insert(prof.to_string(), (serialized, row));
                        }
                    }

                    let mut out = String::new();
                    for (prof, (serialized, row)) in &next_map {
                        if last_rows.get(prof).map(String::as_str) != Some(serialized.as_str()) {
                            cursor += 1;
                            out.push_str(
                                &json!({
                                    "type": "upsert",
                                    "streamEpoch": epoch,
                                    "cursor": cursor,
                                    "row": row,
                                })
                                .to_string(),
                            );
                            out.push('\n');
                        }
                    }
                    for old_prof in last_rows.keys() {
                        if !next_map.contains_key(old_prof) {
                            cursor += 1;
                            out.push_str(
                                &json!({
                                    "type": "remove",
                                    "streamEpoch": epoch,
                                    "cursor": cursor,
                                    "profile": old_prof,
                                })
                                .to_string(),
                            );
                            out.push('\n');
                        }
                    }
                    last_rows = next_map
                        .into_iter()
                        .map(|(k, (s, _))| (k, s))
                        .collect();

                    if !out.is_empty() {
                        idle_ticks = 0;
                        if tx.send(out).await.is_err() {
                            break;
                        }
                    } else {
                        idle_ticks += 1;
                        if idle_ticks >= 5 {
                            idle_ticks = 0;
                            let hb = format!(
                                "{}\n",
                                json!({
                                    "type": "heartbeat",
                                    "streamEpoch": epoch,
                                    "cursor": cursor,
                                })
                            );
                            if tx.send(hb).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
    });

    platform_market::ndjson_stream_response(rx)
}

pub(crate) async fn api_accounts(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let accounts = state.accounts.read().unwrap().clone();
    let sessions: BTreeMap<String, _> = state
        .broker
        .snapshot_sessions()
        .into_iter()
        .map(|s| (s.steam_id.clone(), s))
        .collect();
    let list: Vec<Value> = accounts
        .iter()
        .map(|a| {
            let sess = sessions.get(&a.steam_id);
            let connected = sess.is_some_and(|s| s.connected);
            json!({
                "profile": a.profile,
                "account": a.account,
                "steamId": a.steam_id,
                "steamid": a.steam_id,
                "box": a.proxy_label,
                "status": if connected { "已连接" } else { "未连接" },
                "enabled": a.enabled,
                "connected": connected,
                "activeAppIds": sess.map(|s| s.active_app_ids.clone()).unwrap_or_default(),
                "proxyLabel": a.proxy_label,
                "proxyExitIp": a.proxy_exit_ip,
            })
        })
        .collect();
    Ok(Json(json!({ "ok": true, "networkEnabled": true, "accounts": list })))
}

pub(crate) async fn api_account_network(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let accounts = state.accounts.read().unwrap().clone();
    let is_tun = state.allow_host_tun;
    let mut proxies_by_ip = BTreeMap::new();
    for a in &accounts {
        proxies_by_ip
            .entry(a.proxy_exit_ip.clone())
            .or_insert_with(|| {
                json!({
                    "id": format!("exit-{}", a.proxy_exit_ip.replace('.', "-")),
                    "label": a.proxy_label,
                    "host": if is_tun { "" } else { "127.0.0.1" },
                    "port": a.local_proxy_port,
                    "protocol": if is_tun { "direct-tun" } else { "http" },
                    "ready": !is_tun && a.local_proxy_port > 0,
                    "fixedExit": !is_tun,
                    "check": { "exit": a.proxy_exit_ip, "steamOk": !is_tun, "backendOk": !is_tun },
                })
            });
    }
    Ok(Json(json!({
        "proxies": proxies_by_ip.into_values().collect::<Vec<_>>(),
        "accounts": accounts.iter().map(|a| json!({
            "steamId": a.steam_id,
            "profileId": a.profile,
            "proxyId": format!("exit-{}", a.proxy_exit_ip.replace('.', "-")),
            "mode": if is_tun { "direct-tun" } else { "proxy" },
            "enabled": a.enabled,
            "exit": a.proxy_exit_ip,
            "status": if is_tun { "host-tun" } else { "ready" },
        })).collect::<Vec<_>>(),
        "failover": { "interrupted": false },
        "configError": null,
        "public": {},
        "verification": {},
    })))
}

pub(crate) async fn api_market_status(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let now = CoreState::now_ms();
    let gate_arc = Arc::clone(&state.gate);
    let (gate, items) = tokio::task::spawn_blocking(move || {
        (gate_arc.metrics_snapshot(now), gate_arc.list_items(None))
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;
    Ok(Json(json!({
        "ok": true,
        "enabled": true,
        "queueCount": items.len(),
        "listedCount": items.iter().filter(|i| i.state.as_str() == "listed").count(),
        "blockedUnknownCount": items.iter().filter(|i| i.state.as_str() == "blocked_unknown").count(),
        "gate": gate,
        "items": items,
    })))
}

pub(crate) async fn api_daemon_state(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let mut plugins = state.list_plugin_views().await;
    if let Some(ref sg) = state.standalone_game {
        plugins.retain(|p| p.game_code == *sg);
    }
    let running = plugins.iter().any(|p| p.alive);
    Ok(Json(json!({
        "ok": true,
        "daemon": {
            "running": running,
            "mode": if state.enable_live_session { "steam-platform-live-readonly" } else { "steam-platform-hotplug" },
            "proxyHeal": { "enabled": !state.allow_host_tun, "lastReadyProxies": if state.allow_host_tun { 0 } else { 4 } },
            "marketBatch": { "enabled": true },
            "marketReprice": { "enabled": true },
            "dynamicThreshold": { "minFloorMinor": 8, "maxCeilingMinor": 9 },
        }
    })))
}

#[derive(Debug, Deserialize)]
pub(crate) struct OverviewQuery {
    compact: Option<String>,
}

pub(crate) async fn api_hub_overview(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Query(q): Query<OverviewQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let compact = matches!(
        q.compact.as_deref(),
        Some("1") | Some("true") | Some("yes")
    );
    let now = CoreState::now_ms();
    let mut plugins = state.list_plugin_views().await;
    if let Some(ref sg) = state.standalone_game {
        plugins.retain(|p| p.game_code == *sg);
    }
    let sessions = state.broker.snapshot_sessions();
    let gate_arc = Arc::clone(&state.gate);
    let (gate, market_items) = tokio::task::spawn_blocking(move || {
        (gate_arc.metrics_snapshot(now), gate_arc.list_items(None))
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;
    let active_worker = state.active_worker_code.read().unwrap().clone();
    let grant_sync_metrics: BTreeMap<String, usize> = {
        let workers = state.workers.read().unwrap();
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for w in workers.values().filter(|w| w.alive) {
            for acc in w.accounts.values() {
                for m in &acc.extra_metrics {
                    if m.label == "导出同步" {
                        *counts.entry(m.value.clone()).or_insert(0) += 1;
                    }
                }
            }
        }
        counts.into_iter().take(25).collect()
    };
    let mut payload = json!({
        "ok": true,
        "nowMs": now,
        "liveSessionEnabled": state.enable_live_session,
        "standaloneGame": state.standalone_game,
        "activeWorker": active_worker,
        "registeredGames": state.broker.registered_games(),
        "grantSyncMetrics": grant_sync_metrics,
        "summary": {
            "accountCount": state.accounts.read().unwrap().len(),
            "sharedCmConnections": sessions.iter().filter(|s| s.connected).count(),
            "totalGamePresenceLeases": sessions.iter().map(|s| s.active_app_ids.len()).sum::<usize>(),
            "dualGameActiveAccounts": sessions.iter().filter(|s| s.active_app_ids.len() >= 2).count(),
            "loadedPlugins": plugins.iter().filter(|p| p.loaded).count(),
            "alivePlugins": plugins.iter().filter(|p| p.alive).count(),
            "marketQueueTotal": market_items.len(),
            "marketPendingCount": market_items
                .iter()
                .filter(|i| matches!(i.state.as_str(), "queued" | "in_flight" | "awaiting_2fa"))
                .count(),
            "marketListedCount": market_items.iter().filter(|i| i.state.as_str() == "listed").count(),
            "marketBlockedUnknownCount": market_items.iter().filter(|i| i.state.as_str() == "blocked_unknown").count(),
        },
        "plugins": plugins,
        "gate": gate,
    });
    if !compact {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("sessions".into(), json!(sessions));
            obj.insert("marketItems".into(), json!(market_items));
        }
    }
    Ok(Json(payload))
}

pub(crate) async fn api_hub_plugins(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    Ok(Json(json!({
        "ok": true,
        "activeWorker": state.active_worker_code.read().unwrap().clone(),
        "plugins": state.list_plugin_views().await,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PluginAccountsBody {
    steam_ids: Vec<String>,
}

pub(crate) async fn api_plugin_set_accounts(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(game_code): AxumPath<String>,
    Json(body): Json<PluginAccountsBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let pool_sids: BTreeSet<String> = state
        .accounts
        .read()
        .unwrap()
        .iter()
        .map(|a| a.steam_id.clone())
        .collect();
    for sid in &body.steam_ids {
        if !pool_sids.contains(sid) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("unknown steam_id: {sid}") })),
            ));
        }
    }
    let lock = state.plugin_lock_for(&game_code);
    let _guard = lock.lock().await;

    let running_info = state
        .managed_plugins
        .lock()
        .unwrap()
        .get(&game_code)
        .map(|mp| {
            (
                mp.instance_id.clone(),
                mp.manifest.app_id,
                mp.manifest.readonly_probe,
            )
        });
    let old_set: BTreeSet<String> = state
        .accounts_for_plugin(&game_code, running_info.as_ref().is_some_and(|x| x.2))
        .into_iter()
        .map(|a| a.steam_id)
        .collect();

    let new_set: BTreeSet<String> = body.steam_ids.into_iter().collect();
    let count = new_set.len();
    // B-P1-8: Serialize read -> modify -> persist -> memory publish of `plugin-subsets.json`
    // under the single global `subsets_io_lock` so concurrent cross-game updates never overwrite each other.
    let state_bg = Arc::clone(&state);
    let gc_persist = game_code.clone();
    let set_persist = new_set.clone();
    tokio::task::spawn_blocking(move || {
        state_bg.update_and_persist_plugin_subset_blocking(gc_persist, set_persist)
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
    state.sync_workers_to_panel_snapshot();
    state.prune_unassigned_worker_bridges().await;

    // Immediately revoke BOTH durable desired presence AND active broker leases/tickets for
    // removed accounts, serialized per SteamID against `recover_account_presence`.
    let mut revoked = 0usize;
    let mut revocation_errors = Vec::new();
    if let Some((instance_id, app_id, _)) = running_info {
        for removed_sid in old_set.difference(&new_set) {
            match state
                .revoke_worker_account_presence(&instance_id, removed_sid, app_id)
                .await
            {
                Ok(_) => revoked += 1,
                Err(e) => revocation_errors.push(json!({
                    "steamId": removed_sid,
                    "error": e.to_string(),
                })),
            }
        }
    }
    Ok(Json(json!({
        "ok": revocation_errors.is_empty(),
        "gameCode": game_code,
        "assignedCount": count,
        "revokedLeases": revoked,
        "revocationErrors": revocation_errors,
    })))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct LoadPluginBody {
    #[serde(default)]
    expected_sha256: Option<String>,
}

pub(crate) async fn api_plugin_load(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(game_code): AxumPath<String>,
    body: Option<Json<LoadPluginBody>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if state.standalone_game.is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "STANDALONE_MODE_LOCKED" })),
        ));
    }
    let expected_sha = body.and_then(|b| b.0.expected_sha256);
    let lock = state.plugin_lock_for(&game_code);
    let _guard = lock.lock().await;
    state
        .hot_load_plugin_locked(&game_code, expected_sha.as_deref())
        .await
        .map(Json)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))))
}

pub(crate) async fn api_plugin_unload(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(game_code): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if state.standalone_game.is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "STANDALONE_MODE_LOCKED" })),
        ));
    }
    let lock = state.plugin_lock_for(&game_code);
    let _guard = lock.lock().await;
    state
        .hot_unload_plugin_locked(&game_code, false)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))))
}

pub(crate) async fn api_plugin_restart(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(game_code): AxumPath<String>,
    body: Option<Json<LoadPluginBody>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if state.standalone_game.is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "STANDALONE_MODE_LOCKED" })),
        ));
    }
    let expected_sha = body.and_then(|b| b.0.expected_sha256);
    let lock = state.plugin_lock_for(&game_code);
    let _guard = lock.lock().await;
    state
        .hot_unload_plugin_locked(&game_code, false)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e })),
            )
        })?;
    state
        .hot_load_plugin_locked(&game_code, expected_sha.as_deref())
        .await
        .map(Json)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))))
}

/// Explicitly claims a Free-to-Play Steam license (`RequestFreeLicense`) for the specified plugin's
/// `appId` on an explicit list of pool accounts, keeping `readonlyProbe: true` workers strictly
/// read-only while letting operators onboard F2P games (e.g. BoS `5367810`) on demand.
pub(crate) async fn api_plugin_claim_free_license(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(game_code): AxumPath<String>,
    Json(body): Json<PluginAccountsBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if !state.allow_free_license_claim {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "FREE_LICENSE_CLAIM_DISABLED" })),
        ));
    }
    if body.steam_ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "steamIds must not be empty" })),
        ));
    }
    let pool_sids: BTreeSet<String> = state
        .accounts
        .read()
        .unwrap()
        .iter()
        .map(|a| a.steam_id.clone())
        .collect();
    let mut target_sids = Vec::new();
    let mut seen = BTreeSet::new();
    for sid in &body.steam_ids {
        if !pool_sids.contains(sid) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("unknown steam_id: {sid}") })),
            ));
        }
        if seen.insert(sid.clone()) {
            target_sids.push(sid.clone());
        }
    }

    let state_bg = Arc::clone(&state);
    let gc = game_code.clone();
    let manifest = tokio::task::spawn_blocking(move || {
        let mut matched = Vec::new();
        for (_dir, res) in state_bg.discover_manifests_blocking() {
            match res {
                Ok((m, _)) if m.game_code == gc => matched.push(Ok(m)),
                Err((Some(m), err)) if m.game_code == gc => matched.push(Err(err)),
                _ => {}
            }
        }
        if matched.is_empty() {
            return Err(format!("plugin '{gc}' manifest not found"));
        }
        if matched.len() > 1 {
            return Err(format!("duplicate manifest found for gameCode '{gc}'"));
        }
        matched.remove(0)
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("manifest scan task panicked: {e}") })),
        )
    })?
    .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))))?;

    let lock = state.plugin_lock_for(&game_code);
    let _guard = lock.lock().await;

    let seq = state
        .next_instance_seq
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        + 1;
    let owner_id = format!("admin-claim-{game_code}-g{seq}");
    state
        .broker
        .register_game(&owner_id, manifest.app_id, &manifest.ticket_identity)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": format!("broker register_game failed: {e}") })),
            )
        })?;

    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut results = Vec::with_capacity(target_sids.len());
    for sid in &target_sids {
        let op_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let outcome = async {
            let rev = state
                .ensure_live_cm_connected_with_deadline(sid, op_deadline)
                .await?;
            let rem = op_deadline.saturating_duration_since(std::time::Instant::now());
            let (tkt, mut lease_guard) = state
                .broker
                .acquire_ticket_guarded_with_deadline(
                    &owner_id,
                    sid,
                    manifest.app_id,
                    &manifest.ticket_identity,
                    true,
                    rev,
                    rem,
                )
                .await
                .map_err(|e| e.to_string())?;
            let _ = state.broker.release_ticket(&owner_id, sid, &tkt.lease, rev).await;
            let _ = lease_guard.disarm();
            Ok::<(), String>(())
        }
        .await;
        match outcome {
            Ok(()) => {
                succeeded += 1;
                results.push(json!({ "steamId": sid, "ok": true, "error": null }));
            }
            Err(err) => {
                failed += 1;
                results.push(json!({ "steamId": sid, "ok": false, "error": err }));
            }
        }
    }

    let _ = state.broker.release_client(&owner_id).await;
    let _ = state
        .broker
        .unregister_game(&owner_id, manifest.app_id)
        .await;

    Ok(Json(json!({
        "ok": failed == 0,
        "gameCode": game_code,
        "appId": manifest.app_id,
        "succeeded": succeeded,
        "failed": failed,
        "results": results,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ActiveWorkerBody {
    game_code: String,
}

pub(crate) async fn api_set_active_worker(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(body): Json<ActiveWorkerBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if state.standalone_game.is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "STANDALONE_MODE_LOCKED" })),
        ));
    }
    *state.active_worker_code.write().unwrap() = body.game_code.clone();
    state.sync_workers_to_panel_snapshot();
    Ok(Json(json!({ "ok": true, "activeWorker": body.game_code })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ResolveBlockedBody {
    key: String,
    target_state: MarketItemState,
    evidence_note: String,
}

pub(crate) async fn api_resolve_blocked(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(body): Json<ResolveBlockedBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    let now = CoreState::now_ms();
    let gate_arc = Arc::clone(&state.gate);
    let item = tokio::task::spawn_blocking(move || {
        gate_arc.resolve_blocked_unknown(&body.key, body.target_state, &body.evidence_note, now)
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
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;
    Ok(Json(json!({ "ok": true, "item": item })))
}

pub(crate) async fn api_trigger_coalesced_sweep(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    if state.enable_live_session || !state.synthetic_gate_mode {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "SYNTHETIC_2FA_SWEEP_FORBIDDEN_IN_LIVE_OR_PERSISTENT_MODE"
            })),
        ));
    }
    let now = CoreState::now_ms();
    let accounts = state.accounts.read().unwrap().clone();
    let gate_arc = Arc::clone(&state.gate);
    let (sweeps, rate_limited, errors, metrics) = tokio::task::spawn_blocking(move || {
        let mut sweeps = Vec::new();
        let mut rate_limited = Vec::new();
        let mut errors = Vec::new();
        for acc in accounts {
            match gate_arc.run_coalesced_2fa_sweep(&acc.steam_id, &acc.proxy_exit_ip, now) {
                Ok(Some(rep)) => sweeps.push(rep),
                Ok(None) => {}
                Err(GateError::RateLimited {
                    scope,
                    retry_after_ms,
                }) => rate_limited.push(json!({
                    "steamId": acc.steam_id,
                    "scope": scope,
                    "retryAfterMs": retry_after_ms
                })),
                Err(e) => errors.push(json!({
                    "steamId": acc.steam_id,
                    "error": e.to_string()
                })),
            }
        }
        let metrics = gate_arc.metrics_snapshot(now);
        (sweeps, rate_limited, errors, metrics)
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
    })?;

    Ok(Json(json!({
        "ok": errors.is_empty(),
        "sweeps": sweeps,
        "rateLimited": rate_limited,
        "errors": errors,
        "gate": metrics,
    })))
}

pub(crate) async fn api_onboarding(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    Ok(Json(json!({ "ok": true, "accepted": true })))
}

pub(crate) async fn api_templates(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    Ok(Json(
        json!({ "templates": [], "defaultTemplateId": Value::Null }),
    ))
}

pub(crate) async fn api_market_income(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    Ok(Json(
        json!({ "ok": true, "todayCny": 0, "totalCny": 0, "trades": [] }),
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountNetworkBindBody {
    bindings: Vec<crate::state::AccountProxyBindInput>,
}

pub(crate) async fn api_account_network_bind(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(body): Json<AccountNetworkBindBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.verify_control(&headers)?;
    state
        .hot_rebind_account_proxies(body.bindings)
        .await
        .map(Json)
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": e })),
            )
        })
}
