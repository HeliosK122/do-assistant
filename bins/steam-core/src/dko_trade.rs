//! Manual operator-submitted DKO in-game Trading House order queue & inventory index.
//!
//! Safety invariants:
//! - Zero autonomous listing: every `DkoTradeOrder` is created explicitly by an authenticated
//!   Admin UI caller (`X-Control-Token` + `Host`/`Origin`/`Sec-Fetch-Site`).
//! - `poll` atomically transitions `pending -> in_progress` so the same order is never dispatched
//!   twice concurrently.
//! - Write actions (`list`, `cancel`, `collect`) are rejected unless the loaded `dko` manifest
//!   explicitly opts in via `dkoRuntime.enableManualTradeHouse: true`.
//! - Completely decoupled from Steam Market export (`enableLiveExport` / `auction_upload`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use platform_ipc::{
    DkoTradeAction, DkoTradeOrder, DkoTradeOrderStatus, DkoTradePollRequest, DkoTradePollResponse,
    DkoTradeReportRequest, DkoTradeReportResponse,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::state::CoreState;

const TH_MIN_PRICE_GOLD: i64 = 10_000;
const TH_MAX_PRICE_GOLD: i64 = 999_000_000_000_000;
const TH_MIN_PRICE_STARS: i64 = 10;
const TH_MAX_PRICE_STARS: i64 = 1_000_000;
const MAX_BATCH_ORDERS: usize = 50;
const MAX_RETAINED_ORDERS: usize = 500;
const ORDERS_FILE_NAME: &str = "dko-trade-orders.json";
const ALLOWED_PACK_MATS: &[&str] = &[
    "ash",
    "small_taz",
    "dawnflame",
    "bloodroot",
    "moonpetal",
    "duskcap",
    "pet_stone",
    "tool_reroll",
    "tool_unbind",
    "cube_taz",
    "ult_cube",
];

static ORDER_SEQ: AtomicU64 = AtomicU64::new(1);

fn orders_file_path(data_dir: Option<&Path>) -> Option<PathBuf> {
    data_dir.map(|d| d.join(ORDERS_FILE_NAME))
}

pub(crate) fn load_persisted_orders(data_dir: Option<&Path>) -> Vec<DkoTradeOrder> {
    let Some(path) = orders_file_path(data_dir) else {
        return Vec::new();
    };
    let Ok(bytes) = std::fs::read(&path) else {
        return Vec::new();
    };
    let mut orders: Vec<DkoTradeOrder> = serde_json::from_slice(&bytes).unwrap_or_default();
    // On restart, any previously `in_progress` write order MUST NOT be silently re-dispatched
    // (fail-closed -> `blocked_unknown`), while read-only orders can be marked `rejected`.
    let now = CoreState::now_ms();
    for o in &mut orders {
        if o.status == DkoTradeOrderStatus::InProgress {
            o.updated_at_ms = now;
            if o.action.is_write() {
                o.status = DkoTradeOrderStatus::BlockedUnknown;
                o.message = Some("core restarted while write order was in_progress; reconcile via view before retrying".to_string());
            } else {
                o.status = DkoTradeOrderStatus::Rejected;
                o.message = Some("core restarted while read order was in_progress".to_string());
            }
        }
    }
    orders
}

fn save_persisted_orders(data_dir: Option<&Path>, orders: &[DkoTradeOrder]) {
    let Some(path) = orders_file_path(data_dir) else {
        return;
    };
    let Ok(payload) = serde_json::to_vec_pretty(orders) else {
        return;
    };
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, payload).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

fn prune_orders(orders: &mut Vec<DkoTradeOrder>) {
    if orders.len() <= MAX_RETAINED_ORDERS {
        return;
    }
    // Keep all non-terminal orders plus the newest terminal ones.
    let mut active = Vec::new();
    let mut terminal = Vec::new();
    for o in orders.drain(..) {
        if o.status.is_terminal() {
            terminal.push(o);
        } else {
            active.push(o);
        }
    }
    let keep_terminal = MAX_RETAINED_ORDERS.saturating_sub(active.len());
    if terminal.len() > keep_terminal {
        let drop_n = terminal.len() - keep_terminal;
        terminal.drain(0..drop_n);
    }
    orders.extend(terminal);
    orders.extend(active);
}

fn is_valid_steam_id64(s: &str) -> bool {
    s.len() == 17 && s.bytes().all(|b| b.is_ascii_digit())
}

fn dko_trade_status(state: &CoreState) -> (bool, bool, Option<String>) {
    let managed = state.managed_plugins.lock().unwrap();
    if let Some(mp) = managed.get("dko") {
        let enabled = state.enable_live_gameplay
            && mp
                .manifest
                .dko_runtime
                .as_ref()
                .is_some_and(|rt| rt.enable_manual_trade_house);
        return (true, enabled, Some(mp.instance_id.clone()));
    }
    (false, false, None)
}

fn account_label_map(state: &CoreState) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let accounts = state.accounts.read().unwrap();
    for acc in accounts.iter() {
        let lbl = if !acc.account.trim().is_empty() {
            acc.account.trim()
        } else {
            acc.profile.trim()
        };
        if !lbl.is_empty() {
            map.insert(acc.steam_id.clone(), lbl.to_string());
        }
    }
    map
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InventoryQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub steam_id: String,
    #[serde(default)]
    pub include_locked: bool,
    #[serde(default)]
    pub limit: Option<usize>,
}

pub(crate) async fn api_dko_trade_inventory(
    State(state): State<Arc<CoreState>>,
    Query(query): Query<InventoryQuery>,
) -> Json<Value> {
    let (worker_loaded, enabled, worker_id) = dko_trade_status(&state);
    let rt_dir = state.dko_runtime_dir.lock().unwrap().clone();
    let labels = account_label_map(&state);
    let limit = query.limit.unwrap_or(500).clamp(1, 2000);
    let q_lower = query.q.trim().to_ascii_lowercase();
    let cat_lower = query.category.trim().to_ascii_lowercase();
    let sid_filter = query.steam_id.trim().to_string();
    let include_locked = query.include_locked;

    let scan = tokio::task::spawn_blocking(move || {
        let Some(root) = rt_dir else {
            return (0usize, 0usize, Vec::<Value>::new(), Vec::<Value>::new());
        };
        let Ok(entries) = std::fs::read_dir(&root) else {
            return (0usize, 0usize, Vec::<Value>::new(), Vec::<Value>::new());
        };
        let mut accounts_scanned = 0usize;
        let mut total_matched = 0usize;
        let mut items = Vec::new();
        let mut account_list = Vec::new();

        for entry in entries.flatten() {
            let sid = entry.file_name().to_string_lossy().to_string();
            if !is_valid_steam_id64(&sid) {
                continue;
            }
            let idx_path = entry.path().join("tradable-items.json");
            let Ok(bytes) = std::fs::read(&idx_path) else {
                continue;
            };
            let Ok(doc) = serde_json::from_slice::<Value>(&bytes) else {
                continue;
            };
            accounts_scanned += 1;
            let hero_lvl = doc.get("heroLvl").and_then(Value::as_i64).unwrap_or(0);
            let gold = doc.get("gold").and_then(Value::as_i64).unwrap_or(0);
            let stars = doc.get("stars").and_then(Value::as_i64).unwrap_or(0);
            let inv_count = doc.get("invCount").and_then(Value::as_i64).unwrap_or(0);
            let mats = doc.get("mats").cloned().unwrap_or_else(|| json!({}));
            let label = labels.get(&sid).cloned().unwrap_or_else(|| sid.clone());
            account_list.push(json!({
                "steamId": sid,
                "label": label,
                "heroLvl": hero_lvl,
                "gold": gold,
                "stars": stars,
                "invCount": inv_count,
                "mats": mats,
            }));

            if !sid_filter.is_empty() && sid != sid_filter && !label.to_ascii_lowercase().contains(&sid_filter.to_ascii_lowercase()) {
                continue;
            }

            if let Some(arr) = doc.get("items").and_then(Value::as_array) {
                for it in arr {
                    let locked = it.get("lock").and_then(Value::as_bool).unwrap_or(false);
                    if locked && !include_locked {
                        continue;
                    }
                    let cat = it.get("category").and_then(Value::as_str).unwrap_or("");
                    if !cat_lower.is_empty() && cat.to_ascii_lowercase() != cat_lower {
                        continue;
                    }
                    let name = it.get("name").and_then(Value::as_str).unwrap_or("");
                    let code = it.get("code").and_then(Value::as_str).unwrap_or("");
                    let hk = it.get("histKey").and_then(Value::as_str).unwrap_or("");
                    if !q_lower.is_empty() {
                        let hay = format!("{} {} {} {} {}", sid, label, name, code, hk).to_ascii_lowercase();
                        if !hay.contains(&q_lower) {
                            continue;
                        }
                    }
                    total_matched += 1;
                    if items.len() < limit {
                        let mut row = it.clone();
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert("steamId".to_string(), json!(sid));
                            obj.insert("label".to_string(), json!(label));
                            obj.insert("heroLvl".to_string(), json!(hero_lvl));
                            obj.insert("gold".to_string(), json!(gold));
                            obj.insert("stars".to_string(), json!(stars));
                        }
                        items.push(row);
                    }
                }
            }
        }
        account_list.sort_by(|a, b| {
            let la = a.get("label").and_then(Value::as_str).unwrap_or("");
            let lb = b.get("label").and_then(Value::as_str).unwrap_or("");
            la.cmp(lb)
        });
        (accounts_scanned, total_matched, items, account_list)
    })
    .await
    .unwrap_or_default();

    Json(json!({
        "ok": true,
        "workerLoaded": worker_loaded,
        "workerId": worker_id,
        "enabled": enabled,
        "accountsScanned": scan.0,
        "totalMatched": scan.1,
        "truncated": scan.1 > scan.2.len(),
        "items": scan.2,
        "accounts": scan.3,
    }))
}

pub(crate) async fn api_dko_trade_orders_list(State(state): State<Arc<CoreState>>) -> Json<Value> {
    let (worker_loaded, enabled, _) = dko_trade_status(&state);
    let mut orders = state.dko_trade_orders.lock().unwrap().clone();
    orders.reverse();
    Json(json!({
        "ok": true,
        "workerLoaded": worker_loaded,
        "enabled": enabled,
        "orders": orders,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CreateOrderInput {
    pub steam_id: String,
    pub action: DkoTradeAction,
    #[serde(default)]
    pub item_id: Option<i64>,
    #[serde(default)]
    pub item_name: Option<String>,
    #[serde(default)]
    pub hist_key: Option<String>,
    #[serde(default)]
    pub price: Option<i64>,
    #[serde(default)]
    pub currency: Option<String>,
    #[serde(default)]
    pub dur: Option<i64>,
    #[serde(default)]
    pub listing_id: Option<i64>,
    #[serde(default)]
    pub mat_id: Option<String>,
    #[serde(default)]
    pub amount: Option<i64>,
    #[serde(default)]
    pub allow_suspect_price: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum CreateOrdersBody {
    Batch { orders: Vec<CreateOrderInput> },
    Single(CreateOrderInput),
}

fn bad_req(msg: impl Into<String>) -> (StatusCode, Json<Value>) {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "ok": false, "error": msg.into() })),
    )
}

pub(crate) async fn api_dko_trade_orders_create(
    State(state): State<Arc<CoreState>>,
    Json(body): Json<CreateOrdersBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let inputs = match body {
        CreateOrdersBody::Batch { orders } => orders,
        CreateOrdersBody::Single(one) => vec![one],
    };
    if inputs.is_empty() {
        return Err(bad_req("orders must not be empty"));
    }
    if inputs.len() > MAX_BATCH_ORDERS {
        return Err(bad_req(format!(
            "batch exceeds maximum {MAX_BATCH_ORDERS} orders"
        )));
    }

    let (worker_loaded, enabled, _) = dko_trade_status(&state);
    if !worker_loaded {
        return Err(bad_req("DKO worker is not currently loaded"));
    }

    let now = CoreState::now_ms();
    let mut created = Vec::with_capacity(inputs.len());

    for inp in inputs {
        let sid = inp.steam_id.trim().to_string();
        if !is_valid_steam_id64(&sid) {
            return Err(bad_req(format!("invalid steamId: {sid}")));
        }
        if inp.action.is_write() && !enabled {
            return Err(bad_req(
                "manual Trading House writes are disabled (set dkoRuntime.enableManualTradeHouse: true in plugins/dko/worker.manifest.json)",
            ));
        }

        let mut normalized_cur = None;
        let mut normalized_dur = None;
        let mut normalized_mat = None;
        let mut normalized_amt = None;
        match inp.action {
            DkoTradeAction::List => {
                let item_id = inp.item_id.unwrap_or(0);
                if item_id <= 0 {
                    return Err(bad_req("list action requires positive itemId"));
                }
                let cur = inp
                    .currency
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                let price = inp.price.unwrap_or(0);
                match cur.as_str() {
                    "gold" => {
                        if !(TH_MIN_PRICE_GOLD..=TH_MAX_PRICE_GOLD).contains(&price) {
                            return Err(bad_req(format!(
                                "gold price {price} out of bounds ({TH_MIN_PRICE_GOLD}..={TH_MAX_PRICE_GOLD})"
                            )));
                        }
                    }
                    "stars" => {
                        if !(TH_MIN_PRICE_STARS..=TH_MAX_PRICE_STARS).contains(&price) {
                            return Err(bad_req(format!(
                                "stars (dawnflame) price {price} out of bounds ({TH_MIN_PRICE_STARS}..={TH_MAX_PRICE_STARS})"
                            )));
                        }
                    }
                    _ => {
                        return Err(bad_req("currency must be 'gold' or 'stars'"));
                    }
                }
                let dur = inp.dur.unwrap_or(0);
                if !matches!(dur, 0 | 1) {
                    return Err(bad_req("dur must be 0 (2d, 1% fee) or 1 (7d, 3% fee)"));
                }
                normalized_cur = Some(cur);
                normalized_dur = Some(dur);
            }
            DkoTradeAction::Cancel => {
                if inp.listing_id.unwrap_or(0) <= 0 {
                    return Err(bad_req("cancel action requires positive listingId"));
                }
            }
            DkoTradeAction::Price => {
                let hk = inp.hist_key.as_deref().unwrap_or("").trim();
                if hk.is_empty() {
                    return Err(bad_req("price action requires non-empty histKey"));
                }
                let cur = inp
                    .currency
                    .as_deref()
                    .unwrap_or("stars")
                    .trim()
                    .to_ascii_lowercase();
                if !matches!(cur.as_str(), "gold" | "stars") {
                    return Err(bad_req("currency must be 'gold' or 'stars'"));
                }
                normalized_cur = Some(cur);
            }
            DkoTradeAction::PackMat => {
                let mat = inp.mat_id.as_deref().unwrap_or("").trim().to_string();
                if !ALLOWED_PACK_MATS.contains(&mat.as_str()) {
                    return Err(bad_req(format!("unsupported matId '{mat}' for mat_pack")));
                }
                let amt = inp.amount.unwrap_or(0);
                if !(1..=1_000_000_000).contains(&amt) {
                    return Err(bad_req("pack_mat amount must be >= 1"));
                }
                normalized_mat = Some(mat);
                normalized_amt = Some(amt);
            }
            DkoTradeAction::View | DkoTradeAction::Collect => {}
        }

        let seq = ORDER_SEQ.fetch_add(1, Ordering::Relaxed);
        let order_id = format!("th-{now}-{seq}");
        created.push(DkoTradeOrder {
            order_id,
            steam_id: sid,
            action: inp.action,
            created_at_ms: now,
            updated_at_ms: now,
            status: DkoTradeOrderStatus::Pending,
            item_id: inp.item_id,
            item_name: inp.item_name.map(|s| s.trim().chars().take(120).collect()),
            hist_key: inp.hist_key.map(|s| s.trim().chars().take(160).collect()),
            price: inp.price,
            currency: normalized_cur,
            dur: normalized_dur,
            listing_id: inp.listing_id,
            mat_id: normalized_mat,
            amount: normalized_amt,
            allow_suspect_price: inp.allow_suspect_price,
            message: None,
            result: None,
        });
    }

    {
        let mut orders = state.dko_trade_orders.lock().unwrap();
        orders.extend(created.iter().cloned());
        prune_orders(&mut orders);
        save_persisted_orders(state.data_dir.as_deref(), &orders);
    }

    Ok(Json(json!({
        "ok": true,
        "count": created.len(),
        "orders": created,
    })))
}

pub(crate) async fn api_dko_trade_order_cancel(
    State(state): State<Arc<CoreState>>,
    AxumPath(order_id): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let mut orders = state.dko_trade_orders.lock().unwrap();
    let Some(order) = orders.iter_mut().find(|o| o.order_id == order_id) else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "order not found" })),
        ));
    };
    if order.status != DkoTradeOrderStatus::Pending {
        return Err(bad_req(format!(
            "only pending orders can be cancelled (current={:?})",
            order.status
        )));
    }
    order.status = DkoTradeOrderStatus::Cancelled;
    order.updated_at_ms = CoreState::now_ms();
    order.message = Some("cancelled by operator before dispatch".to_string());
    let updated = order.clone();
    save_persisted_orders(state.data_dir.as_deref(), &orders);
    Ok(Json(json!({ "ok": true, "order": updated })))
}

pub(crate) async fn internal_dko_trade_poll(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<DkoTradePollRequest>,
) -> Result<Json<DkoTradePollResponse>, (StatusCode, Json<Value>)> {
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    if cap.game_code != "dko" {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "DKO_TRADE_FORBIDDEN_FOR_GAME" })),
        ));
    }

    let max_items = req.max_items.unwrap_or(4).clamp(1, 32);
    let now = CoreState::now_ms();
    let mut claimed = Vec::new();
    let mut changed = false;

    {
        let mut orders = state.dko_trade_orders.lock().unwrap();
        for o in orders.iter_mut() {
            if claimed.len() >= max_items {
                break;
            }
            if o.status != DkoTradeOrderStatus::Pending {
                continue;
            }
            if let Some(ref sid) = req.steam_id {
                if &o.steam_id != sid {
                    continue;
                }
            }
            o.status = DkoTradeOrderStatus::InProgress;
            o.updated_at_ms = now;
            claimed.push(o.clone());
            changed = true;
        }
        if changed {
            save_persisted_orders(state.data_dir.as_deref(), &orders);
        }
    }

    Ok(Json(DkoTradePollResponse {
        ok: true,
        orders: claimed,
    }))
}

pub(crate) async fn internal_dko_trade_report(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    Json(req): Json<DkoTradeReportRequest>,
) -> Result<Json<DkoTradeReportResponse>, (StatusCode, Json<Value>)> {
    let cap = state.verify_worker_cap(&headers, &req.worker_id)?;
    if cap.game_code != "dko" {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "DKO_TRADE_FORBIDDEN_FOR_GAME" })),
        ));
    }

    let mut orders = state.dko_trade_orders.lock().unwrap();
    if let Some(o) = orders.iter_mut().find(|o| o.order_id == req.order_id) {
        o.status = req.status;
        o.updated_at_ms = CoreState::now_ms();
        o.message = req.message;
        o.result = req.result;
        prune_orders(&mut orders);
        save_persisted_orders(state.data_dir.as_deref(), &orders);
    }

    Ok(Json(DkoTradeReportResponse { ok: true }))
}
