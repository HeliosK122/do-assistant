//! Manual operator-submitted Trading House executor & tradable-item index for `worker-dko`.
//!
//! Safety invariants:
//! - Never initiates or generates any trade order autonomously.
//! - Every write (`th_list`, `th_cancel`, `th_collect`) runs strictly after `nc.cut` + `settle_outbox`
//!   and persists a `BlockedUnknownRecord` pre-dispatch fence to `<worker_data_dir>/<steam_id>/dko-fence.json`.
//! - Ambiguous post-send outcomes (`BlockedUnknown`) preserve the fence and NEVER silently retry.
//! - `th_list` checks official `TradeHouse.suspect` thresholds (`odd`/`cheap`/`big`) before dispatch
//!   unless the operator explicitly set `allowSuspectPrice: true`.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use dko_backend::{DkoBackendClient, OpOutcome};
use dko_protocol::constants::{
    TH_BIG_GOLD, TH_BIG_STARS, TH_MIN_LEVEL, TH_ODD_MIN_N, TH_ODD_X,
};
use dko_protocol::{json_as_i64, NetClientState};
use dko_sim::items::{
    blank_key, is_blank, is_bless, is_kon, is_minion, is_pouch, is_res, is_sigil, is_stone,
    steam_tradable, tradable, trade_house_hist_key,
};
use dko_sim::{CombatPacer, DkoLedger};
use platform_ipc::{DkoTradeAction, DkoTradeOrder, DkoTradeOrderStatus};
use serde_json::{json, Value};
use tokio::sync::watch;

use std::time::{SystemTime, UNIX_EPOCH};
use crate::fence::{save_fence, BlockedUnknownRecord, DkoAccountFence};

fn now_utc_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
use crate::ipc_client::CoreIpcClient;
use crate::runner::{adopt_into_runtime, settle_outbox, OracleSessionState, SimClockAnchor};

pub type TradeOrderQueues = Arc<Mutex<BTreeMap<String, VecDeque<DkoTradeOrder>>>>;

pub fn new_trade_order_queues() -> TradeOrderQueues {
    Arc::new(Mutex::new(BTreeMap::new()))
}

pub fn push_trade_order(queues: &TradeOrderQueues, order: DkoTradeOrder) {
    let mut map = queues.lock().unwrap_or_else(|e| e.into_inner());
    map.entry(order.steam_id.clone()).or_default().push_back(order);
}

pub fn pop_non_pack_trade_order(queues: &TradeOrderQueues, steam_id: &str) -> Option<DkoTradeOrder> {
    let mut map = queues.lock().unwrap_or_else(|e| e.into_inner());
    let q = map.get_mut(steam_id)?;
    let pos = q.iter().position(|o| o.action != DkoTradeAction::PackMat)?;
    let item = q.remove(pos);
    if q.is_empty() {
        map.remove(steam_id);
    }
    item
}

pub fn pop_pack_mat_order(queues: &TradeOrderQueues, steam_id: &str) -> Option<DkoTradeOrder> {
    let mut map = queues.lock().unwrap_or_else(|e| e.into_inner());
    let q = map.get_mut(steam_id)?;
    let pos = q.iter().position(|o| o.action == DkoTradeAction::PackMat)?;
    let item = q.remove(pos);
    if q.is_empty() {
        map.remove(steam_id);
    }
    item
}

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

#[derive(Debug, Clone)]
pub struct PendingPackCheck {
    pub order_id: String,
    pub mat_id: String,
    pub amount: i64,
    pub before_mat: i64,
    pub before_max_id: i64,
}

#[derive(Debug, Clone)]
pub struct AwaitingPackAck {
    pub order_id: String,
    pub mat_id: String,
    pub amount: i64,
    pub new_item_id: i64,
}

pub fn mat_balance(ledger: &DkoLedger, mat_id: &str) -> i64 {
    ledger
        .st
        .get("mats")
        .and_then(|m| m.get(mat_id))
        .and_then(json_as_i64)
        .unwrap_or(0)
}

fn max_inv_item_id(ledger: &DkoLedger) -> i64 {
    ledger
        .st
        .get("inv")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.get("id").and_then(json_as_i64))
                .max()
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

pub fn prepare_pack_intent(
    ledger: &DkoLedger,
    enable_manual_trade_house: bool,
    order: &DkoTradeOrder,
) -> Result<(Value, PendingPackCheck), String> {
    if !enable_manual_trade_house {
        return Err("manual Trading House writes are disabled on worker-dko".into());
    }
    let mat_id = order.mat_id.as_deref().unwrap_or("").trim().to_string();
    if !ALLOWED_PACK_MATS.contains(&mat_id.as_str()) {
        return Err(format!("unsupported matId '{mat_id}'"));
    }
    let amount = order.amount.unwrap_or(0);
    if amount < 1 {
        return Err("pack_mat amount must be >= 1".into());
    }
    let before_mat = mat_balance(ledger, &mat_id);
    if before_mat < amount {
        return Err(format!(
            "insufficient {mat_id}: have {before_mat}, requested {amount}"
        ));
    }
    let check = PendingPackCheck {
        order_id: order.order_id.clone(),
        mat_id: mat_id.clone(),
        amount,
        before_mat,
        before_max_id: max_inv_item_id(ledger),
    };
    let intent = json!({
        "a": "mat_pack",
        "gem": mat_id,
        "n": amount,
    });
    Ok((intent, check))
}

pub fn verify_pack_applied(ledger: &DkoLedger, check: &PendingPackCheck) -> Option<i64> {
    let after_mat = mat_balance(ledger, &check.mat_id);
    // Allow minor simultaneous drops/gains during the same segment; confirm the new `res` stack exists.
    let arr = ledger.st.get("inv").and_then(Value::as_array)?;
    for it in arr {
        let id = it.get("id").and_then(json_as_i64).unwrap_or(0);
        if id <= check.before_max_id {
            continue;
        }
        if is_res(it)
            && it.get("res").and_then(Value::as_str) == Some("mat")
            && it.get("rid").and_then(Value::as_str) == Some(check.mat_id.as_str())
            && it.get("n").and_then(json_as_i64) == Some(check.amount)
        {
            if after_mat <= check.before_mat {
                return Some(id);
            }
        }
    }
    None
}

pub fn item_exists_in_inv(ledger: &DkoLedger, item_id: i64) -> bool {
    ledger
        .st
        .get("inv")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|v| v.get("id").and_then(json_as_i64) == Some(item_id))
        })
}

fn item_category_and_code(it: &Value) -> (&'static str, String) {
    let s = |k: &str| it.get(k).and_then(Value::as_str).unwrap_or("");
    if is_pouch(it) {
        ("pouch", format!("pouch:{}", s("pouch")))
    } else if is_sigil(it) {
        ("sigil", format!("sigil:{}", s("sig")))
    } else if is_stone(it) {
        let sg = s("sg");
        if sg.is_empty() {
            ("stone", format!("stone:{}", s("base")))
        } else {
            ("stone", format!("stone:{sg}"))
        }
    } else if is_minion(it) {
        ("minion", format!("minion:{}", s("mn")))
    } else if is_bless(it) {
        ("bless", format!("bless:{}", s("bl")))
    } else if is_kon(it) {
        ("kon", format!("kon:{}", s("kon")))
    } else if is_blank(it) {
        ("blank", format!("blank:{}", blank_key(it)))
    } else if is_res(it) {
        (
            "res",
            format!(
                "res:{}:{}:{}",
                s("res"),
                s("rid"),
                it.get("d").and_then(json_as_i64).unwrap_or(0)
            ),
        )
    } else {
        ("other", s("base").to_string())
    }
}

fn friendly_mat_label(rid: &str) -> Option<&'static str> {
    match rid {
        "small_taz" => Some("小塔兹 (small_taz)"),
        "dawnflame" => Some("烈焰塔兹 (dawnflame)"),
        "cube_taz" => Some("立方塔兹 (cube_taz)"),
        "ult_cube" => Some("终极立方 (ult_cube)"),
        "pet_stone" => Some("宠物石 (pet_stone)"),
        "ash" => Some("灰烬 (ash)"),
        "tool_reroll" => Some("重铸工具 (tool_reroll)"),
        "tool_unbind" => Some("解绑工具 (tool_unbind)"),
        _ => None,
    }
}

fn item_display_name(it: &Value, fallback_code: &str) -> String {
    if let Some(n) = it.get("name").and_then(Value::as_str) {
        let t = n.trim();
        if !t.is_empty() {
            return t.to_string();
        }
    }
    if is_res(it) && it.get("res").and_then(Value::as_str) == Some("mat") {
        if let Some(rid) = it.get("rid").and_then(Value::as_str) {
            if let Some(lbl) = friendly_mat_label(rid) {
                return lbl.to_string();
            }
        }
    }
    if is_pouch(it) {
        let pid = it.get("pouch").and_then(Value::as_str).unwrap_or("");
        if let Some(n) = pid.strip_prefix("small_") {
            return format!("小塔兹钱袋 {n} ({fallback_code})");
        }
        if let Some(n) = pid.strip_prefix("flame_") {
            return format!("烈焰塔兹钱袋 {n} ({fallback_code})");
        }
        if let Some(n) = pid.strip_prefix("cube_") {
            return format!("立方塔兹钱袋 {n} ({fallback_code})");
        }
        if let Some(n) = pid.strip_prefix("gold_") {
            return format!("金币钱袋 {n} ({fallback_code})");
        }
        if let Some(n) = pid.strip_prefix("pet_") {
            return format!("宠物石钱袋 {n} ({fallback_code})");
        }
    }
    fallback_code.to_string()
}

/// Atomically writes `<worker_data_dir>/<steam_id>/tradable-items.json` ONLY when changed.
pub fn sync_tradable_items_index(
    worker_data_dir: Option<&Path>,
    steam_id: &str,
    ledger: &DkoLedger,
    last_written: &mut Option<String>,
) {
    let Some(base) = worker_data_dir else {
        return;
    };
    let mut rows: Vec<Value> = Vec::new();
    for container in ["inv", "stash", "sbag"] {
        let Some(arr) = ledger.st.get(container).and_then(Value::as_array) else {
            continue;
        };
        for it in arr {
            if !tradable(it) {
                continue;
            }
            let id = it.get("id").and_then(json_as_i64).unwrap_or(0);
            if id <= 0 {
                continue;
            }
            let (category, code) = item_category_and_code(it);
            let name = item_display_name(it, &code);
            let hk = trade_house_hist_key(it);
            rows.push(json!({
                "id": id,
                "container": container,
                "category": category,
                "code": code,
                "name": name,
                "histKey": hk,
                "rar": it.get("rar").and_then(json_as_i64).unwrap_or(0),
                "ilvl": dko_sim::items::item_level(it),
                "gl": it.get("gl").and_then(json_as_i64).unwrap_or(0),
                "gq": it.get("gq").and_then(json_as_i64).unwrap_or(0),
                "amount": it.get("n").or_else(|| it.get("amt")).and_then(json_as_i64).unwrap_or(1),
                "lock": it.get("lock").and_then(Value::as_bool).unwrap_or(false),
                "ancient": it.get("ancient").and_then(Value::as_bool).unwrap_or(false),
                "shiny": dko_sim::items::is_shiny(it),
                "steamTradable": steam_tradable(it),
            }));
        }
    }

    let hero_lvl = ledger.st["hero"]["lvl"].as_i64().unwrap_or(1);
    let gold = ledger
        .st
        .get("gold")
        .or_else(|| ledger.st.get("hero").and_then(|h| h.get("gold")))
        .and_then(json_as_i64)
        .unwrap_or(0);
    let stars = ledger
        .st
        .get("mats")
        .and_then(|m| m.get("dawnflame"))
        .and_then(json_as_i64)
        .unwrap_or(0);

    let inv_count = ledger.st.get("inv").and_then(Value::as_array).map_or(0, Vec::len);
    let mats = ledger.st.get("mats").cloned().unwrap_or_else(|| json!({}));

    let doc = json!({
        "heroLvl": hero_lvl,
        "gold": gold,
        "stars": stars,
        "invCount": inv_count,
        "mats": mats,
        "items": rows,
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
    let tmp = dir.join("tradable-items.json.tmp");
    let dst = dir.join("tradable-items.json");
    if std::fs::write(&tmp, serialized.as_bytes()).is_ok() && std::fs::rename(&tmp, &dst).is_ok() {
        *last_written = Some(serialized);
    }
}

fn find_item_in_containers<'a>(ledger: &'a DkoLedger, item_id: i64) -> Option<(&'static str, &'a Value)> {
    for container in ["inv", "stash", "sbag"] {
        if let Some(arr) = ledger.st.get(container).and_then(Value::as_array) {
            if let Some(it) = arr
                .iter()
                .find(|v| v.get("id").and_then(json_as_i64) == Some(item_id))
            {
                return Some((container, it));
            }
        }
    }
    None
}

fn compute_price_stats(points: &[Value]) -> (usize, Option<i64>, Option<i64>, Option<i64>) {
    let mut vals: Vec<i64> = points
        .iter()
        .filter_map(|p| {
            if let Some(n) = json_as_i64(p) {
                Some(n)
            } else if let Some(arr) = p.as_array() {
                arr.get(1).and_then(json_as_i64)
            } else if let Some(obj) = p.as_object() {
                obj.get("price")
                    .or_else(|| obj.get("p"))
                    .and_then(json_as_i64)
            } else {
                None
            }
        })
        .filter(|&v| v > 0)
        .collect();
    if vals.is_empty() {
        return (0, None, None, None);
    }
    vals.sort_unstable();
    let n = vals.len();
    let med = if n % 2 == 1 {
        vals[n / 2]
    } else {
        (vals[n / 2 - 1] + vals[n / 2]) / 2
    };
    (n, Some(med), Some(vals[0]), Some(vals[n - 1]))
}

fn check_suspect_price(cur: &str, price: i64, samples: usize, median: Option<i64>) -> Option<String> {
    let is_stars = cur == "stars";
    if samples >= TH_ODD_MIN_N {
        if let Some(med) = median {
            let odd_floor = if is_stars { 50 } else { 100_000 };
            if price >= med.saturating_mul(TH_ODD_X) && price >= odd_floor {
                return Some(format!(
                    "price {price} >= {TH_ODD_X}x 7d median ({med}) — may trigger official 'odd' suspect review"
                ));
            }
            if price.saturating_mul(TH_ODD_X) <= med && med >= odd_floor {
                return Some(format!(
                    "price {price} <= 1/{TH_ODD_X} 7d median ({med}) — may trigger official 'cheap' suspect review"
                ));
            }
        }
    } else {
        let big_floor = if is_stars { TH_BIG_STARS } else { TH_BIG_GOLD };
        if price >= big_floor {
            return Some(format!(
                "insufficient history (n={samples}) and price {price} >= {big_floor} — may trigger official 'big' suspect review"
            ));
        }
    }
    None
}

pub async fn report_order(
    ipc: &CoreIpcClient,
    order_id: &str,
    status: DkoTradeOrderStatus,
    message: Option<String>,
    result: Option<Value>,
) {
    report(ipc, order_id, status, message, result).await;
}

async fn report(
    ipc: &CoreIpcClient,
    order_id: &str,
    status: DkoTradeOrderStatus,
    message: Option<String>,
    result: Option<Value>,
) {
    let _ = ipc
        .dko_trade_report(order_id, status, message, result)
        .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn process_manual_trade_order(
    ipc: &CoreIpcClient,
    client: &DkoBackendClient,
    steam_id: &str,
    worker_data_dir: Option<&Path>,
    enable_manual_trade_house: bool,
    order: &DkoTradeOrder,
    nc: &mut NetClientState,
    ledger: &mut DkoLedger,
    pacer: &mut CombatPacer,
    clock_anchor: &mut Option<SimClockAnchor>,
    oracle_state: &mut OracleSessionState,
    segments_synced: &mut u64,
    fence: &mut DkoAccountFence,
    stop_rx: &mut watch::Receiver<bool>,
) {
    if order.action.is_write() && !enable_manual_trade_house {
        report(
            ipc,
            &order.order_id,
            DkoTradeOrderStatus::Rejected,
            Some("manual Trading House writes are disabled on worker-dko".into()),
            None,
        )
        .await;
        return;
    }

    match order.action {
        DkoTradeAction::Price => {
            let hk = order.hist_key.as_deref().unwrap_or("");
            let cur = order.currency.as_deref().unwrap_or("stars");
            match client.trade_price(hk, cur).await {
                Ok(resp) => {
                    let (samples, median, min_p, max_p) = compute_price_stats(&resp.points);
                    report(
                        ipc,
                        &order.order_id,
                        DkoTradeOrderStatus::Done,
                        Some(format!(
                            "samples={samples} median={} cur={cur}",
                            median.map_or_else(|| "none".into(), |v| v.to_string())
                        )),
                        Some(json!({
                            "histKey": hk,
                            "currency": cur,
                            "samples": samples,
                            "median": median,
                            "min": min_p,
                            "max": max_p,
                            "points": resp.points,
                        })),
                    )
                    .await;
                }
                Err(e) => {
                    report(
                        ipc,
                        &order.order_id,
                        DkoTradeOrderStatus::Rejected,
                        Some(format!("trade_price failed: {e}")),
                        None,
                    )
                    .await;
                }
            }
        }
        DkoTradeAction::View => match client.trade_view(&json!({ "page": 0 })).await {
            Ok(resp) => {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Done,
                    Some(format!("mine={} bids={}", resp.mine.len(), resp.bids.len())),
                    Some(json!({
                        "mine": resp.mine,
                        "bids": resp.bids,
                        "held": resp.held,
                        "box": resp.box_data,
                    })),
                )
                .await;
            }
            Err(e) => {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some(format!("trade_view failed: {e}")),
                    None,
                )
                .await;
            }
        },
        DkoTradeAction::List => {
            if fence.blocked_unknown.is_some() {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some("account has an active BlockedUnknown fence; reconcile first".into()),
                    None,
                )
                .await;
                return;
            }
            let hero_lvl = ledger.st["hero"]["lvl"].as_i64().unwrap_or(1);
            if hero_lvl < TH_MIN_LEVEL {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some(format!("hero level {hero_lvl} < required {TH_MIN_LEVEL}")),
                    None,
                )
                .await;
                return;
            }
            let item_id = order.item_id.unwrap_or(0);
            let Some((container, it)) = find_item_in_containers(ledger, item_id) else {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some(format!("item {item_id} not found in inv/stash/sbag")),
                    None,
                )
                .await;
                return;
            };
            if it.get("lock").and_then(Value::as_bool).unwrap_or(false) {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some(format!("item {item_id} ({container}) is locked")),
                    None,
                )
                .await;
                return;
            }
            if !tradable(it) {
                report(
                    ipc,
                    &order.order_id,
                    DkoTradeOrderStatus::Rejected,
                    Some(format!("item {item_id} ({container}) is not tradable")),
                    None,
                )
                .await;
                return;
            }
            let price = order.price.unwrap_or(0);
            let cur = order.currency.as_deref().unwrap_or("stars");
            let dur = order.dur.unwrap_or(0);
            let hk = trade_house_hist_key(it);

            // Suspect-price guardrail before dispatching write.
            if !order.allow_suspect_price {
                if let Ok(pr) = client.trade_price(&hk, cur).await {
                    let (samples, median, min_p, max_p) = compute_price_stats(&pr.points);
                    if let Some(warn) = check_suspect_price(cur, price, samples, median) {
                        report(
                            ipc,
                            &order.order_id,
                            DkoTradeOrderStatus::Rejected,
                            Some(format!("{warn} (re-submit with allowSuspectPrice=true to override)")),
                            Some(json!({
                                "suspectBlocked": true,
                                "histKey": hk,
                                "samples": samples,
                                "median": median,
                                "min": min_p,
                                "max": max_p,
                            })),
                        )
                        .await;
                        return;
                    }
                }
            }

            dispatch_fenced_th_op(
                ipc,
                client,
                steam_id,
                worker_data_dir,
                order,
                "th_list",
                Some(item_id),
                nc,
                ledger,
                pacer,
                clock_anchor,
                oracle_state,
                segments_synced,
                fence,
                stop_rx,
                move |c, tick, transient, rid| {
                    let cur_s = cur.to_string();
                    async move {
                        c.op_th_list(tick, &transient, &rid, item_id, price, &cur_s, "fix", dur, 0)
                            .await
                    }
                },
            )
            .await;
        }
        DkoTradeAction::Cancel => {
            let lid = order.listing_id.unwrap_or(0);
            dispatch_fenced_th_op(
                ipc,
                client,
                steam_id,
                worker_data_dir,
                order,
                "th_cancel",
                Some(lid),
                nc,
                ledger,
                pacer,
                clock_anchor,
                oracle_state,
                segments_synced,
                fence,
                stop_rx,
                move |c, tick, transient, rid| async move {
                    c.op_th_cancel(tick, &transient, &rid, lid).await
                },
            )
            .await;
        }
        DkoTradeAction::Collect => {
            dispatch_fenced_th_op(
                ipc,
                client,
                steam_id,
                worker_data_dir,
                order,
                "th_collect",
                None,
                nc,
                ledger,
                pacer,
                clock_anchor,
                oracle_state,
                segments_synced,
                fence,
                stop_rx,
                move |c, tick, transient, rid| async move {
                    c.op_th_collect(tick, &transient, &rid).await
                },
            )
            .await;
        }
        DkoTradeAction::PackMat => {
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some("pack_mat must be executed on the sim-step intent path".into()),
                None,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_fenced_th_op<'a, F, Fut>(
    ipc: &CoreIpcClient,
    client: &'a DkoBackendClient,
    steam_id: &str,
    worker_data_dir: Option<&Path>,
    order: &DkoTradeOrder,
    op_name: &str,
    ref_id: Option<i64>,
    nc: &mut NetClientState,
    ledger: &mut DkoLedger,
    pacer: &mut CombatPacer,
    clock_anchor: &mut Option<SimClockAnchor>,
    oracle_state: &mut OracleSessionState,
    segments_synced: &mut u64,
    fence: &mut DkoAccountFence,
    stop_rx: &mut watch::Receiver<bool>,
    call: F,
) where
    F: FnOnce(&'a DkoBackendClient, u64, Value, String) -> Fut,
    Fut: std::future::Future<Output = dko_backend::Result<OpOutcome>>,
{
    if fence.blocked_unknown.is_some() {
        report(
            ipc,
            &order.order_id,
            DkoTradeOrderStatus::Rejected,
            Some("account has an active BlockedUnknown fence; reconcile first".into()),
            None,
        )
        .await;
        return;
    }
    if let Err(e) = nc.cut(&ledger.st, ledger.tick().max(0) as u64, ledger.rng2.s) {
        report(
            ipc,
            &order.order_id,
            DkoTradeOrderStatus::Rejected,
            Some(format!("nc.cut failed before {op_name}: {e}")),
            None,
        )
        .await;
        return;
    }
    match settle_outbox(
        client,
        nc,
        ledger,
        pacer,
        clock_anchor,
        oracle_state,
        segments_synced,
        stop_rx,
    )
    .await
    {
        Ok(true) if !*stop_rx.borrow() => {}
        Ok(_) => {
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("outbox did not settle before {op_name}; retry later")),
                None,
            )
            .await;
            return;
        }
        Err(e) => {
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("settle_outbox error before {op_name}: {e}")),
                None,
            )
            .await;
            return;
        }
    }

    let rid = nc.next_rid();
    let transient = ledger.transient().unwrap_or_else(|_| json!({}));
    let tick = ledger.tick().max(0) as u64;

    fence.blocked_unknown = Some(BlockedUnknownRecord {
        op: op_name.to_string(),
        rid: rid.clone(),
        item_id: ref_id,
        reason: "in_flight_before_response".to_string(),
        recorded_at_ms: now_utc_ms_u64(),
    });
    if let Err(fe) = save_fence(worker_data_dir, steam_id, fence) {
        fence.blocked_unknown = None;
        report(
            ipc,
            &order.order_id,
            DkoTradeOrderStatus::Rejected,
            Some(format!("failed to persist pre-dispatch fence: {fe}")),
            None,
        )
        .await;
        return;
    }

    match call(client, tick, transient, rid.clone()).await {
        Ok(OpOutcome::Adopted { response }) => {
            fence.blocked_unknown = None;
            let _ = save_fence(worker_data_dir, steam_id, fence);
            let sel = response.into_select_response();
            let mut opt = Some(ledger.clone());
            adopt_into_runtime(&mut opt, nc, &sel, pacer, clock_anchor, oracle_state);
            if let Some(adopted) = opt {
                *ledger = adopted;
            }
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Done,
                Some(format!("{op_name} succeeded (rid={rid})")),
                Some(json!({ "op": op_name, "rid": rid })),
            )
            .await;
        }
        Ok(OpOutcome::Resync { reason, resync }) => {
            fence.blocked_unknown = None;
            let _ = save_fence(worker_data_dir, steam_id, fence);
            let mut opt = Some(ledger.clone());
            adopt_into_runtime(&mut opt, nc, &resync, pacer, clock_anchor, oracle_state);
            if let Some(adopted) = opt {
                *ledger = adopted;
            }
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("{op_name} triggered resync ({reason}); state synced, please retry if needed")),
                None,
            )
            .await;
        }
        Ok(OpOutcome::Rejected { code, detail, .. }) => {
            fence.blocked_unknown = None;
            let _ = save_fence(worker_data_dir, steam_id, fence);
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("{op_name} rejected ({code}): {detail}")),
                None,
            )
            .await;
        }
        Ok(OpOutcome::ShopOnly { .. }) => {
            fence.blocked_unknown = None;
            let _ = save_fence(worker_data_dir, steam_id, fence);
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("{op_name} returned unexpected ShopOnly response")),
                None,
            )
            .await;
        }
        Ok(OpOutcome::BlockedUnknown { reason, .. }) => {
            fence.blocked_unknown = Some(BlockedUnknownRecord {
                op: op_name.to_string(),
                rid: rid.clone(),
                item_id: ref_id,
                reason: reason.clone(),
                recorded_at_ms: now_utc_ms_u64(),
            });
            let _ = save_fence(worker_data_dir, steam_id, fence);
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::BlockedUnknown,
                Some(format!("{op_name} outcome unknown (rid={rid}): {reason} — zero retry, reconcile via view")),
                None,
            )
            .await;
        }
        Err(e) => {
            fence.blocked_unknown = None;
            let _ = save_fence(worker_data_dir, steam_id, fence);
            report(
                ipc,
                &order.order_id,
                DkoTradeOrderStatus::Rejected,
                Some(format!("{op_name} error: {e}")),
                None,
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_stats_and_suspect_guardrails_match_official_rules() {
        let pts = vec![json!([1, 100]), json!([2, 120]), json!([3, 110])];
        let (n, med, mn, mx) = compute_price_stats(&pts);
        assert_eq!((n, med, mn, mx), (3, Some(110), Some(100), Some(120)));

        // Normal price passes
        assert!(check_suspect_price("stars", 105, n, med).is_none());
        // 10x median triggers odd
        assert!(check_suspect_price("stars", 1100, n, med).is_some());
        // 1/10 median triggers cheap
        assert!(check_suspect_price("stars", 11, n, med).is_some());
        // Low history + huge amount triggers big
        assert!(check_suspect_price("stars", 5_000, 1, Some(100)).is_some());
        assert!(check_suspect_price("gold", 50_000_000, 0, None).is_some());
        assert!(check_suspect_price("gold", 49_999_999, 0, None).is_none());
    }

    #[test]
    fn hist_key_matches_trade_house_gdscript() {
        assert_eq!(
            trade_house_hist_key(&json!({"slot": "pouch", "pouch": "gold_3"})),
            "pouch:gold_3"
        );
        assert_eq!(
            trade_house_hist_key(&json!({"slot": "sigil", "sig": "s_crit"})),
            "sigil:s_crit"
        );
        assert_eq!(
            trade_house_hist_key(&json!({"slot": "stone", "base": "sp_mult", "gl": 12, "gq": 5})),
            "sp_mult:2:1"
        );
    }
}
