//! Batch Steam Market purchase (TF2 Mann Co. Key / Steam Sack of Gems)
//! and one-way Trade Offer gifting orchestrator, ported from Cyber's `steam-gift` module.
//!
//! Safety invariants:
//! - Gated behind explicit `--enable-steam-gift` (default `false`, fail-closed).
//! - Write-ahead atomic persistence (`steam-gift-batches.json`); restart always parks batches
//!   (`running = false`) and converts any interrupted `sending` row to `unknown` (zero blind replay).
//! - Recipient trade offer tokens are persisted only via Windows DPAPI (`dpapi_protect_json`).
//! - Global 10s write cadence per queue (`purchase` / `gift`) plus shared `SteamRequestGate`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use a3_market::{
    approve_gift_confirmation, assert_gift_quote_matches_wallet, compute_gift_affordable,
    currency_id, fetch_mobile_confirmations, is_valid_numeric_id, matches_gift_offer,
    parse_gift_reserve_minor, parse_tradable_after_ms, parse_trade_link, query_econ_service,
    query_steam_time_offset, read_buy_order_status, read_gift_billing, read_gift_inventory,
    read_gift_orderbook, read_gift_purchase_history, read_gift_target, read_gift_wallet,
    read_open_buy_orders, sanitize_gift_message, select_unique_confirmation_by_type,
    submit_cancel_buy_order, submit_create_buy_order, submit_gift_trade_offer,
    validate_identity_secret_b64, ApproveConfirmationOutcome, CommunityError, CreateBuyOrderOutcome,
    GiftInventoryItem, GiftOfferAsset, GiftProduct, GiftResponseSummary, GiftTargetIdentity,
    ListingError, ParsedTradeLink, PurchasedReceipt, SendGiftOfferOutcome, SteamRequestGate,
    MARKET_CONFIRMATION_TYPE_BUY_ORDER, MARKET_CONFIRMATION_TYPE_TRADE_OFFER, STEAM_ID64_BASE,
};
use a3_proxy::clash::{ManagedClashGroupSnapshot, ManagedMihomoPool, ParsedClashNode};
use a3_proxy::ProxySpec;
use a3_win::dpapi::{dpapi_protect_json, dpapi_unprotect_json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::daemon::sanitize_public_error;
use platform_pool::pool_types::{load_clash_nodes_from_source, select_clash_node};
use crate::price_refresh::acquire_market_web_cookies;
use platform_pool::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, check_existing_account_block,
    ensure_steam_id_not_disabled_in_pool, load_credential_from_pool, resolve_account_proxy_binding,
    AccountProxyBindingResolution,
};
use platform_pool::pool_types::acquire_exclusive_lock_file;
use crate::web_projection::LivePoolDiskSnapshot;

const GIFT_BATCHES_FILENAME: &str = "steam-gift-batches.json";
const GIFT_INVENTORY_CACHE_FILENAME: &str = "steam-gift-inventory-cache.json";
const INVENTORY_REFRESH_CHECKPOINT_EVERY: usize = 20;
const MAX_BATCH_ACCOUNTS: usize = 500;
const MAX_GIFT_ASSETS: usize = 500;
const MAX_SINGLE_OFFER_ASSETS: usize = 100;
const WRITE_GAP_MS: i64 = 1_500;
const BUY_ORDER_CANCEL_AFTER_MS: i64 = 120_000;
const PLAN_TTL_MS: i64 = 15 * 60 * 1_000;
const PREVIEW_ORDERBOOK_CACHE_TTL_MS: i64 = 45_000;
const PREVIEW_TAIL_RETRY_ROUNDS: usize = 2;
const PREVIEW_INVENTORY_CACHE_TTL_MS: i64 = 5 * 60 * 1_000;
const EXEC_PREFLIGHT_REUSE_TTL_MS: i64 = 5 * 60 * 1_000;
const SESSION_CACHE_TTL_MS: i64 = 20 * 60 * 1000;
const SHARED_CLASH_TTL_MS: i64 = 6 * 60 * 60 * 1000;
const SHARED_CLASH_IDLE_RECLAIM_MS: i64 = 5 * 60 * 1000;
const SHARED_CLASH_RETIRE_GRACE_MS: i64 = 60 * 1000;
const MAX_CLASH_ISOLATION_PROBES: usize = 24;
const MAX_PREVIEW_CONCURRENCY: usize = 24;
const MAX_EXEC_CONCURRENCY_PER_KIND: usize = 8;
// Reserve at least 6 of 8 gift slots for active dispatch (`confirmation` / `queued`) so
// unclaimed `offered` rows can never starve new senders or subsequent batches.
const MAX_GIFT_PASSIVE_CONCURRENCY: usize = 2;
const MAX_GIFT_WRITE_WAIT_MS: i64 = 15_000;

fn is_gift_active_dispatch_state(state: &str) -> bool {
    matches!(state, "confirmation" | "queued")
}

fn gift_dispatch_priority(state: &str) -> u8 {
    match state {
        "confirmation" => 0,
        "queued" => 1,
        "settling" => 2,
        "unknown" => 3,
        "offered" => 4,
        "escrow" | "email" => 5,
        _ => 6,
    }
}

fn next_gift_offered_poll_delay_ms(sent_at_ms: Option<i64>, now_ms: i64) -> i64 {
    let age_ms = sent_at_ms
        .filter(|&t| t > 0)
        .map(|t| now_ms.saturating_sub(t))
        .unwrap_or(0);
    if age_ms < 5 * 60 * 1_000 {
        60_000
    } else if age_ms < 30 * 60 * 1_000 {
        180_000
    } else if age_ms < 6 * 60 * 60 * 1_000 {
        600_000
    } else {
        1_800_000
    }
}

fn compute_median_i64(values: &[i64]) -> i64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

// Dedicated gate tuned for multi-exit Clash pool: preserves per-account 1s spacing and
// per-exit 350ms pacing + isolated 429 cooldown without freezing unrelated healthy exits.
fn new_gift_request_gate(stop_rx: Option<tokio::sync::watch::Receiver<bool>>) -> SteamRequestGate {
    let gate = SteamRequestGate::new(30, 1_000, 1_200, 180_000)
        .with_exit_gap_ms(350)
        .with_soft_global_429_damper_ms(0);
    match stop_rx {
        Some(rx) => gate.with_stop_rx(rx),
        None => gate,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreviewRetryClass {
    /// Cached Steam Web cookie rejected (401/403/login redirect) or session fetch transient failure.
    SessionInvalid,
    /// Transient transport/network/5xx/429 error safe to auto-retry in read-only preview.
    TransientNetwork,
    /// Deterministic business/config failure (missing proxy/MAFile, open buy order, balance/currency mismatch).
    Permanent,
}

fn classify_preview_retryability(reason: &str) -> PreviewRetryClass {
    let lower = reason.to_ascii_lowercase();
    if reason.contains("重定向至登录页")
        || reason.contains("Cookie 未被接受")
        || reason.contains("拒绝访问（HTTP 401")
        || reason.contains("拒绝访问（HTTP 403")
        || reason.contains("获取 Steam Web Cookies 失败")
    {
        return PreviewRetryClass::SessionInvalid;
    }
    // Never retry explicit business/config rejections.
    if reason.contains("未绑定代理")
        || reason.contains("代理状态异常")
        || reason.contains("缺少手机确认密钥")
        || reason.contains("仍有求购买单")
        || reason.contains("仍有购买安全确认")
        || reason.contains("库存已变化")
        || reason.contains("原请求仍需回查")
        || reason.contains("原批次中未找到")
        || reason.contains("币种不一致")
        || reason.contains("币种发生变化")
        || reason.contains("价格步长尚未核实")
        || reason.contains("最低金额尚未核实")
        || reason.contains("需在 Steam 补充资料")
        || reason.contains("已禁用")
        || reason.contains("保留额")
    {
        return PreviewRetryClass::Permanent;
    }
    if reason.contains("网络请求失败")
        || reason.contains("读取失败")
        || reason.contains("超时")
        || reason.contains("限流")
        || reason.contains("429")
        || reason.contains("HTTP 500")
        || reason.contains("HTTP 502")
        || reason.contains("HTTP 503")
        || reason.contains("HTTP 504")
        || reason.contains("HTTP 408")
        || lower.contains("timeout")
        || lower.contains("connect")
        || lower.contains("io_error")
        || lower.contains("response_body_read_error")
        || lower.contains("http_body_read_error")
        || lower.contains("reset")
        || lower.contains("closed")
        || lower.contains("broken pipe")
    {
        return PreviewRetryClass::TransientNetwork;
    }
    PreviewRetryClass::Permanent
}

fn check_gift_account_write_boundary(
    data_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    canonical_profile: &str,
    loopback_mode: bool,
) -> Result<(), String> {
    match check_existing_account_block(data_dir, canonical_profile, loopback_mode) {
        Ok(Some(block)) => {
            return Err(format!(
                "账号 {} 存在市场阻断（{}），禁止执行采购/赠送/撤单：{}",
                canonical_profile,
                block.reason_code,
                sanitize_public_error(&block.message)
            ));
        }
        Ok(None) => {}
        Err(e) => {
            return Err(format!(
                "账号 {} 市场阻断状态读取失败（fail-closed）：{}",
                canonical_profile,
                sanitize_public_error(&e)
            ));
        }
    }
    // Only block SteamGift on explicit account blocks or in-flight gift/purchase intents;
    // an unrelated A3 market listing timeout must not freeze SteamGift operations.
    let intents = a3_ledger::list_in_flight_intents(ledger_db, canonical_profile).map_err(|e| {
        format!(
            "账号 {} 未决写意图读取失败（fail-closed）：{}",
            canonical_profile,
            sanitize_public_error(&e.to_string())
        )
    })?;
    if let Some(conflict) = intents.into_iter().find(|r| {
        r.op_kind.starts_with("gift")
            || r.op_kind.starts_with("steam_gift")
            || r.op_kind.starts_with("purchase")
    }) {
        return Err(format!(
            "账号 {} 存在未决赠礼写意图（{} / {}），禁止执行采购/赠送/撤单",
            canonical_profile, conflict.op_kind, conflict.subject_id
        ));
    }
    Ok(())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn is_within_fresh_window(verified_at_ms: i64, now: i64, ttl_ms: i64) -> bool {
    verified_at_ms > 0 && now >= verified_at_ms && now - verified_at_ms <= ttl_ms
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_terminal_state(state: &str) -> bool {
    matches!(
        state,
        "complete" | "partial" | "rejected" | "cancelled" | "failed" | "skipped" | "superseded"
    )
}

fn asset_key(steamid: &str, appid: u32, contextid: &str, assetid: &str) -> String {
    format!("{steamid}:{appid}:{contextid}:{assetid}")
}

fn inventory_signature(rows: &[GiftInventoryItem]) -> String {
    let mut parts: Vec<String> = rows
        .iter()
        .map(|a| format!("{}:{}", asset_key(&a.steamid, a.appid, &a.contextid, &a.assetid), a.amount))
        .collect();
    parts.sort_unstable();
    parts.join("|")
}

fn is_valid_steam_id(raw: &str) -> bool {
    raw.len() == 17 && raw.starts_with("7656119") && raw.bytes().all(|b| b.is_ascii_digit())
}

fn is_valid_preview_id(raw: &str) -> bool {
    raw.len() == 32 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn insert_snapshot_proxies(
    snap: &ManagedClashGroupSnapshot,
    proxy_by_fp: &mut HashMap<String, ProxySpec>,
) {
    for b in &snap.nodes {
        let proxy_url = format!("http://{}:{}@127.0.0.1:{}/", b.username, b.password, b.port);
        if let Ok(spec) = ProxySpec::parse(Some(&proxy_url)) {
            proxy_by_fp.insert(b.fingerprint.clone(), spec);
        }
    }
}

async fn filter_valid_clash_nodes_binary<F, Fut>(
    nodes: &[ParsedClashNode],
    max_probes: usize,
    mut validate: F,
) -> (Vec<ParsedClashNode>, Vec<String>)
where
    F: FnMut(&[ParsedClashNode]) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let mut valid = Vec::new();
    let mut rejected = Vec::new();
    if nodes.is_empty() || max_probes == 0 {
        return (valid, rejected);
    }
    let mut queue = std::collections::VecDeque::from([(0usize, nodes.len())]);
    let mut probes = 0usize;
    while let Some((lo, hi)) = queue.pop_front() {
        if lo >= hi || probes >= max_probes {
            continue;
        }
        probes += 1;
        let slice = &nodes[lo..hi];
        if validate(slice).await {
            valid.extend_from_slice(slice);
        } else if hi - lo == 1 {
            rejected.push(slice[0].fingerprint.clone());
        } else {
            let mid = lo + (hi - lo) / 2;
            queue.push_back((lo, mid));
            queue.push_back((mid, hi));
        }
    }
    (valid, rejected)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GiftBatchKind {
    Purchase,
    Gift,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GiftFailure {
    pub steamid: String,
    pub label: String,
    pub stage: String,
    pub status: u16,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrencyTotal {
    pub currency: i64,
    pub total_fen: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spent_fen: Option<i64>,
}

fn compute_currency_totals(rows: &[GiftBatchRow]) -> Vec<CurrencyTotal> {
    let mut map: BTreeMap<i64, (i64, i64, bool)> = BTreeMap::new();
    for r in rows {
        let cur = r.currency.unwrap_or(23);
        let entry = map.entry(cur).or_insert((0, 0, false));
        entry.0 = entry.0.saturating_add(r.total_fen.unwrap_or(0));
        if let Some(spent) = r.spent_fen {
            entry.1 = entry.1.saturating_add(spent);
            entry.2 = true;
        }
    }
    map.into_iter()
        .map(|(currency, (total_fen, spent, has_spent))| CurrencyTotal {
            currency,
            total_fen,
            spent_fen: has_spent.then_some(spent),
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualCompletionRecord {
    pub at: i64,
    pub previous_state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GiftBatchRow {
    pub steamid: String,
    pub label: String,
    pub state: String,
    #[serde(default)]
    pub due_at: i64,
    #[serde(default)]
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sent_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manual_completion: Option<ManualCompletionRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_batch_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_batch_id: Option<String>,
    // Purchase fields
    #[serde(skip_serializing_if = "Option::is_none")]
    pub product: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purchased: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit_fen: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_fen: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spent_fen: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub increment: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserve: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_closed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub challenge: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purchase_response: Option<GiftResponseSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_before: Option<Vec<GiftInventoryItem>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipts: Option<Vec<PurchasedReceipt>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_pending: bool,
    // Gift fields
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assets: Vec<GiftOfferAsset>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub escrow_days: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offer_state: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_status: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gift_response: Option<GiftResponseSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_attempted_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory_verified_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_verified_at: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub resume_epoch: u64,
}

impl GiftBatchRow {
    fn is_repreviewable(&self) -> bool {
        self.state == "unknown"
            && self.quantity_mode.as_deref() == Some("max_affordable")
            && self.order_id.is_none()
            && self.challenge.is_none()
            && self
                .purchase_response
                .as_ref()
                .is_none_or(|r| r.order_id.is_none() && r.challenge_id.is_none() && !r.need_confirmation)
    }

    fn public_json(&self) -> Value {
        let mut v = serde_json::to_value(self).unwrap_or(Value::Null);
        if let Some(obj) = v.as_object_mut() {
            obj.remove("country");
            obj.remove("challenge");
            obj.remove("marker");
            obj.remove("inventoryBefore");
            obj.remove("inventoryVerifiedAt");
            obj.remove("targetVerifiedAt");
            obj.remove("resumeEpoch");
        }
        v
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GiftBatch {
    pub id: String,
    pub kind: GiftBatchKind,
    pub at: i64,
    pub running: bool,
    pub approved: bool,
    #[serde(default)]
    pub failed_accounts: Vec<GiftFailure>,
    pub rows: Vec<GiftBatchRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub totals: Option<Vec<CurrencyTotal>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<GiftTargetIdentity>,
    /// DPAPI-encrypted `ParsedTradeLink` (never exposed in API responses).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encrypted_target: Option<String>,
}

impl GiftBatch {
    fn waiting_for_repreview(&self) -> bool {
        self.kind == GiftBatchKind::Purchase
            && self.rows.iter().any(|r| r.state == "unknown")
            && self.rows.iter().all(|r| {
                is_terminal_state(&r.state)
                    || (r.state == "unknown"
                        && !r
                            .purchase_response
                            .as_ref()
                            .is_some_and(GiftResponseSummary::is_purchase_challenge))
            })
    }

    fn public_json(&self) -> Value {
        let waiting = self.waiting_for_repreview();
        let recovery_ids: Vec<&str> = if waiting {
            self.rows
                .iter()
                .filter(|r| r.is_repreviewable())
                .map(|r| r.steamid.as_str())
                .collect()
        } else {
            Vec::new()
        };
        let pending_dispatch = self
            .rows
            .iter()
            .filter(|r| matches!(r.state.as_str(), "queued" | "sending" | "confirmation"))
            .count();
        let awaiting_claim = self
            .rows
            .iter()
            .filter(|r| matches!(r.state.as_str(), "offered" | "escrow" | "email" | "settling"))
            .count();
        let completed_count = self.rows.iter().filter(|r| r.state == "complete").count();
        json!({
            "id": self.id,
            "kind": self.kind,
            "at": self.at,
            "running": self.running,
            "approved": self.approved,
            "waitingForRepreview": waiting,
            "recoveryReady": waiting && !recovery_ids.is_empty(),
            "recoveryIds": recovery_ids,
            "pendingDispatchCount": pending_dispatch,
            "awaitingClaimCount": awaiting_claim,
            "completedCount": completed_count,
            "failedAccounts": self.failed_accounts,
            "totals": self.totals,
            "target": self.target,
            "rows": self.rows.iter().map(GiftBatchRow::public_json).collect::<Vec<_>>(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedGiftState {
    version: u32,
    #[serde(default)]
    confirmation_tracking: bool,
    next_write: NextWriteClocks,
    batches: Vec<GiftBatch>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NextWriteClocks {
    purchase: i64,
    gift: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct InventoryCacheEntry {
    #[serde(default)]
    rows: Vec<GiftInventoryItem>,
    #[serde(default)]
    at: i64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    product_at: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    product_errors: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl InventoryCacheEntry {
    fn checked_at_for_product(&self, product: &str) -> i64 {
        self.product_at
            .get(product)
            .copied()
            .filter(|&t| t > 0)
            .unwrap_or(self.at)
    }

    /// Strict per-product timestamp for preview freshness reuse: when `product_at` is populated,
    /// never substitute another product's `entry.at` timestamp.
    fn strict_checked_at_for_product(&self, product: &str) -> i64 {
        if !self.product_at.is_empty() {
            self.product_at
                .get(product)
                .copied()
                .filter(|&t| t > 0)
                .unwrap_or(0)
        } else {
            self.at.max(0)
        }
    }

    fn has_product_error(&self, product: &str) -> bool {
        if self.product_errors.contains_key(product) {
            true
        } else {
            self.product_errors.is_empty() && self.error.is_some()
        }
    }

    fn rebuild_error_summary(&mut self) {
        if self.product_errors.is_empty() {
            self.error = None;
        } else {
            let joined = self
                .product_errors
                .values()
                .cloned()
                .collect::<Vec<_>>()
                .join("；");
            self.error = (!joined.is_empty()).then_some(joined);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedInventoryCache {
    version: u32,
    #[serde(default)]
    updated_at: i64,
    #[serde(default)]
    last_full_refresh_at: Option<i64>,
    #[serde(default)]
    accounts: BTreeMap<String, InventoryCacheEntry>,
}

#[derive(Debug, Clone)]
struct RecoveryRowRef {
    steamid: String,
    sent_at: i64,
    product: String,
    currency: i64,
    reserve: i64,
}

#[derive(Debug, Clone)]
struct ReplacesRef {
    batch_id: String,
    rows: Vec<RecoveryRowRef>,
}

#[derive(Debug, Clone)]
struct PendingPlan {
    id: String,
    owner: String,
    kind: GiftBatchKind,
    product: Option<String>,
    rows: Vec<GiftBatchRow>,
    failed_accounts: Vec<GiftFailure>,
    totals: Option<Vec<CurrencyTotal>>,
    target: Option<GiftTargetIdentity>,
    target_secret: Option<ParsedTradeLink>,
    replaces: Option<ReplacesRef>,
    expires_at: i64,
    submitting: bool,
}

impl PendingPlan {
    fn public_json(&self) -> Value {
        json!({
            "id": self.id,
            "kind": self.kind,
            "product": self.product,
            "rows": self.rows.iter().map(GiftBatchRow::public_json).collect::<Vec<_>>(),
            "failedAccounts": self.failed_accounts,
            "totals": self.totals,
            "target": self.target,
            "replaces": self.replaces.as_ref().map(|r| json!({ "batchId": r.batch_id })),
            "expiresAt": self.expires_at,
            "ttlMs": PLAN_TTL_MS,
        })
    }
}

#[derive(Debug, Clone)]
struct PreviewJobState {
    id: String,
    kind: GiftBatchKind,
    state: String,
    completed: usize,
    failed: usize,
    retrying: usize,
    retry_round: usize,
    total: usize,
    failed_accounts: Vec<GiftFailure>,
    plan_id: Option<String>,
    plan_view: Option<Value>,
    error: Option<String>,
    expires_at: i64,
}

impl PreviewJobState {
    fn public_json(&self) -> Value {
        json!({
            "id": self.id,
            "kind": self.kind,
            "state": self.state,
            "completed": self.completed,
            "failed": self.failed,
            "retrying": self.retrying,
            "retryRound": self.retry_round,
            "total": self.total,
            "failedAccounts": self.failed_accounts,
            "plan": self.plan_view,
            "error": self.error,
        })
    }
}

#[derive(Debug, Clone)]
struct CachedGiftSession {
    cookies_header: String,
    session_id: String,
    identity_secret: String,
    proxy: ProxySpec,
    clash_selector: Option<String>,
    fetched_at_ms: i64,
}

struct SharedClashPool {
    group_ids: Vec<String>,
    parsed_nodes: Vec<ParsedClashNode>,
    proxy_by_fp: HashMap<String, ProxySpec>,
    rejected_fps: HashSet<String>,
    created_at_ms: i64,
    last_used_at_ms: i64,
}

/// Optional loopback-only test fixtures for offline end-to-end verification.
#[derive(Debug, Clone)]
pub struct GiftTestFixtureAccount {
    pub steamid: String,
    pub label: String,
    pub cookies_header: String,
    pub session_id: String,
    pub identity_secret: String,
    pub currency: i64,
    pub balance_fen: i64,
}

#[derive(Debug, Clone)]
pub struct GiftTestOverrides {
    pub community_origin: String,
    pub steam_api_origin: String,
    pub accounts: HashMap<String, GiftTestFixtureAccount>,
    pub fast_write_gap_ms: i64,
    pub fast_cancel_after_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InflightEntry {
    kind: GiftBatchKind,
    passive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteSlotStatus {
    Reserved,
    RateLimited { wait_ms: i64 },
    Rejected,
}

struct GiftInner {
    batches: Vec<GiftBatch>,
    next_write: NextWriteClocks,
    inventory: HashMap<String, InventoryCacheEntry>,
    inventory_updated_at: i64,
    inventory_cache_seq: u64,
    plans: HashMap<String, PendingPlan>,
    preview_jobs: HashMap<String, PreviewJobState>,
    refreshing: bool,
    inflight: HashMap<String, InflightEntry>,
    closed: bool,
    journal_load_error: Option<String>,
}

enum ConfirmApprovalState {
    Approved,
    Missing,
    Deferred,
    Unknown(String),
}

pub struct SteamGiftService {
    data_dir: PathBuf,
    enabled: bool,
    gate: Arc<SteamRequestGate>,
    inner: Mutex<GiftInner>,
    inventory_cache_write_lock: Arc<Mutex<u64>>,
    sessions: AsyncMutex<HashMap<String, CachedGiftSession>>,
    session_init_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    shared_clash: AsyncMutex<Option<SharedClashPool>>,
    retiring_clash_groups: Mutex<Vec<(String, i64)>>,
    mihomo_pool: Arc<ManagedMihomoPool>,
    clash_config: Option<PathBuf>,
    only_steam_ids: Option<BTreeSet<String>>,
    test_overrides: Option<GiftTestOverrides>,
}

impl SteamGiftService {
    pub fn new(data_dir: PathBuf, enabled: bool) -> Self {
        let mut inner = GiftInner {
            batches: Vec::new(),
            next_write: NextWriteClocks::default(),
            inventory: HashMap::new(),
            inventory_updated_at: 0,
            inventory_cache_seq: 0,
            plans: HashMap::new(),
            preview_jobs: HashMap::new(),
            refreshing: false,
            inflight: HashMap::new(),
            closed: false,
            journal_load_error: None,
        };
        let file = data_dir.join(GIFT_BATCHES_FILENAME);
        match std::fs::read_to_string(&file) {
            Ok(raw) => match serde_json::from_str::<PersistedGiftState>(&raw) {
                Ok(mut persisted) if persisted.version == 1 => {
                    // Restart parks all batches and marks any interrupted `sending` or attempted
                    // `confirmation` row as `unknown` (zero blind replay on restart). Legacy
                    // journals lacking `confirmation_tracking` cannot prove whether `allow` was
                    // already dispatched, so all parked `confirmation` rows fail closed to `unknown`.
                    let legacy_journal = !persisted.confirmation_tracking;
                    for b in &mut persisted.batches {
                        b.running = false;
                        for r in &mut b.rows {
                            if r.state == "sending" {
                                r.state = "unknown".into();
                                r.message = "服务重启时原提交状态未知，请只读回查，不自动重发".into();
                            } else if (r.state == "confirmation"
                                && (r.confirmation_attempted_id.is_some() || legacy_journal))
                                || (legacy_journal
                                    && r.state == "unknown"
                                    && (r.offer_id.is_some() || r.challenge.is_some()))
                            {
                                if legacy_journal && r.confirmation_attempted_id.is_none() {
                                    r.confirmation_attempted_id =
                                        r.offer_id.clone().or_else(|| r.challenge.clone());
                                }
                                if r.state == "confirmation" {
                                    r.state = "unknown".into();
                                    r.message = "服务重启时原安全确认结果未知，仅只读回查，不自动重复确认".into();
                                }
                            }
                            if matches!(r.state.as_str(), "queued" | "held") {
                                r.inventory_verified_at = None;
                                r.target_verified_at = None;
                                r.resume_epoch = r.resume_epoch.saturating_add(1);
                            }
                            r.due_at = 0;
                        }
                    }
                    inner.batches = persisted.batches;
                    inner.next_write = persisted.next_write;
                }
                Ok(other) => {
                    inner.journal_load_error = Some(format!(
                        "归集账本版本不支持（version={}），已拒绝覆盖并暂停写入",
                        other.version
                    ));
                }
                Err(e) => {
                    inner.journal_load_error = Some(format!(
                        "归集账本解析失败，已保留原文件并拒绝写入: {e}"
                    ));
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                inner.journal_load_error = Some(format!(
                    "读取归集账本失败，已保留原文件并拒绝写入: {e}"
                ));
            }
        }
        // Load standalone inventory cache (gracefully degrades on missing/corrupted cache without blocking journal).
        let inv_file = data_dir.join(GIFT_INVENTORY_CACHE_FILENAME);
        match std::fs::read_to_string(&inv_file) {
            Ok(raw) => match serde_json::from_str::<PersistedInventoryCache>(&raw) {
                Ok(cache) if cache.version == 1 => {
                    let fallback_ref = now_ms();
                    let mut latest_at = cache.updated_at;
                    let mut account_ats: Vec<i64> = Vec::new();
                    for (sid, mut entry) in cache.accounts {
                        let ref_ms = if entry.at > 0 { entry.at } else { fallback_ref };
                        if entry.at > 0 {
                            latest_at = latest_at.max(entry.at);
                            account_ats.push(entry.at);
                        }
                        for item in &mut entry.rows {
                            if item.tradable {
                                item.tradable_after_ms = None;
                            } else if item.tradable_after_ms.is_none()
                                && !item.restriction.is_empty()
                            {
                                item.tradable_after_ms =
                                    parse_tradable_after_ms(None, &item.restriction, ref_ms);
                            }
                        }
                        inner.inventory.insert(sid, entry);
                    }
                    // Respect explicit `Some(v)` from new-format caches (including `Some(0)` when
                    // only background merges happened); only apply median recovery to legacy files
                    // that lacked `lastFullRefreshAt`.
                    inner.inventory_updated_at = match cache.last_full_refresh_at {
                        Some(v) => v.max(0),
                        None if account_ats.len() >= 5 => compute_median_i64(&account_ats),
                        None => latest_at,
                    };
                }
                Ok(other) => {
                    eprintln!(
                        "[steam-gift] ignoring unsupported inventory cache version={}",
                        other.version
                    );
                }
                Err(e) => {
                    eprintln!("[steam-gift] ignoring corrupted inventory cache: {e}");
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                eprintln!("[steam-gift] failed reading inventory cache: {e}");
            }
        }
        let mihomo_dir = data_dir.join("clash-proxies-gift");
        Self {
            data_dir,
            enabled,
            gate: Arc::new(new_gift_request_gate(None)),
            inner: Mutex::new(inner),
            inventory_cache_write_lock: Arc::new(Mutex::new(0)),
            sessions: AsyncMutex::new(HashMap::new()),
            session_init_locks: Mutex::new(HashMap::new()),
            shared_clash: AsyncMutex::new(None),
            retiring_clash_groups: Mutex::new(Vec::new()),
            mihomo_pool: Arc::new(ManagedMihomoPool::new(mihomo_dir)),
            clash_config: None,
            only_steam_ids: None,
            test_overrides: None,
        }
    }

    pub fn with_clash_config(mut self, path: Option<PathBuf>) -> Self {
        self.clash_config = path;
        self
    }

    pub fn with_only_steam_ids(mut self, only_steam_ids: Option<BTreeSet<String>>) -> Self {
        self.only_steam_ids = only_steam_ids.map(|set| {
            set.into_iter()
                .map(|s| {
                    let trimmed = s.trim();
                    trimmed.strip_prefix("m-").unwrap_or(trimmed).to_string()
                })
                .filter(|s| !s.is_empty())
                .collect()
        });
        self
    }

    fn steam_id_allowed(&self, steam_id: &str) -> bool {
        let Some(allow) = self.only_steam_ids.as_ref() else {
            return true;
        };
        let trimmed = steam_id.trim();
        let canonical = trimmed.strip_prefix("m-").unwrap_or(trimmed);
        !canonical.is_empty() && allow.contains(canonical)
    }

    fn batch_allowed_in_scope(&self, batch: &GiftBatch) -> bool {
        if self.only_steam_ids.is_none() {
            return true;
        }
        batch.rows.iter().all(|r| self.steam_id_allowed(&r.steamid))
    }

    pub fn with_stop_rx(mut self, stop_rx: tokio::sync::watch::Receiver<bool>) -> Self {
        self.gate = Arc::new(new_gift_request_gate(Some(stop_rx)));
        self
    }

    pub fn with_test_overrides(mut self, overrides: GiftTestOverrides) -> Self {
        self.test_overrides = Some(overrides);
        self
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn stop(&self) {
        let mut final_inv_cache: Option<(u64, PersistedInventoryCache)> = None;
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            for b in &mut g.batches {
                b.running = false;
            }
            // Never clobber an unreadable/corrupted journal or create an empty file when disabled.
            if g.journal_load_error.is_none()
                && (!g.batches.is_empty() || self.data_dir.join(GIFT_BATCHES_FILENAME).exists())
            {
                let _ = self.save_locked(&g);
            }
            if self.enabled
                && (!g.inventory.is_empty()
                    || self.data_dir.join(GIFT_INVENTORY_CACHE_FILENAME).exists())
            {
                final_inv_cache = Some(Self::snapshot_inventory_cache_locked(&mut g, false));
            }
        }
        if let Some((seq, payload)) = final_inv_cache {
            let _ = Self::write_inventory_cache_sync(
                &self.data_dir,
                &self.inventory_cache_write_lock,
                seq,
                &payload,
            );
        }
        if let Ok(mut retiring) = self.retiring_clash_groups.lock() {
            retiring.clear();
        }
        self.mihomo_pool.stop_all();
    }

    fn write_gap_ms(&self) -> i64 {
        self.test_overrides
            .as_ref()
            .map(|o| o.fast_write_gap_ms)
            .unwrap_or(WRITE_GAP_MS)
    }

    fn cancel_after_ms(&self) -> i64 {
        self.test_overrides
            .as_ref()
            .map(|o| o.fast_cancel_after_ms)
            .unwrap_or(BUY_ORDER_CANCEL_AFTER_MS)
    }

    fn comm_origin(&self) -> Option<&str> {
        self.test_overrides
            .as_ref()
            .map(|o| o.community_origin.as_str())
    }

    fn api_origin(&self) -> Option<&str> {
        self.test_overrides
            .as_ref()
            .map(|o| o.steam_api_origin.as_str())
    }

    fn save_locked(&self, g: &GiftInner) -> Result<(), String> {
        if let Some(ref err) = g.journal_load_error {
            return Err(err.clone());
        }
        if !self.data_dir.exists() {
            std::fs::create_dir_all(&self.data_dir)
                .map_err(|e| format!("创建数据目录失败: {e}"))?;
        }
        let path = self.data_dir.join(GIFT_BATCHES_FILENAME);
        let tmp = self.data_dir.join(format!("{GIFT_BATCHES_FILENAME}.tmp"));
        let payload = PersistedGiftState {
            version: 1,
            confirmation_tracking: true,
            next_write: g.next_write.clone(),
            batches: g.batches.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|e| format!("序列化归集账本失败: {e}"))?;
        {
            let mut f = std::fs::File::create(&tmp)
                .map_err(|e| format!("创建临时归集账本失败: {e}"))?;
            f.write_all(&bytes)
                .map_err(|e| format!("写入临时归集账本失败: {e}"))?;
            f.sync_all()
                .map_err(|e| format!("落盘刷写归集账本失败: {e}"))?;
        }
        let mut last_rename_err = None;
        for attempt in 0..3 {
            match std::fs::rename(&tmp, &path) {
                Ok(()) => {
                    last_rename_err = None;
                    break;
                }
                Err(e) if attempt < 2 && e.kind() == std::io::ErrorKind::PermissionDenied => {
                    last_rename_err = Some(e);
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => {
                    last_rename_err = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = last_rename_err {
            return Err(format!("替换归集账本失败: {e}"));
        }
        Ok(())
    }

    fn snapshot_inventory_cache_locked(
        g: &mut GiftInner,
        bump_updated_at: bool,
    ) -> (u64, PersistedInventoryCache) {
        g.inventory_cache_seq = g.inventory_cache_seq.saturating_add(1);
        if bump_updated_at {
            g.inventory_updated_at = now_ms();
        }
        let accounts: BTreeMap<String, InventoryCacheEntry> = g
            .inventory
            .iter()
            .filter(|(_, e)| e.at > 0 || !e.rows.is_empty() || e.error.is_some())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let payload = PersistedInventoryCache {
            version: 1,
            updated_at: g.inventory_updated_at,
            last_full_refresh_at: Some(g.inventory_updated_at),
            accounts,
        };
        (g.inventory_cache_seq, payload)
    }

    fn write_inventory_cache_sync(
        data_dir: &std::path::Path,
        write_lock: &Mutex<u64>,
        seq: u64,
        payload: &PersistedInventoryCache,
    ) -> Result<(), String> {
        let mut last_seq = write_lock.lock().unwrap_or_else(|e| e.into_inner());
        if seq < *last_seq {
            return Ok(());
        }
        if !data_dir.exists() {
            std::fs::create_dir_all(data_dir)
                .map_err(|e| format!("创建数据目录失败: {e}"))?;
        }
        let path = data_dir.join(GIFT_INVENTORY_CACHE_FILENAME);
        let tmp = data_dir.join(format!("{GIFT_INVENTORY_CACHE_FILENAME}.tmp.{seq}"));
        let bytes = serde_json::to_vec_pretty(payload)
            .map_err(|e| format!("序列化库存缓存失败: {e}"))?;
        {
            let mut f = std::fs::File::create(&tmp)
                .map_err(|e| format!("创建临时库存缓存失败: {e}"))?;
            f.write_all(&bytes)
                .map_err(|e| format!("写入临时库存缓存失败: {e}"))?;
            f.sync_all()
                .map_err(|e| format!("落盘刷写库存缓存失败: {e}"))?;
        }
        std::fs::rename(&tmp, &path).map_err(|e| format!("替换库存缓存失败: {e}"))?;
        *last_seq = seq;
        Ok(())
    }

    fn persist_inventory_cache_async(&self, seq: u64, payload: PersistedInventoryCache) {
        let data_dir = self.data_dir.clone();
        let write_lock = Arc::clone(&self.inventory_cache_write_lock);
        tokio::task::spawn_blocking(move || {
            if let Err(e) = Self::write_inventory_cache_sync(&data_dir, &write_lock, seq, &payload)
            {
                eprintln!("[steam-gift] failed persisting inventory cache: {e}");
            }
        });
    }

    fn check_enabled_locked(&self, g: &GiftInner) -> Result<(), String> {
        if g.closed {
            return Err("程序正在关闭".into());
        }
        if let Some(ref err) = g.journal_load_error {
            return Err(err.clone());
        }
        if !self.enabled {
            return Err(
                "余额归集（批量采购与赠送）默认关闭，请在启动 serve 时显式添加 --enable-pool-runtime --enable-steam-gift 后使用"
                    .into(),
            );
        }
        Ok(())
    }

    fn availability_locked(g: &GiftInner, a: &GiftInventoryItem) -> i64 {
        let ak = asset_key(&a.steamid, a.appid, &a.contextid, &a.assetid);
        let held: i64 = g
            .batches
            .iter()
            .flat_map(|b| b.rows.iter())
            .filter(|r| !is_terminal_state(&r.state) && r.steamid == a.steamid)
            .flat_map(|r| r.assets.iter())
            .filter(|x| asset_key(&a.steamid, x.appid, &x.contextid, &x.assetid) == ak)
            .map(|x| x.amount)
            .sum();
        a.amount.saturating_sub(held).max(0)
    }

    /// Returns `true` if a newer per-product inventory snapshot exists in local cache
    /// (`strict_checked_at_for_product > verified_at`) and shows any selected asset as missing,
    /// untradable, or insufficient in amount (or availability when `check_availability` is true).
    fn gift_assets_conflict_with_newer_cache_locked(
        g: &GiftInner,
        steamid: &str,
        assets: &[GiftOfferAsset],
        verified_at: i64,
        check_availability: bool,
    ) -> bool {
        let Some(entry) = g.inventory.get(steamid) else {
            return false;
        };
        for a in assets {
            let latest_at = entry.strict_checked_at_for_product(&a.product);
            if latest_at > verified_at {
                let found = entry.rows.iter().find(|x| {
                    x.assetid == a.assetid && x.appid == a.appid && x.contextid == a.contextid
                });
                let ok = found.is_some_and(|f| {
                    f.tradable
                        && f.amount >= a.amount
                        && (!check_availability || Self::availability_locked(g, f) >= a.amount)
                });
                if !ok {
                    return true;
                }
            }
        }
        false
    }

    fn label_for(&self, steamid: &str, disk: Option<&LivePoolDiskSnapshot>) -> String {
        if let Some(ov) = &self.test_overrides {
            if let Some(acc) = ov.accounts.get(steamid) {
                return acc.label.clone();
            }
        }
        if let Some(snap) = disk {
            if let Some(a) = snap.accounts.accounts.iter().find(|a| a.steam_id == steamid) {
                return a.account.clone();
            }
        }
        steamid.to_string()
    }

    pub fn view(&self, disk: Option<&LivePoolDiskSnapshot>) -> Value {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let accounts: Vec<Value> = if let Some(ov) = &self.test_overrides {
            let mut list: Vec<&GiftTestFixtureAccount> = ov.accounts.values().collect();
            list.sort_by(|a, b| a.steamid.cmp(&b.steamid));
            list.into_iter()
                .map(|a| {
                    let checked_at = g
                        .inventory
                        .get(&a.steamid)
                        .map(|e| e.at)
                        .filter(|&t| t > 0);
                    let cached_wallet = disk.and_then(|snap| {
                        canonicalize_account_identity(&a.steamid, None)
                            .ok()
                            .and_then(|(prof, _)| snap.wallet_cache_by_profile.get(&prof))
                    });
                    let delayed = cached_wallet.and_then(|w| w.delayed_balance_minor);
                    json!({
                        "steamid": a.steamid,
                        "label": a.label,
                        "connected": true,
                        "currency": a.currency,
                        "balanceFen": a.balance_fen,
                        "balanceMinor": a.balance_fen,
                        "delayedBalanceFen": delayed,
                        "delayedBalanceMinor": delayed,
                        "inventoryCheckedAt": checked_at,
                    })
                })
                .collect()
        } else if let Some(snap) = disk {
            snap.accounts
                .accounts
                .iter()
                .filter(|a| !a.disabled && is_valid_steam_id(&a.steam_id))
                .map(|a| {
                    let has_2fa = a.has_identity_secret;
                    let has_proxy = a.proxy.ready;
                    let wallet = snap.wallet_cache_by_profile.get(&a.profile);
                    let connected = self.enabled && has_2fa && has_proxy;
                    let checked_at = g
                        .inventory
                        .get(&a.steam_id)
                        .map(|e| e.at)
                        .filter(|&t| t > 0);
                    json!({
                        "steamid": a.steam_id,
                        "profile": a.profile,
                        "label": a.account,
                        "connected": connected,
                        "has2fa": has_2fa,
                        "hasProxy": has_proxy,
                        "currency": wallet.map(|w| w.currency),
                        "balanceFen": wallet.and_then(|w| w.balance_minor),
                        "balanceMinor": wallet.and_then(|w| w.balance_minor),
                        "delayedBalanceFen": wallet.and_then(|w| w.delayed_balance_minor),
                        "delayedBalanceMinor": wallet.and_then(|w| w.delayed_balance_minor),
                        "inventoryCheckedAt": checked_at,
                    })
                })
                .collect()
        } else {
            Vec::new()
        };

        let mut inventory = Vec::new();
        let mut inventory_errors = Vec::new();
        for (sid, entry) in &g.inventory {
            let label = self.label_for(sid, disk);
            for item in &entry.rows {
                let avail = Self::availability_locked(&g, item);
                let item_checked_at = entry.checked_at_for_product(&item.product);
                let tradable_after_ms = if item.tradable {
                    None
                } else {
                    item.tradable_after_ms.or_else(|| {
                        (!item.restriction.is_empty()).then(|| {
                            let ref_ms = if item_checked_at > 0 {
                                item_checked_at
                            } else {
                                now_ms()
                            };
                            parse_tradable_after_ms(None, &item.restriction, ref_ms)
                        })?
                    })
                };
                inventory.push(json!({
                    "steamid": item.steamid,
                    "product": item.product,
                    "appid": item.appid,
                    "contextid": item.contextid,
                    "assetid": item.assetid,
                    "hash": item.hash,
                    "name": item.name,
                    "amount": item.amount,
                    "tradable": item.tradable,
                    "restriction": item.restriction,
                    "tradableAfterMs": tradable_after_ms,
                    "label": label,
                    "available": avail,
                    "checkedAt": item_checked_at,
                }));
            }
            if let Some(err) = &entry.error {
                inventory_errors.push(json!({
                    "steamid": sid,
                    "label": label,
                    "error": err,
                }));
            }
        }
        inventory.sort_by(|a, b| {
            a["steamid"]
                .as_str()
                .cmp(&b["steamid"].as_str())
                .then_with(|| a["assetid"].as_str().cmp(&b["assetid"].as_str()))
        });

        let mut oldest_at: Option<i64> = None;
        let mut newest_at: Option<i64> = None;
        let mut cached_accounts: usize = 0;
        let active_sids: HashSet<&str> = accounts
            .iter()
            .filter_map(|a| a.get("steamid").and_then(Value::as_str))
            .collect();
        for (sid, entry) in &g.inventory {
            if !active_sids.is_empty() && !active_sids.contains(sid.as_str()) {
                continue;
            }
            if entry.at > 0 {
                cached_accounts += 1;
                oldest_at = Some(oldest_at.map_or(entry.at, |m| m.min(entry.at)));
                newest_at = Some(newest_at.map_or(entry.at, |m| m.max(entry.at)));
            }
        }

        let batches: Vec<Value> = g.batches.iter().map(GiftBatch::public_json).collect();
        json!({
            "enabled": self.enabled,
            "previewProtocol": 1,
            "previewCancellation": true,
            "journalError": g.journal_load_error,
            "accounts": accounts,
            "inventory": inventory,
            "inventoryErrors": inventory_errors,
            "inventoryUpdatedAt": (g.inventory_updated_at > 0).then_some(g.inventory_updated_at),
            "inventoryCacheSummary": {
                "lastFullRefreshAt": (g.inventory_updated_at > 0).then_some(g.inventory_updated_at),
                "oldestAt": oldest_at,
                "newestAt": newest_at,
                "cachedAccounts": cached_accounts,
            },
            "refreshing": g.refreshing,
            "batches": batches,
        })
    }

    fn account_init_lock(&self, steamid: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self
            .session_init_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(steamid.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    fn is_idle_for_clash_reclaim(&self) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.inflight.is_empty()
            && !g.refreshing
            && !g.preview_jobs.values().any(|j| j.state == "running")
    }

    fn collect_reclaimable_clash_groups(&self, now: i64) -> Vec<String> {
        let mut to_stop = Vec::new();
        {
            let mut retiring = self
                .retiring_clash_groups
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            retiring.retain(|(gid, retire_at)| {
                if now >= *retire_at {
                    to_stop.push(gid.clone());
                    false
                } else {
                    true
                }
            });
        }
        if !self.is_idle_for_clash_reclaim() {
            return to_stop;
        }
        let Ok(mut guard) = self.shared_clash.try_lock() else {
            return to_stop;
        };
        if !self.is_idle_for_clash_reclaim() {
            return to_stop;
        }
        let should_reclaim = guard.as_ref().is_some_and(|pool| {
            now.saturating_sub(pool.last_used_at_ms) >= SHARED_CLASH_IDLE_RECLAIM_MS
        });
        if should_reclaim {
            if let Some(old) = guard.take() {
                to_stop.extend(old.group_ids);
            }
        }
        to_stop
    }

    fn stop_clash_groups_async(&self, group_ids: Vec<String>) {
        if group_ids.is_empty() {
            return;
        }
        let pool = Arc::clone(&self.mihomo_pool);
        tokio::task::spawn_blocking(move || {
            for gid in group_ids {
                pool.stop_group(&gid);
            }
        });
    }

    async fn spawn_clash_chunk_with_isolation(
        &self,
        exe: &std::path::Path,
        chunk: &[ParsedClashNode],
        required_fp: Option<&str>,
    ) -> Result<(ManagedClashGroupSnapshot, Vec<String>), String> {
        let first_err = match self.mihomo_pool.spawn_ephemeral_pool_group(exe, chunk).await {
            Ok(snap) => return Ok((snap, Vec::new())),
            Err(e) => e,
        };
        if chunk.len() <= 1 {
            return Err(sanitize_public_error(&first_err.to_string()));
        }

        // Fast-fail if the required node itself is broken (avoid wasted binary splits).
        let mut required_node: Option<ParsedClashNode> = None;
        let mut other_nodes: Vec<ParsedClashNode> = Vec::with_capacity(chunk.len());
        for node in chunk {
            if required_fp.is_some_and(|fp| node.fingerprint == fp) && required_node.is_none() {
                required_node = Some(node.clone());
            } else {
                other_nodes.push(node.clone());
            }
        }
        if let Some(req) = required_node.as_ref() {
            self.mihomo_pool
                .validate_ephemeral_pool_nodes(exe, std::slice::from_ref(req))
                .await
                .map_err(|e| sanitize_public_error(&e.to_string()))?;
        }

        // Isolate malformed optional nodes via `mihomo -t` only (zero extra daemon processes).
        let (valid_others, rejected) =
            filter_valid_clash_nodes_binary(&other_nodes, MAX_CLASH_ISOLATION_PROBES, |slice| {
                let pool = Arc::clone(&self.mihomo_pool);
                let exe_buf = exe.to_path_buf();
                let owned: Vec<ParsedClashNode> = slice.to_vec();
                async move { pool.validate_ephemeral_pool_nodes(&exe_buf, &owned).await.is_ok() }
            })
            .await;

        let mut candidates = Vec::with_capacity(valid_others.len() + usize::from(required_node.is_some()));
        if let Some(req) = required_node.clone() {
            candidates.push(req);
        }
        candidates.extend(valid_others);
        if candidates.is_empty() {
            return Err(sanitize_public_error(&first_err.to_string()));
        }

        match self.mihomo_pool.spawn_ephemeral_pool_group(exe, &candidates).await {
            Ok(snap) => Ok((snap, rejected)),
            Err(e2) => {
                if let Some(req) = required_node.as_ref() {
                    if candidates.len() > 1 {
                        let snap = self
                            .mihomo_pool
                            .spawn_ephemeral_pool_group(exe, std::slice::from_ref(req))
                            .await
                            .map_err(|e| sanitize_public_error(&e.to_string()))?;
                        return Ok((snap, rejected));
                    }
                }
                Err(sanitize_public_error(&e2.to_string()))
            }
        }
    }

    async fn resolve_shared_clash_proxy(&self, selector: &str) -> Result<ProxySpec, String> {
        let mut guard = self.shared_clash.lock().await;
        let ts = now_ms();
        // Recover any unexpectedly exited Mihomo core before reusing cached listener ports.
        let recovered_specs = self.mihomo_pool.check_and_recover_dead_groups().await;
        if !recovered_specs.is_empty() {
            if let Some(pool) = guard.as_mut() {
                for (fp, spec) in recovered_specs {
                    pool.proxy_by_fp.insert(fp, spec);
                }
            }
        }
        let pool_live = guard
            .as_ref()
            .is_some_and(|pool| ts.saturating_sub(pool.created_at_ms) < SHARED_CLASH_TTL_MS);
        if pool_live {
            if let Some(pool) = guard.as_mut() {
                if let Ok(chosen) = select_clash_node(&pool.parsed_nodes, selector) {
                    if let Some(spec) = pool.proxy_by_fp.get(&chosen.fingerprint).cloned() {
                        pool.last_used_at_ms = ts;
                        return Ok(spec);
                    }
                }
            }
        }

        // Load only supported, deduplicated, verified/bound Clash nodes (+ requested node).
        let data_dir = self.data_dir.clone();
        let clash_config = self.clash_config.clone();
        let sel_owned = selector.to_string();
        let (exe, chosen, mut pool_nodes, all_nodes) = tokio::task::spawn_blocking(move || {
            let (exe_opt, _, doc) = load_clash_nodes_from_source(clash_config.as_deref(), false)?;
            let exe = exe_opt.ok_or_else(|| {
                "未找到 Mihomo 可执行文件，无法为账号代理节点建立本地转发".to_string()
            })?;
            let chosen = select_clash_node(&doc.nodes, &sel_owned)?.clone();
            let mut allow_fps: HashSet<String> = HashSet::new();
            allow_fps.insert(chosen.fingerprint.clone());
            if let Ok(net) = a3_proxy::network_store::AccountNetworkStore::new(&data_dir).load() {
                let bound_proxy_ids: HashSet<&str> = net
                    .bindings
                    .values()
                    .filter_map(|b| b.proxy_id.as_deref())
                    .collect();
                for p in &net.proxies {
                    if p.source.starts_with("clash")
                        && (p.is_healthy_for_failover() || bound_proxy_ids.contains(p.id.as_str()))
                        && !net.is_public_proxy(p)
                    {
                        if let Some(fp) = &p.clash_fingerprint {
                            allow_fps.insert(fp.clone());
                        }
                    }
                }
            }
            let mut seen = HashSet::new();
            let mut pool_nodes: Vec<_> = doc
                .nodes
                .iter()
                .filter(|n| {
                    n.supported
                        && allow_fps.contains(&n.fingerprint)
                        && seen.insert(n.fingerprint.clone())
                })
                .cloned()
                .collect();
            pool_nodes.sort_by_key(|n| n.fingerprint != chosen.fingerprint);
            Ok::<_, String>((exe, chosen, pool_nodes, doc.nodes))
        })
        .await
        .map_err(|e| format!("读取代理节点异常: {e}"))??;

        // If a live pool already exists (e.g. after a subscription refresh added new node
        // fingerprints), batch-spawn ALL missing pool nodes together in as few Mihomo cores
        // as possible instead of spawning 1 Mihomo process per missing node.
        if pool_live {
            if let Some(existing) = guard.as_mut() {
                if let Some(spec) = existing.proxy_by_fp.get(&chosen.fingerprint).cloned() {
                    existing.parsed_nodes = all_nodes;
                    existing.last_used_at_ms = now_ms();
                    return Ok(spec);
                }
            }
            let mut missing_nodes: Vec<ParsedClashNode> = if let Some(existing) = guard.as_ref() {
                pool_nodes
                    .into_iter()
                    .filter(|n| {
                        !existing.proxy_by_fp.contains_key(&n.fingerprint)
                            && (n.fingerprint == chosen.fingerprint
                                || !existing.rejected_fps.contains(&n.fingerprint))
                    })
                    .collect()
            } else {
                pool_nodes
            };
            if !missing_nodes.iter().any(|n| n.fingerprint == chosen.fingerprint) {
                missing_nodes.insert(0, chosen.clone());
            }
            missing_nodes.sort_by_key(|n| n.fingerprint != chosen.fingerprint);

            let mut added_groups = Vec::new();
            let mut added_proxies = HashMap::new();
            let mut added_rejected = Vec::new();
            for chunk in missing_nodes.chunks(ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES) {
                let req_fp = chunk
                    .iter()
                    .any(|n| n.fingerprint == chosen.fingerprint)
                    .then_some(chosen.fingerprint.as_str());
                match self
                    .spawn_clash_chunk_with_isolation(&exe, chunk, req_fp)
                    .await
                {
                    Ok((snap, rejected)) => {
                        added_groups.push(snap.group_id.clone());
                        insert_snapshot_proxies(&snap, &mut added_proxies);
                        added_rejected.extend(rejected);
                    }
                    Err(err) => {
                        if req_fp.is_some() {
                            self.stop_clash_groups_async(added_groups);
                            return Err(err);
                        }
                    }
                }
            }
            let Some(matched) = added_proxies.get(&chosen.fingerprint).cloned() else {
                self.stop_clash_groups_async(added_groups);
                return Err("Mihomo 未返回匹配的本地代理端口".into());
            };
            if let Some(existing) = guard.as_mut() {
                existing.group_ids.extend(added_groups);
                existing.proxy_by_fp.extend(added_proxies);
                existing.rejected_fps.extend(added_rejected);
                existing.parsed_nodes = all_nodes;
                existing.last_used_at_ms = now_ms();
            }
            return Ok(matched);
        }

        if !pool_nodes.iter().any(|n| n.fingerprint == chosen.fingerprint) {
            pool_nodes.insert(0, chosen.clone());
        }
        pool_nodes.sort_by_key(|n| n.fingerprint != chosen.fingerprint);

        let mut new_group_ids = Vec::new();
        let mut proxy_by_fp = HashMap::new();
        let mut rejected_fps = HashSet::new();
        for chunk in pool_nodes.chunks(ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES) {
            let req_fp = chunk
                .iter()
                .any(|n| n.fingerprint == chosen.fingerprint)
                .then_some(chosen.fingerprint.as_str());
            match self
                .spawn_clash_chunk_with_isolation(&exe, chunk, req_fp)
                .await
            {
                Ok((snap, rejected)) => {
                    new_group_ids.push(snap.group_id.clone());
                    insert_snapshot_proxies(&snap, &mut proxy_by_fp);
                    rejected_fps.extend(rejected);
                }
                Err(err) => {
                    if req_fp.is_some() {
                        self.stop_clash_groups_async(new_group_ids);
                        return Err(err);
                    }
                }
            }
        }
        let Some(matched) = proxy_by_fp.get(&chosen.fingerprint).cloned() else {
            self.stop_clash_groups_async(new_group_ids);
            return Err("Mihomo 未返回匹配的本地代理端口".into());
        };
        let created = now_ms();
        if let Some(old) = guard.replace(SharedClashPool {
            group_ids: new_group_ids,
            parsed_nodes: all_nodes,
            proxy_by_fp,
            rejected_fps,
            created_at_ms: created,
            last_used_at_ms: created,
        }) {
            if self.is_idle_for_clash_reclaim() {
                self.stop_clash_groups_async(old.group_ids);
            } else {
                // Grace period prevents cutting off in-flight HTTP calls on the 6h rotation edge.
                let retire_at = created + SHARED_CLASH_RETIRE_GRACE_MS;
                let mut retiring = self
                    .retiring_clash_groups
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                for gid in old.group_ids {
                    retiring.push((gid, retire_at));
                }
            }
        }
        Ok(matched)
    }

    async fn persist_wallet_cache(&self, wallet: &a3_market::GiftWalletInfo) {
        let data_dir = self.data_dir.clone();
        let is_loopback_test = self.test_overrides.is_some();
        let steam_id = wallet.steamid.clone();
        let currency = wallet.currency;
        let minimum = wallet.minimum;
        let increment = wallet.increment;
        let balance_minor = wallet.balance_fen;
        let delayed_balance_minor = wallet.delayed_balance_fen;
        let updated_at_ms = now_ms();
        let _ = tokio::task::spawn_blocking(move || {
            let Ok((canon_profile, canon_steam_id)) =
                canonicalize_account_identity(&steam_id, None)
            else {
                return;
            };
            let Ok(ledger_db) =
                account_ledger_path_for_mode(&data_dir, &canon_profile, is_loopback_test)
            else {
                return;
            };
            if let Some(acct_dir) = ledger_db.parent() {
                if std::fs::create_dir_all(acct_dir).is_err() {
                    return;
                }
            }
            let _ = a3_ledger::upsert_account_wallet_cache(
                &ledger_db,
                &a3_ledger::AccountWalletCacheRecord {
                    profile: canon_profile,
                    steam_id: canon_steam_id,
                    currency,
                    market_minimum: Some(minimum),
                    currency_increment: Some(increment),
                    balance_minor: Some(balance_minor),
                    delayed_balance_minor,
                    updated_at_ms,
                },
            );
        })
        .await;
    }

    async fn resolve_account_session(&self, steamid: &str) -> Result<CachedGiftSession, String> {
        if let Some(ov) = &self.test_overrides {
            let acc = ov
                .accounts
                .get(steamid)
                .ok_or_else(|| "测试夹具中未找到该账号".to_string())?;
            validate_identity_secret_b64(&acc.identity_secret).map_err(|e| e.to_string())?;
            return Ok(CachedGiftSession {
                cookies_header: acc.cookies_header.clone(),
                session_id: acc.session_id.clone(),
                identity_secret: acc.identity_secret.clone(),
                proxy: ProxySpec::Direct,
                clash_selector: None,
                fetched_at_ms: now_ms(),
            });
        }

        // Fast path: cache hit without taking per-account init lock.
        // Always refresh live Clash port from `shared_clash` so pool rotation never leaves stale ports.
        let ts = now_ms();
        let fast_hit = {
            let cache = self.sessions.lock().await;
            cache
                .get(steamid)
                .filter(|hit| ts.saturating_sub(hit.fetched_at_ms) < SESSION_CACHE_TTL_MS)
                .cloned()
        };
        if let Some(mut hit) = fast_hit {
            if let Some(sel) = hit.clash_selector.as_deref() {
                hit.proxy = self.resolve_shared_clash_proxy(sel).await?;
            }
            return Ok(hit);
        }

        // Per-SteamID lock lets up to 8 distinct accounts connect to Steam CM concurrently.
        let acct_lock = self.account_init_lock(steamid);
        let _init_guard = acct_lock.lock().await;
        let ts = now_ms();
        let slow_hit = {
            let cache = self.sessions.lock().await;
            cache
                .get(steamid)
                .filter(|hit| ts.saturating_sub(hit.fetched_at_ms) < SESSION_CACHE_TTL_MS)
                .cloned()
        };
        if let Some(mut hit) = slow_hit {
            if let Some(sel) = hit.clash_selector.as_deref() {
                hit.proxy = self.resolve_shared_clash_proxy(sel).await?;
            }
            return Ok(hit);
        }

        let data_dir = self.data_dir.clone();
        let sid_owned = steamid.to_string();
        let (cred, binding) = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let (_, canon_steam_id) = canonicalize_account_identity(&sid_owned, None)?;
            ensure_steam_id_not_disabled_in_pool(&data_dir, &canon_steam_id)?;
            let cred = load_credential_from_pool(&data_dir, &canon_steam_id)?;
            let secret = cred
                .identity_secret
                .as_deref()
                .ok_or_else(|| "该账号缺少手机确认密钥，请在账号管理中补全 MAFile".to_string())?;
            validate_identity_secret_b64(secret).map_err(|e| e.to_string())?;
            let binding = resolve_account_proxy_binding(&data_dir, &canon_steam_id);
            Ok((cred, binding))
        })
        .await
        .map_err(|e| format!("读取账号凭据线程异常: {e}"))??;

        let (proxy, clash_selector) = match binding {
            AccountProxyBindingResolution::Direct => (ProxySpec::Direct, None),
            AccountProxyBindingResolution::ManualProxy(spec) => (spec, None),
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let spec = self.resolve_shared_clash_proxy(&sel).await?;
                (spec, Some(sel))
            }
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                return Err(format!("代理状态异常: {}", sanitize_public_error(&reason)));
            }
            AccountProxyBindingResolution::Unbound => {
                return Err("该账号未绑定代理节点".into());
            }
        };

        // Reuse `steam-core`'s shared `SteamBroker` Web Cookie channel for managed accounts
        // (fail-closed on managed provider error; only fall back to standalone SteamKitProbe when
        // no shared provider is configured or it explicitly returns `Ok(None)` for unmanaged accounts).
        let wc = acquire_market_web_cookies(
            &self.data_dir,
            &cred.steam_id,
            &cred,
            &proxy,
            None,
            None,
            "steam-gift",
        )
        .await
        .map_err(|err| {
            format!(
                "获取 Steam Web Cookies 失败: {}",
                sanitize_public_error(&err)
            )
        })?;

        let cached = CachedGiftSession {
            cookies_header: wc.cookies_header.clone(),
            session_id: wc.session_id.clone(),
            identity_secret: cred.identity_secret.clone().unwrap_or_default(),
            proxy,
            clash_selector,
            fetched_at_ms: now_ms(),
        };
        let mut cache = self.sessions.lock().await;
        cache.insert(steamid.to_string(), cached.clone());
        Ok(cached)
    }

    async fn invalidate_session(&self, steamid: &str) {
        let mut cache = self.sessions.lock().await;
        cache.remove(steamid);
    }

    fn validate_ids(raw: &[String]) -> Result<Vec<String>, String> {
        if raw.is_empty() || raw.len() > MAX_BATCH_ACCOUNTS {
            return Err(format!("请选择 1–{MAX_BATCH_ACCOUNTS} 个不同账号"));
        }
        let mut seen = HashSet::new();
        for id in raw {
            if !is_valid_steam_id(id) || !seen.insert(id.as_str()) {
                return Err(format!("请选择 1–{MAX_BATCH_ACCOUNTS} 个不同账号"));
            }
        }
        Ok(raw.to_vec())
    }

    pub fn start_refresh(
        self: &Arc<Self>,
        ids: Vec<String>,
        disk: Option<&LivePoolDiskSnapshot>,
    ) -> Result<Value, String> {
        self.start_refresh_with_mode(ids, None, disk)
    }

    pub fn start_refresh_with_mode(
        self: &Arc<Self>,
        ids: Vec<String>,
        full_refresh: Option<bool>,
        disk: Option<&LivePoolDiskSnapshot>,
    ) -> Result<Value, String> {
        let ids = Self::validate_ids(&ids)?;
        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            self.check_enabled_locked(&g)?;
            if g.refreshing {
                return Err("库存正在读取".into());
            }
            g.refreshing = true;
            for id in &ids {
                g.inventory.entry(id.clone()).or_insert(InventoryCacheEntry {
                    rows: Vec::new(),
                    at: 0,
                    product_at: BTreeMap::new(),
                    product_errors: BTreeMap::new(),
                    error: None,
                });
            }
        }
        let svc = Arc::clone(self);
        tokio::spawn(async move {
            let sem = Arc::new(tokio::sync::Semaphore::new(MAX_PREVIEW_CONCURRENCY));
            let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let any_succeeded = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let total_ids = ids.len();
            let mut handles = Vec::with_capacity(total_ids);
            for id in ids {
                let svc = Arc::clone(&svc);
                let sem = Arc::clone(&sem);
                let completed = Arc::clone(&completed);
                let any_succeeded = Arc::clone(&any_succeeded);
                handles.push(tokio::spawn(async move {
                    let _permit = sem.acquire_owned().await.ok();
                    enum RefreshOutcome {
                        Products {
                            ok_parts: Vec<(&'static str, i64, Vec<GiftInventoryItem>)>,
                            failed_parts: Vec<(&'static str, i64, String)>,
                        },
                        SessionError(String),
                    }
                    let outcome = match svc.resolve_account_session(&id).await {
                        Ok(sess) => {
                            let mut ok_parts = Vec::new();
                            let mut failed_parts = Vec::new();
                            for p in GiftProduct::all() {
                                let req_ts = now_ms();
                                match read_gift_inventory(
                                    &id,
                                    &[p],
                                    &sess.cookies_header,
                                    &sess.proxy,
                                    &svc.gate,
                                    svc.comm_origin(),
                                )
                                .await
                                {
                                    Ok(part) => {
                                        // Use request start timestamp so slower reads never claim fresher
                                        // timestamps than concurrent updates completed during the fetch.
                                        ok_parts.push((p.key(), req_ts, part));
                                    }
                                    Err(e) => {
                                        if matches!(
                                            e,
                                            a3_market::ListingError::Community(
                                                a3_market::CommunityError::SessionInvalid(_)
                                            )
                                        ) {
                                            svc.invalidate_session(&id).await;
                                        }
                                        failed_parts.push((
                                            p.key(),
                                            req_ts,
                                            format!("{}库存读取失败", p.display_name()),
                                        ));
                                    }
                                }
                            }
                            RefreshOutcome::Products {
                                ok_parts,
                                failed_parts,
                            }
                        }
                        Err(e) => RefreshOutcome::SessionError(sanitize_gift_message(&e)),
                    };
                    let mut checkpoint: Option<(u64, PersistedInventoryCache)> = None;
                    if let Ok(mut g) = svc.inner.lock() {
                        let entry = g.inventory.entry(id).or_insert(InventoryCacheEntry {
                            rows: Vec::new(),
                            at: 0,
                            product_at: BTreeMap::new(),
                            product_errors: BTreeMap::new(),
                            error: None,
                        });
                        match outcome {
                            RefreshOutcome::Products {
                                ok_parts,
                                failed_parts,
                            } => {
                                // Only replace products whose fetch is not older than a newer cached snapshot;
                                // preserve per-product timestamps and per-product errors independently.
                                let prev_at = entry.at;
                                if prev_at > 0 && entry.product_at.is_empty() {
                                    for old_item in &entry.rows {
                                        entry
                                            .product_at
                                            .entry(old_item.product.clone())
                                            .or_insert(prev_at);
                                    }
                                }
                                let mut any_part_applied = false;
                                let merge_now = now_ms();
                                for (pkey, fetched_at, part) in ok_parts {
                                    let existing_at =
                                        entry.product_at.get(pkey).copied().unwrap_or(0);
                                    if existing_at > fetched_at && existing_at <= merge_now {
                                        continue;
                                    }
                                    entry.rows.retain(|a| a.product != pkey);
                                    entry.rows.extend(part);
                                    entry.product_at.insert(pkey.to_string(), fetched_at);
                                    entry.product_errors.remove(pkey);
                                    entry.at = entry.at.max(fetched_at);
                                    any_part_applied = true;
                                }
                                for (pkey, failed_at, msg) in failed_parts {
                                    let existing_at =
                                        entry.product_at.get(pkey).copied().unwrap_or(0);
                                    if existing_at <= failed_at || existing_at > merge_now {
                                        entry.product_errors.insert(pkey.to_string(), msg);
                                    }
                                }
                                if any_part_applied {
                                    any_succeeded.store(true, std::sync::atomic::Ordering::Relaxed);
                                }
                                entry.rebuild_error_summary();
                            }
                            RefreshOutcome::SessionError(err) => {
                                // Preserve existing cached rows on transient session/proxy failure;
                                // mark account-level error so all products fail closed until re-read.
                                entry.product_errors.clear();
                                entry.error = Some(err);
                            }
                        }
                        let done = completed.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                        if done % INVENTORY_REFRESH_CHECKPOINT_EVERY == 0 && done < total_ids {
                            // Mid-refresh checkpoints persist progress without claiming full refresh completion early.
                            checkpoint = Some(Self::snapshot_inventory_cache_locked(&mut g, false));
                        }
                    }
                    if let Some((seq, payload)) = checkpoint {
                        svc.persist_inventory_cache_async(seq, payload);
                    }
                }));
            }
            for h in handles {
                let _ = h.await;
            }
            let final_snap = if let Ok(mut g) = svc.inner.lock() {
                g.refreshing = false;
                let is_bulk = match full_refresh {
                    Some(flag) => flag,
                    None => total_ids > 1 || g.inventory.values().filter(|e| e.at > 0).count() <= 1,
                };
                let bump = any_succeeded.load(std::sync::atomic::Ordering::Relaxed)
                    && (is_bulk || (full_refresh.is_none() && g.inventory_updated_at == 0));
                Some(Self::snapshot_inventory_cache_locked(&mut g, bump))
            } else {
                None
            };
            if let Some((seq, payload)) = final_snap {
                svc.persist_inventory_cache_async(seq, payload);
            }
        });
        Ok(self.view(disk))
    }

    pub async fn handle_preview_request(
        self: &Arc<Self>,
        owner: String,
        kind: GiftBatchKind,
        input: Value,
        disk: Option<Arc<LivePoolDiskSnapshot>>,
    ) -> Result<Value, String> {
        let preview_req_id = input
            .get("previewRequestId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let is_poll = input.get("poll").and_then(Value::as_bool).unwrap_or(false);
        let is_cancel = input.get("cancel").and_then(Value::as_bool).unwrap_or(false);

        if let Some(req_id) = preview_req_id {
            if !is_valid_preview_id(&req_id) {
                return Err("预览请求无效，请重新预览".into());
            }
            let job_key = format!("{owner}:{kind:?}:{req_id}");
            let ts = now_ms();
            let existing = {
                let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                self.check_enabled_locked(&g)?;
                g.preview_jobs
                    .retain(|_, j| j.state == "running" || j.expires_at >= ts);
                if let Some(job) = g.preview_jobs.get_mut(&job_key) {
                    let removed_pid = if is_cancel {
                        let pid = job.plan_id.take();
                        job.plan_view = None;
                        job.state = "cancelled".into();
                        job.expires_at = ts + PLAN_TTL_MS;
                        pid
                    } else {
                        None
                    };
                    let view = job.public_json();
                    if let Some(pid) = removed_pid {
                        g.plans.remove(&pid);
                    }
                    Some(view)
                } else {
                    if is_poll || is_cancel {
                        return Err("预览任务不存在或已过期，请重新预览".into());
                    }
                    if g.preview_jobs.len() >= 100 {
                        return Err("预览过多，请稍后重试".into());
                    }
                    let total = match kind {
                        GiftBatchKind::Purchase => input
                            .get("ids")
                            .and_then(Value::as_array)
                            .map_or(0, Vec::len),
                        GiftBatchKind::Gift => input
                            .get("assets")
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|x| x.get("steamid").and_then(Value::as_str))
                                    .collect::<HashSet<_>>()
                                    .len()
                            })
                            .unwrap_or(0),
                    };
                    let job = PreviewJobState {
                        id: req_id.clone(),
                        kind,
                        state: "running".into(),
                        completed: 0,
                        failed: 0,
                        retrying: 0,
                        retry_round: 0,
                        total,
                        failed_accounts: Vec::new(),
                        plan_id: None,
                        plan_view: None,
                        error: None,
                        expires_at: ts + PLAN_TTL_MS,
                    };
                    let view = job.public_json();
                    g.preview_jobs.insert(job_key.clone(), job);
                    let svc = Arc::clone(self);
                    let owner_clone = owner.clone();
                    let jk_clone = job_key.clone();
                    tokio::spawn(async move {
                        let res = match kind {
                            GiftBatchKind::Purchase => {
                                svc.run_purchase_preview(
                                    owner_clone,
                                    input,
                                    disk.as_deref(),
                                    Some(jk_clone.clone()),
                                )
                                .await
                            }
                            GiftBatchKind::Gift => {
                                svc.run_gift_preview(
                                    owner_clone,
                                    input,
                                    disk.as_deref(),
                                    Some(jk_clone.clone()),
                                )
                                .await
                            }
                        };
                        let mut g = svc.inner.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(job) = g.preview_jobs.get_mut(&jk_clone) {
                            if job.state == "cancelled" {
                                if let Ok(plan) = res {
                                    g.plans.remove(&plan.id);
                                }
                                return;
                            }
                            match res {
                                Ok(plan) => {
                                    let pv = plan.public_json();
                                    let pid = plan.id.clone();
                                    let exp = plan.expires_at;
                                    job.state = "complete".into();
                                    job.plan_id = Some(pid);
                                    job.plan_view = Some(pv);
                                    job.expires_at = exp;
                                }
                                Err((msg, failed)) => {
                                    job.state = "failed".into();
                                    job.error = Some(msg);
                                    if !failed.is_empty() {
                                        job.failed_accounts = failed;
                                    }
                                    job.expires_at = now_ms() + PLAN_TTL_MS;
                                }
                            }
                        }
                    });
                    Some(view)
                }
            };
            return Ok(existing.unwrap_or(Value::Null));
        }

        // Synchronous fallback when caller omits `previewRequestId`
        let res = match kind {
            GiftBatchKind::Purchase => {
                self.run_purchase_preview(owner, input, disk.as_deref(), None)
                    .await
            }
            GiftBatchKind::Gift => {
                self.run_gift_preview(owner, input, disk.as_deref(), None)
                    .await
            }
        };
        match res {
            Ok(plan) => Ok(plan.public_json()),
            Err((msg, _)) => Err(msg),
        }
    }

    async fn run_purchase_preview(
        self: &Arc<Self>,
        owner: String,
        input: Value,
        disk: Option<&LivePoolDiskSnapshot>,
        job_key: Option<String>,
    ) -> Result<PendingPlan, (String, Vec<GiftFailure>)> {
        let raw_ids: Vec<String> = input
            .get("ids")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let ids = Self::validate_ids(&raw_ids).map_err(|e| (e, Vec::new()))?;
        let product = GiftProduct::parse(
            input
                .get("product")
                .and_then(Value::as_str)
                .unwrap_or("key"),
        )
        .map_err(|e| (e.to_string(), Vec::new()))?;
        let retry_batch_id = input
            .get("retryBatchId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let merge_plan_id = input
            .get("mergePlanId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let reserves_map: HashMap<i64, String> = input
            .get("reserves")
            .and_then(Value::as_object)
            .map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| {
                        let cid = k.parse::<i64>().ok().and_then(currency_id)?;
                        let s = match v {
                            Value::String(s) => s.clone(),
                            Value::Number(n) => n.to_string(),
                            _ => return None,
                        };
                        Some((cid, s))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let legacy_reserve = input
            .get("reserve")
            .and_then(Value::as_str)
            .map(str::to_string);

        let base_plan_snap: Option<PendingPlan> = if let Some(ref mpid) = merge_plan_id {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(p) = g.plans.get(mpid) else {
                return Err(("原预览已过期或已提交，请重新全量预览".into(), Vec::new()));
            };
            if p.owner != owner
                || p.kind != GiftBatchKind::Purchase
                || p.submitting
                || p.expires_at < now_ms()
            {
                return Err(("原预览已过期或不可合并，请重新全量预览".into(), Vec::new()));
            }
            if p.product.as_deref() != Some(product.key()) {
                return Err(("补查品种与原预览不一致，请重新预览".into(), Vec::new()));
            }
            Some(p.clone())
        } else {
            None
        };

        let effective_retry_batch_id = retry_batch_id
            .or_else(|| base_plan_snap.as_ref().and_then(|p| p.replaces.as_ref().map(|r| r.batch_id.clone())));

        if let Some(ref rbid) = effective_retry_batch_id {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !g
                .batches
                .iter()
                .any(|b| b.id == *rbid && b.approved && b.kind == GiftBatchKind::Purchase)
            {
                return Err(("请选择等待重新预览的原采购批次".into(), Vec::new()));
            }
        }

        let work_items: Vec<(usize, String, String, Option<GiftBatchRow>)> = {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let prev_batch = effective_retry_batch_id.as_deref().and_then(|rbid| {
                g.batches
                    .iter()
                    .find(|b| b.id == rbid && b.approved && b.kind == GiftBatchKind::Purchase)
            });
            ids.into_iter()
                .enumerate()
                .map(|(idx, id)| {
                    let label = self.label_for(&id, disk);
                    let prev_row = prev_batch
                        .and_then(|b| b.rows.iter().find(|r| r.steamid == id))
                        .cloned();
                    (idx, id, label, prev_row)
                })
                .collect()
        };

        type SharedOrderBookSlot = Arc<AsyncMutex<Option<(a3_market::GiftOrderBookQuote, i64)>>>;
        let orderbook_cache: Arc<AsyncMutex<HashMap<i64, SharedOrderBookSlot>>> =
            Arc::new(AsyncMutex::new(HashMap::new()));
        let reserves_map = Arc::new(reserves_map);
        let legacy_reserve = Arc::new(legacy_reserve);
        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_PREVIEW_CONCURRENCY));
        let has_retry_batch = effective_retry_batch_id.is_some();
        let retry_delays_ms: [u64; PREVIEW_TAIL_RETRY_ROUNDS] = if self.test_overrides.is_some() {
            [25, 60]
        } else {
            [2_000, 5_000]
        };

        let mut indexed_rows: Vec<(usize, GiftBatchRow, Option<RecoveryRowRef>)> = Vec::new();
        let mut indexed_failures: Vec<(usize, GiftFailure)> = Vec::new();
        let mut pending_items = work_items;

        for round in 0..=PREVIEW_TAIL_RETRY_ROUNDS {
            if pending_items.is_empty() {
                break;
            }
            if round > 0 {
                if let Some(ref jk) = job_key {
                    let cancelled = {
                        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(job) = g.preview_jobs.get_mut(jk) {
                            if job.state == "cancelled" {
                                true
                            } else {
                                job.retry_round = round;
                                job.retrying = pending_items.len();
                                false
                            }
                        } else {
                            false
                        }
                    };
                    if cancelled {
                        break;
                    }
                }
                let delay = retry_delays_ms[(round - 1).min(PREVIEW_TAIL_RETRY_ROUNDS - 1)];
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }

            let is_final_round = round == PREVIEW_TAIL_RETRY_ROUNDS;
            let mut join_set = tokio::task::JoinSet::new();

            for (idx, id, label, prev_row) in pending_items.drain(..) {
                let svc = Arc::clone(self);
                let sem = Arc::clone(&sem);
                let orderbook_cache = Arc::clone(&orderbook_cache);
                let reserves_map = Arc::clone(&reserves_map);
                let legacy_reserve = Arc::clone(&legacy_reserve);
                let job_key_cloned = job_key.clone();

                join_set.spawn(async move {
                    let _permit = match sem.acquire_owned().await {
                        Ok(p) => p,
                        Err(_) => return None,
                    };
                    if let Some(ref jk) = job_key_cloned {
                        if svc
                            .inner
                            .lock()
                            .ok()
                            .and_then(|g| g.preview_jobs.get(jk).map(|j| j.state == "cancelled"))
                            .unwrap_or(false)
                        {
                            return None;
                        }
                    }
                    let mut stage = "账号连接";
                    let res: Result<(GiftBatchRow, Option<RecoveryRowRef>), String> = async {
                        let mut ref_rec = None;
                        if has_retry_batch {
                            stage = "原采购回查";
                            let Some(ref prev) = prev_row else {
                                return Err("原批次中未找到该账号".into());
                            };
                            let sent_at = prev.sent_at.unwrap_or(0);
                            if !prev.is_repreviewable()
                                || prev.product.as_deref() != Some(product.key())
                                || sent_at <= 0
                                || now_ms().saturating_sub(sent_at) < svc.cancel_after_ms()
                            {
                                return Err("原请求仍需回查，或不能重新预览".into());
                            }
                            ref_rec = Some(RecoveryRowRef {
                                steamid: id.clone(),
                                sent_at,
                                product: product.key().into(),
                                currency: prev.currency.unwrap_or(23),
                                reserve: prev.reserve.unwrap_or(0),
                            });
                        }
                        let sess = svc.resolve_account_session(&id).await?;
                        stage = "钱包余额";
                        let wallet = read_gift_wallet(
                            &id,
                            prev_row.as_ref().and_then(|r| r.currency),
                            &sess.cookies_header,
                            &sess.proxy,
                            &svc.gate,
                            svc.comm_origin(),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                        svc.persist_wallet_cache(&wallet).await;
                        stage = "市场报价";
                        // Singleflight per-currency orderbook reuse within the same preview batch:
                        // public Steam market sell orderbooks depend only on (product, currency),
                        // turning ~211 redundant requests into ~4 (one per active currency).
                        let slot = {
                            let mut map = orderbook_cache.lock().await;
                            Arc::clone(
                                map.entry(wallet.currency)
                                    .or_insert_with(|| Arc::new(AsyncMutex::new(None))),
                            )
                        };
                        let quote = {
                            let mut slot_guard = slot.lock().await;
                            let ts = now_ms();
                            if let Some((ref cached_quote, cached_at)) = *slot_guard {
                                if ts.saturating_sub(cached_at) <= PREVIEW_ORDERBOOK_CACHE_TTL_MS {
                                    cached_quote.clone()
                                } else {
                                    let fresh = read_gift_orderbook(
                                        &id,
                                        product,
                                        wallet.currency,
                                        &sess.cookies_header,
                                        &sess.proxy,
                                        &svc.gate,
                                        svc.comm_origin(),
                                    )
                                    .await
                                    .map_err(|e| e.to_string())?;
                                    *slot_guard = Some((fresh.clone(), now_ms()));
                                    fresh
                                }
                            } else {
                                let fresh = read_gift_orderbook(
                                    &id,
                                    product,
                                    wallet.currency,
                                    &sess.cookies_header,
                                    &sess.proxy,
                                    &svc.gate,
                                    svc.comm_origin(),
                                )
                                .await
                                .map_err(|e| e.to_string())?;
                                *slot_guard = Some((fresh.clone(), now_ms()));
                                fresh
                            }
                        };
                        assert_gift_quote_matches_wallet(&quote, &wallet)
                            .map_err(|e| e.to_string())?;
                        stage = "账单地区";
                        let billing = match wallet.billing_country.clone() {
                            Some(country) => a3_market::GiftBillingInfo {
                                country,
                                currency: wallet.currency,
                            },
                            None => read_gift_billing(
                                &id,
                                wallet.currency,
                                &sess.cookies_header,
                                &sess.proxy,
                                &svc.gate,
                                svc.comm_origin(),
                            )
                            .await
                            .map_err(|e| e.to_string())?,
                        };
                        stage = "求购买单";
                        let orders = read_open_buy_orders(
                            &id,
                            &sess.cookies_header,
                            &sess.proxy,
                            &svc.gate,
                            svc.comm_origin(),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                        if !orders.is_empty() {
                            return Err(format!("{label} 仍有求购买单，请先处理"));
                        }
                        if let Some(ref prev) = prev_row {
                            stage = "原采购库存及确认";
                            let inv = read_gift_inventory(
                                &id,
                                &[product],
                                &sess.cookies_header,
                                &sess.proxy,
                                &svc.gate,
                                svc.comm_origin(),
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                            let prev_sig = prev
                                .inventory_before
                                .as_deref()
                                .map(inventory_signature)
                                .ok_or_else(|| "缺少原采购前库存快照".to_string())?;
                            if inventory_signature(&inv) != prev_sig {
                                return Err(format!("{label} 库存已变化，请先核对原采购结果"));
                            }
                            let offset = query_steam_time_offset(
                                &id,
                                &sess.proxy,
                                &svc.gate,
                                svc.api_origin(),
                            )
                            .await
                            .unwrap_or(0);
                            let time_secs =
                                chrono::Utc::now().timestamp().saturating_add(offset);
                            let confs = fetch_mobile_confirmations(
                                &id,
                                &sess.identity_secret,
                                time_secs,
                                &sess.cookies_header,
                                &sess.proxy,
                                &svc.gate,
                                svc.comm_origin(),
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                            if confs
                                .iter()
                                .any(|c| c.conf_type == MARKET_CONFIRMATION_TYPE_BUY_ORDER)
                            {
                                return Err(format!(
                                    "{label} 仍有购买安全确认，请先处理原确认"
                                ));
                            }
                        }
                        stage = "可购数量";
                        let reserve = if let Some(ref prev) = prev_row {
                            prev.reserve.unwrap_or(0)
                        } else {
                            let raw_res = reserves_map
                                .get(&wallet.currency)
                                .map(String::as_str)
                                .or_else(|| {
                                    if wallet.currency == 23 {
                                        legacy_reserve.as_deref()
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or("0");
                            parse_gift_reserve_minor(raw_res, wallet.increment)
                                .map_err(|e| e.to_string())?
                        };
                        let (qty, total_fen) =
                            compute_gift_affordable(wallet.balance_fen, quote.unit_fen, reserve)
                                .map_err(|e| e.to_string())?;
                        Ok((
                            GiftBatchRow {
                                steamid: id.clone(),
                                label: label.clone(),
                                state: "queued".into(),
                                due_at: 0,
                                message: String::new(),
                                sent_at: None,
                                last_error_at: None,
                                manual_completion: None,
                                previous_batch_id: None,
                                next_batch_id: None,
                                product: Some(product.key().into()),
                                quantity: Some(qty),
                                purchased: Some(0),
                                unit_fen: Some(quote.unit_fen),
                                total_fen: Some(total_fen),
                                spent_fen: None,
                                before: Some(wallet.balance_fen),
                                after: None,
                                currency: Some(wallet.currency),
                                increment: Some(wallet.increment),
                                minimum: Some(wallet.minimum),
                                reserve: Some(reserve),
                                quantity_mode: Some("max_affordable".into()),
                                country: Some(billing.country),
                                order_id: None,
                                order_closed_at: None,
                                challenge: None,
                                purchase_response: None,
                                inventory_before: None,
                                receipts: None,
                                history_pending: false,
                                assets: Vec::new(),
                                escrow_days: None,
                                marker: None,
                                offer_id: None,
                                offer_state: None,
                                trade_id: None,
                                trade_status: None,
                                gift_response: None,
                                confirmation_attempted_id: None,
                                inventory_verified_at: None,
                                target_verified_at: None,
                                resume_epoch: 0,
                            },
                            ref_rec,
                        ))
                    }
                    .await;

                    match res {
                        Ok((row, ref_rec)) => {
                            if let Some(ref jk) = job_key_cloned {
                                if let Ok(mut g) = svc.inner.lock() {
                                    if let Some(job) = g.preview_jobs.get_mut(jk) {
                                        job.completed += 1;
                                        if round > 0 {
                                            job.retrying = job.retrying.saturating_sub(1);
                                        }
                                    }
                                }
                            }
                            Some((idx, Ok((row, ref_rec))))
                        }
                        Err(reason) => {
                            let retry_class = classify_preview_retryability(&reason);
                            if retry_class == PreviewRetryClass::SessionInvalid {
                                svc.invalidate_session(&id).await;
                            }
                            if !is_final_round && retry_class != PreviewRetryClass::Permanent {
                                if let Some(ref jk) = job_key_cloned {
                                    if let Ok(mut g) = svc.inner.lock() {
                                        if let Some(job) = g.preview_jobs.get_mut(jk) {
                                            if round == 0 {
                                                job.retrying += 1;
                                            }
                                        }
                                    }
                                }
                                return Some((
                                    idx,
                                    Err((None, Some((id, label, prev_row)))),
                                ));
                            }
                            let failure = GiftFailure {
                                steamid: id,
                                label,
                                stage: stage.into(),
                                status: 0,
                                reason: sanitize_gift_message(&reason),
                            };
                            if let Some(ref jk) = job_key_cloned {
                                if let Ok(mut g) = svc.inner.lock() {
                                    if let Some(job) = g.preview_jobs.get_mut(jk) {
                                        job.completed += 1;
                                        job.failed += 1;
                                        if round > 0 {
                                            job.retrying = job.retrying.saturating_sub(1);
                                        }
                                        job.failed_accounts.push(failure.clone());
                                    }
                                }
                            }
                            Some((idx, Err((Some(failure), None))))
                        }
                    }
                });
            }

            while let Some(joined) = join_set.join_next().await {
                if let Ok(Some((idx, outcome))) = joined {
                    match outcome {
                        Ok((row, ref_rec)) => indexed_rows.push((idx, row, ref_rec)),
                        Err((Some(failure), _)) => indexed_failures.push((idx, failure)),
                        Err((None, Some((id, label, prev_row)))) => {
                            pending_items.push((idx, id, label, prev_row));
                        }
                        Err((None, None)) => {}
                    }
                }
            }
        }
        indexed_rows.sort_by_key(|(idx, _, _)| *idx);
        indexed_failures.sort_by_key(|(idx, _)| *idx);
        let mut rows = Vec::with_capacity(indexed_rows.len());
        let mut recovery_refs = Vec::new();
        for (_, row, ref_rec) in indexed_rows {
            rows.push(row);
            if let Some(rr) = ref_rec {
                recovery_refs.push(rr);
            }
        }
        let mut failed_accounts: Vec<GiftFailure> =
            indexed_failures.into_iter().map(|(_, f)| f).collect();
        if let Some(ref jk) = job_key {
            if self
                .inner
                .lock()
                .ok()
                .and_then(|g| g.preview_jobs.get(jk).map(|j| j.state == "cancelled"))
                .unwrap_or(false)
            {
                return Err(("预览核对已取消".into(), failed_accounts));
            }
        }

        if let Some(base) = base_plan_snap {
            let retried_ok_ids: HashSet<String> = rows.iter().map(|r| r.steamid.clone()).collect();
            let retried_fail_ids: HashSet<String> =
                failed_accounts.iter().map(|f| f.steamid.clone()).collect();
            let mut merged_rows: Vec<GiftBatchRow> = base
                .rows
                .into_iter()
                .filter(|r| !retried_ok_ids.contains(&r.steamid))
                .collect();
            merged_rows.extend(rows);
            rows = merged_rows;

            let mut merged_failures: Vec<GiftFailure> = base
                .failed_accounts
                .into_iter()
                .filter(|f| {
                    !retried_ok_ids.contains(&f.steamid) && !retried_fail_ids.contains(&f.steamid)
                })
                .collect();
            merged_failures.extend(failed_accounts);
            failed_accounts = merged_failures;

            if let Some(base_rep) = base.replaces {
                let mut merged_refs: Vec<RecoveryRowRef> = base_rep
                    .rows
                    .into_iter()
                    .filter(|rr| !retried_ok_ids.contains(&rr.steamid))
                    .collect();
                merged_refs.extend(recovery_refs);
                recovery_refs = merged_refs;
            }
        }

        if rows.is_empty() {
            let msg = failed_accounts
                .iter()
                .map(|r| format!("{}（{}）· {}：{}", r.label, r.steamid, r.stage, r.reason))
                .collect::<Vec<_>>()
                .join("\n");
            return Err((msg, failed_accounts));
        }
        if !rows.iter().any(|r| r.quantity.unwrap_or(0) > 0) {
            return Err(("所选账号的可用余额均不足购买一件".into(), failed_accounts));
        }

        let totals = compute_currency_totals(&rows);
        let plan = PendingPlan {
            id: Uuid::new_v4().to_string(),
            owner,
            kind: GiftBatchKind::Purchase,
            product: Some(product.key().into()),
            rows,
            failed_accounts,
            totals: Some(totals),
            target: None,
            target_secret: None,
            replaces: effective_retry_batch_id.map(|batch_id| ReplacesRef {
                batch_id,
                rows: recovery_refs,
            }),
            expires_at: now_ms() + PLAN_TTL_MS,
            submitting: false,
        };
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let ts = now_ms();
        g.plans.retain(|_, p| p.expires_at >= ts);
        if let Some(ref mpid) = merge_plan_id {
            g.plans.remove(mpid);
        }
        if g.plans.len() >= 100 {
            return Err(("预览过多，请稍后重试".into(), Vec::new()));
        }
        g.plans.insert(plan.id.clone(), plan.clone());
        Ok(plan)
    }

    async fn run_gift_preview(
        self: &Arc<Self>,
        owner: String,
        input: Value,
        disk: Option<&LivePoolDiskSnapshot>,
        job_key: Option<String>,
    ) -> Result<PendingPlan, (String, Vec<GiftFailure>)> {
        let target = parse_trade_link(input.get("url").and_then(Value::as_str).unwrap_or(""))
            .map_err(|e| (e.to_string(), Vec::new()))?;
        let raw_assets = input
            .get("assets")
            .and_then(Value::as_array)
            .ok_or_else(|| (format!("请选择 1–{MAX_GIFT_ASSETS} 条可赠送库存"), Vec::new()))?;
        if raw_assets.is_empty() || raw_assets.len() > MAX_GIFT_ASSETS {
            return Err((format!("请选择 1–{MAX_GIFT_ASSETS} 条可赠送库存"), Vec::new()));
        }
        #[derive(Clone)]
        struct ReqAsset {
            steamid: String,
            product: GiftProduct,
            assetid: String,
            amount: i64,
        }
        let mut req_assets = Vec::with_capacity(raw_assets.len());
        let mut seen_keys = HashSet::new();
        let mut unique_ids = Vec::new();
        let mut id_set = HashSet::new();
        let mut count_by_account: HashMap<String, usize> = HashMap::new();
        for a in raw_assets {
            let sid = a.get("steamid").and_then(Value::as_str).unwrap_or("");
            if !is_valid_steam_id(sid) {
                return Err(("发送账号 SteamID 无效".into(), Vec::new()));
            }
            let product = GiftProduct::parse(a.get("product").and_then(Value::as_str).unwrap_or(""))
                .map_err(|e| (e.to_string(), Vec::new()))?;
            let assetid = a.get("assetid").and_then(Value::as_str).unwrap_or("");
            if !is_valid_numeric_id(assetid) {
                return Err(("库存资产编号无效".into(), Vec::new()));
            }
            let amount = a
                .get("amount")
                .and_then(Value::as_i64)
                .filter(|&n| (1..=100).contains(&n))
                .ok_or_else(|| ("每件数量须为 1–100".into(), Vec::new()))?;
            let k = asset_key(sid, product.appid(), product.contextid(), assetid);
            if !seen_keys.insert(k) {
                return Err(("同一库存不能重复选择".into(), Vec::new()));
            }
            let acct_count = count_by_account.entry(sid.to_string()).or_insert(0);
            *acct_count += 1;
            if *acct_count > MAX_SINGLE_OFFER_ASSETS {
                return Err((
                    format!("单个发送账号单批最多 {MAX_SINGLE_OFFER_ASSETS} 条库存"),
                    Vec::new(),
                ));
            }
            if id_set.insert(sid.to_string()) {
                unique_ids.push(sid.to_string());
            }
            req_assets.push(ReqAsset {
                steamid: sid.to_string(),
                product,
                assetid: assetid.to_string(),
                amount,
            });
        }

        let work_items: Vec<(usize, String, String, Vec<ReqAsset>)> = unique_ids
            .into_iter()
            .enumerate()
            .map(|(idx, id)| {
                let label = self.label_for(&id, disk);
                let mine: Vec<ReqAsset> = req_assets
                    .iter()
                    .filter(|a| a.steamid == id)
                    .cloned()
                    .collect();
                (idx, id, label, mine)
            })
            .collect();

        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_PREVIEW_CONCURRENCY));
        let mut join_set = tokio::task::JoinSet::new();

        for (idx, id, label, mine) in work_items {
            let svc = Arc::clone(self);
            let sem = Arc::clone(&sem);
            let target_cloned = target.clone();
            let job_key_cloned = job_key.clone();

            join_set.spawn(async move {
                let _permit = match sem.acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => return None,
                };
                if let Some(ref jk) = job_key_cloned {
                    if svc
                        .inner
                        .lock()
                        .ok()
                        .and_then(|g| g.preview_jobs.get(jk).map(|j| j.state == "cancelled"))
                        .unwrap_or(false)
                    {
                        return None;
                    }
                }
                let mut stage = "账号连接";
                let res: Result<(GiftBatchRow, GiftTargetIdentity), String> = async {
                    if id == target_cloned.steamid {
                        return Err("发送账号不能与目标相同".into());
                    }
                    let sess = svc.resolve_account_session(&id).await?;
                    let prods: Vec<GiftProduct> = mine
                        .iter()
                        .map(|a| a.product)
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    stage = "可赠送库存";
                    let preview_now = now_ms();
                    let mut inv: Vec<GiftInventoryItem> = Vec::new();
                    let mut stale_prods: Vec<GiftProduct> = Vec::new();
                    let mut min_inv_verified_at: Option<i64> = None;
                    {
                        let g = svc.inner.lock().unwrap_or_else(|e| e.into_inner());
                        let cached_entry = g.inventory.get(&id);
                        for &prod in &prods {
                            let reused_ts = cached_entry.and_then(|entry| {
                                if entry.has_product_error(prod.key()) {
                                    return None;
                                }
                                let checked_at = entry.strict_checked_at_for_product(prod.key());
                                if !is_within_fresh_window(
                                    checked_at,
                                    preview_now,
                                    PREVIEW_INVENTORY_CACHE_TTL_MS,
                                ) {
                                    return None;
                                }
                                let all_ready = mine
                                    .iter()
                                    .filter(|ra| ra.product == prod)
                                    .all(|ra| {
                                        entry.rows.iter().any(|x| {
                                            x.assetid == ra.assetid
                                                && x.appid == prod.appid()
                                                && x.contextid == prod.contextid()
                                                && x.tradable
                                                && Self::availability_locked(&g, x) >= ra.amount
                                        })
                                    });
                                all_ready.then_some(checked_at)
                            });
                            if let Some(checked_at) = reused_ts {
                                if let Some(entry) = cached_entry {
                                    inv.extend(
                                        entry
                                            .rows
                                            .iter()
                                            .filter(|x| x.product == prod.key())
                                            .cloned(),
                                    );
                                }
                                min_inv_verified_at = Some(
                                    min_inv_verified_at.map_or(checked_at, |m| m.min(checked_at)),
                                );
                            } else {
                                stale_prods.push(prod);
                            }
                        }
                    }
                    for &prod in &stale_prods {
                        let req_ts = now_ms();
                        let subset = read_gift_inventory(
                            &id,
                            &[prod],
                            &sess.cookies_header,
                            &sess.proxy,
                            &svc.gate,
                            svc.comm_origin(),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                        svc.merge_product_inventory_at(&id, prod, &subset, req_ts);
                        inv.extend(subset);
                        min_inv_verified_at =
                            Some(min_inv_verified_at.map_or(req_ts, |m| m.min(req_ts)));
                    }
                    stage = "目标账号身份";
                    let target_req_ts = now_ms();
                    let identity = read_gift_target(
                        &id,
                        &target_cloned,
                        &sess.cookies_header,
                        &sess.proxy,
                        &svc.gate,
                        svc.comm_origin(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    stage = "已发送交易报价";
                    let cutoff = ((now_ms() / 1000).saturating_sub(86_400)).to_string();
                    let offers = query_econ_service(
                        &id,
                        "GetTradeOffers",
                        &[
                            ("get_sent_offers", "1"),
                            ("get_received_offers", "0"),
                            ("get_descriptions", "1"),
                            ("active_only", "0"),
                            ("time_historical_cutoff", &cutoff),
                        ],
                        &sess.cookies_header,
                        &sess.proxy,
                        &svc.gate,
                        svc.api_origin(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    if offers
                        .get("next_cursor")
                        .and_then(|v| {
                            v.as_str()
                                .map(str::to_string)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        })
                        .is_some_and(|c| !c.is_empty() && c != "0")
                    {
                        return Err("交易报价列表未完整读取，请先处理已有报价".into());
                    }
                    stage = "物品及占用核对";
                    let sent_offers = offers
                        .get("trade_offers_sent")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let mut selected = Vec::with_capacity(mine.len());
                    {
                        let g = svc.inner.lock().unwrap_or_else(|e| e.into_inner());
                        for ra in &mine {
                            let Some(found) = inv.iter().find(|x| {
                                x.assetid == ra.assetid
                                    && x.appid == ra.product.appid()
                                    && x.contextid == ra.product.contextid()
                            }) else {
                                return Err("所选库存已不存在".into());
                            };
                            if !found.tradable {
                                if !found.restriction.is_empty() {
                                    return Err(format!(
                                        "物品仍在交易冷却中（已更新缓存）：{}",
                                        sanitize_gift_message(&found.restriction)
                                    ));
                                }
                                return Err("物品仍在交易冷却中（已更新缓存），暂不可赠送".into());
                            }
                            if Self::availability_locked(&g, found) < ra.amount {
                                return Err("物品可用数量不足（可能已被其他在途赠送占用）".into());
                            }
                            let in_other_offer = sent_offers.iter().any(|o| {
                                matches!(
                                    o.get("trade_offer_state").and_then(Value::as_i64),
                                    Some(2 | 9 | 11)
                                ) && o
                                    .get("items_to_give")
                                    .and_then(Value::as_array)
                                    .is_some_and(|items| {
                                        items.iter().any(|x| {
                                            x.get("appid").and_then(Value::as_u64)
                                                == Some(u64::from(ra.product.appid()))
                                                && x.get("assetid").and_then(Value::as_str)
                                                    == Some(ra.assetid.as_str())
                                        })
                                    })
                            });
                            if in_other_offer {
                                return Err("所选物品仍在其他交易报价中".into());
                            }
                            selected.push(GiftOfferAsset {
                                product: ra.product.key().into(),
                                appid: found.appid,
                                contextid: found.contextid.clone(),
                                assetid: found.assetid.clone(),
                                amount: ra.amount,
                                name: found.name.clone(),
                                inventory_amount: found.amount,
                            });
                        }
                    }
                    let escrow = identity.escrow_days;
                    Ok((
                        GiftBatchRow {
                            steamid: id.clone(),
                            label: label.clone(),
                            state: "queued".into(),
                            due_at: 0,
                            message: String::new(),
                            sent_at: None,
                            last_error_at: None,
                            manual_completion: None,
                            previous_batch_id: None,
                            next_batch_id: None,
                            product: None,
                            quantity: None,
                            purchased: None,
                            unit_fen: None,
                            total_fen: None,
                            spent_fen: None,
                            before: None,
                            after: None,
                            currency: None,
                            increment: None,
                            minimum: None,
                            reserve: None,
                            quantity_mode: None,
                            country: None,
                            order_id: None,
                            order_closed_at: None,
                            challenge: None,
                            purchase_response: None,
                            inventory_before: None,
                            receipts: None,
                            history_pending: false,
                            assets: selected,
                            escrow_days: Some(escrow),
                            marker: None,
                            offer_id: None,
                            offer_state: None,
                            trade_id: None,
                            trade_status: None,
                            gift_response: None,
                            confirmation_attempted_id: None,
                            inventory_verified_at: min_inv_verified_at,
                            target_verified_at: Some(target_req_ts),
                            resume_epoch: 0,
                        },
                        identity,
                    ))
                }
                .await;

                match res {
                    Ok((row, identity)) => {
                        if let Some(ref jk) = job_key_cloned {
                            if let Ok(mut g) = svc.inner.lock() {
                                if let Some(job) = g.preview_jobs.get_mut(jk) {
                                    job.completed += 1;
                                }
                            }
                        }
                        Some((idx, Ok((row, identity))))
                    }
                    Err(reason) => {
                        let failure = GiftFailure {
                            steamid: id,
                            label,
                            stage: stage.into(),
                            status: 0,
                            reason: sanitize_gift_message(&reason),
                        };
                        if let Some(ref jk) = job_key_cloned {
                            if let Ok(mut g) = svc.inner.lock() {
                                if let Some(job) = g.preview_jobs.get_mut(jk) {
                                    job.completed += 1;
                                    job.failed += 1;
                                    job.failed_accounts.push(failure.clone());
                                }
                            }
                        }
                        Some((idx, Err(failure)))
                    }
                }
            });
        }

        let mut indexed_rows = Vec::new();
        let mut indexed_failures = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok(Some((idx, outcome))) = joined {
                match outcome {
                    Ok((row, identity)) => indexed_rows.push((idx, row, identity)),
                    Err(failure) => indexed_failures.push((idx, failure)),
                }
            }
        }
        indexed_rows.sort_by_key(|(idx, _, _)| *idx);
        indexed_failures.sort_by_key(|(idx, _)| *idx);
        let mut rows = Vec::with_capacity(indexed_rows.len());
        let mut target_identity: Option<GiftTargetIdentity> = None;
        for (_, row, identity) in indexed_rows {
            rows.push(row);
            target_identity = Some(identity);
        }
        let failed_accounts: Vec<GiftFailure> =
            indexed_failures.into_iter().map(|(_, f)| f).collect();
        if let Some(ref jk) = job_key {
            if self
                .inner
                .lock()
                .ok()
                .and_then(|g| g.preview_jobs.get(jk).map(|j| j.state == "cancelled"))
                .unwrap_or(false)
            {
                return Err(("预览核对已取消".into(), failed_accounts));
            }
        }

        if rows.is_empty() {
            let msg = failed_accounts
                .iter()
                .map(|r| format!("{}（{}）· {}：{}", r.label, r.steamid, r.stage, r.reason))
                .collect::<Vec<_>>()
                .join("\n");
            return Err((msg, failed_accounts));
        }

        let plan = PendingPlan {
            id: Uuid::new_v4().to_string(),
            owner,
            kind: GiftBatchKind::Gift,
            product: None,
            rows,
            failed_accounts,
            totals: None,
            target: target_identity,
            target_secret: Some(target),
            replaces: None,
            expires_at: now_ms() + PLAN_TTL_MS,
            submitting: false,
        };
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let ts = now_ms();
        g.plans.retain(|_, p| p.expires_at >= ts);
        if g.plans.len() >= 100 {
            return Err(("预览过多，请稍后重试".into(), Vec::new()));
        }
        g.plans.insert(plan.id.clone(), plan.clone());
        Ok(plan)
    }

    pub fn submit(
        &self,
        owner: &str,
        plan_id: &str,
        approved: bool,
        disk: Option<&LivePoolDiskSnapshot>,
    ) -> Result<Value, String> {
        if !approved {
            return Err("请确认本次预览后提交".into());
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.check_enabled_locked(&g)?;
        let ts = now_ms();
        let plan_snap = {
            let plan = g
                .plans
                .get(plan_id)
                .ok_or_else(|| "预览已过期，请重新核对".to_string())?;
            if plan.owner != owner || plan.expires_at < ts {
                return Err("预览已过期，请重新核对".into());
            }
            if plan.submitting {
                return Err("本次预览正在提交".into());
            }
            plan.clone()
        };

        let encrypted_target = if plan_snap.kind == GiftBatchKind::Gift {
            let secret = plan_snap
                .target_secret
                .as_ref()
                .ok_or_else(|| "缺少目标交易链接".to_string())?;
            Some(dpapi_protect_json(secret).map_err(|e| format!("加密目标交易链接失败: {e}"))?)
        } else {
            None
        };
        if let Some(plan) = g.plans.get_mut(plan_id) {
            plan.submitting = true;
        }

        let mut valid_rows = Vec::new();
        let mut failed_accounts = plan_snap.failed_accounts.clone();
        let mut superseded_ids: HashSet<String> = HashSet::new();

        for mut r in plan_snap.rows {
            if plan_snap.kind == GiftBatchKind::Gift {
                if Self::gift_assets_conflict_with_newer_cache_locked(
                    &g,
                    &r.steamid,
                    &r.assets,
                    r.inventory_verified_at.unwrap_or(0),
                    true,
                ) {
                    failed_accounts.push(GiftFailure {
                        steamid: r.steamid.clone(),
                        label: r.label.clone(),
                        stage: "提交前状态".into(),
                        status: 0,
                        reason: "较新库存记录显示所选物品已变更或不可赠送，请重新预览".into(),
                    });
                    continue;
                }
                let conflict = r.assets.iter().any(|a| {
                    let item = GiftInventoryItem {
                        steamid: r.steamid.clone(),
                        product: a.product.clone(),
                        appid: a.appid,
                        contextid: a.contextid.clone(),
                        assetid: a.assetid.clone(),
                        hash: String::new(),
                        name: a.name.clone(),
                        amount: a.inventory_amount.max(a.amount),
                        tradable: true,
                        restriction: String::new(),
                        tradable_after_ms: None,
                    };
                    Self::availability_locked(&g, &item) < a.amount
                });
                if conflict {
                    failed_accounts.push(GiftFailure {
                        steamid: r.steamid.clone(),
                        label: r.label.clone(),
                        stage: "提交前状态".into(),
                        status: 0,
                        reason: "所选物品已被其他赠送占用，可用数量不足，请重新预览".into(),
                    });
                    continue;
                }
            }
            if let Some(ref rep) = plan_snap.replaces {
                let rec = rep.rows.iter().find(|rr| rr.steamid == r.steamid);
                let old_ok = rec.is_some_and(|rr| {
                    g.batches
                        .iter()
                        .find(|b| b.id == rep.batch_id)
                        .and_then(|b| b.rows.iter().find(|or| or.steamid == rr.steamid))
                        .is_some_and(|or| {
                            or.is_repreviewable()
                                && or.sent_at.unwrap_or(0) == rr.sent_at
                                && or.product.as_deref() == Some(rr.product.as_str())
                                && or.currency == Some(rr.currency)
                                && or.reserve.unwrap_or(0) == rr.reserve
                        })
                });
                if !old_ok {
                    failed_accounts.push(GiftFailure {
                        steamid: r.steamid.clone(),
                        label: r.label.clone(),
                        stage: "提交前状态".into(),
                        status: 0,
                        reason: "原异常采购批次状态已变更，请重新预览核对".into(),
                    });
                    continue;
                }
                r.previous_batch_id = Some(rep.batch_id.clone());
                superseded_ids.insert(r.steamid.clone());
            }
            r.state = "queued".into();
            r.due_at = 0;
            r.marker = Some(format!("道具赠送 {}", Uuid::new_v4()));
            valid_rows.push(r);
        }
        if valid_rows.is_empty() {
            g.plans.remove(plan_id);
            return Err("提交前核对失败，无可继续账号，请重新预览".into());
        }

        let batch_id = Uuid::new_v4().to_string();
        if let Some(ref rep) = plan_snap.replaces {
            if let Some(old) = g.batches.iter_mut().find(|b| b.id == rep.batch_id) {
                for r in &mut old.rows {
                    if superseded_ids.contains(&r.steamid) && r.is_repreviewable() {
                        r.state = "superseded".into();
                        r.next_batch_id = Some(batch_id.clone());
                        r.message = "已核对并转入新采购批次，原请求记录保留".into();
                    }
                }
            }
        }

        let totals = (plan_snap.kind == GiftBatchKind::Purchase)
            .then(|| compute_currency_totals(&valid_rows));
        let batch = GiftBatch {
            id: batch_id.clone(),
            kind: plan_snap.kind,
            at: ts,
            running: true,
            approved: true,
            failed_accounts,
            rows: valid_rows,
            totals,
            target: plan_snap.target,
            encrypted_target,
        };
        g.batches.push(batch);
        // Persist write-ahead before background tick can observe this batch.
        if let Err(e) = self.save_locked(&g) {
            g.batches.pop();
            if let Some(p) = g.plans.get_mut(plan_id) {
                p.submitting = false;
            }
            return Err(e);
        }
        g.plans.remove(plan_id);
        drop(g);
        let mut out = self.view(disk);
        if let Some(obj) = out.as_object_mut() {
            obj.insert("submittedBatchId".into(), json!(batch_id));
        }
        Ok(out)
    }

    pub fn control(
        &self,
        batch_id: &str,
        action: &str,
        disk: Option<&LivePoolDiskSnapshot>,
    ) -> Result<Value, String> {
        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(idx) = g.batches.iter().position(|b| b.id == batch_id) else {
                return Err("批次不存在".into());
            };
            let prev_batch = g.batches[idx].clone();
            match action {
                "force-complete" => {
                    self.check_enabled_locked(&g)?;
                    if !self.batch_allowed_in_scope(&g.batches[idx]) {
                        return Err(
                            "refusing to resume batch containing accounts outside --only-steam-ids allowlist"
                                .into(),
                        );
                    }
                    if g.batches[idx].kind != GiftBatchKind::Purchase {
                        return Err("仅采购记录可以强行标记完成".into());
                    }
                    let at = now_ms();
                    let b = &mut g.batches[idx];
                    b.running = false;
                    for r in &mut b.rows {
                        if !matches!(r.state.as_str(), "complete" | "superseded") {
                            r.manual_completion = Some(ManualCompletionRecord {
                                at,
                                previous_state: r.state.clone(),
                                previous_message: (!r.message.is_empty())
                                    .then(|| r.message.clone()),
                            });
                            r.state = "complete".into();
                            r.due_at = 0;
                            r.message = "已手动强行标记完成（未核实实际成交）".into();
                        }
                    }
                }
                "resume" => {
                    self.check_enabled_locked(&g)?;
                    if !self.batch_allowed_in_scope(&g.batches[idx]) {
                        return Err(
                            "refusing to resume batch containing accounts outside --only-steam-ids allowlist"
                                .into(),
                        );
                    }
                    if g.batches[idx].waiting_for_repreview() {
                        return Err("旧请求无法直接续提，请重新预览剩余采购".into());
                    }
                    let b = &mut g.batches[idx];
                    b.running = true;
                    for r in &mut b.rows {
                        if b.kind == GiftBatchKind::Gift
                            && matches!(r.state.as_str(), "queued" | "held")
                        {
                            // Resuming after pause/restart/held must re-verify live inventory & target
                            // and invalidate any stale in-flight worker cloned prior to this resume.
                            r.inventory_verified_at = None;
                            r.target_verified_at = None;
                            r.resume_epoch = r.resume_epoch.saturating_add(1);
                        }
                        if r.state == "held" {
                            if b.kind == GiftBatchKind::Gift && r.offer_id.is_some() {
                                // Never requeue a gift row that already has a verified offer_id.
                                r.state = "unknown".into();
                                r.due_at = 0;
                                r.message = "该项已有报价编号，仅按报价编号只读回查，不重新发送".into();
                            } else {
                                r.state = "queued".into();
                                r.due_at = 0;
                                if b.kind == GiftBatchKind::Gift {
                                    r.gift_response = None;
                                    r.confirmation_attempted_id = None;
                                    r.marker = Some(format!("道具赠送 {}", Uuid::new_v4()));
                                }
                            }
                        }
                    }
                }
                "pause" => {
                    if !self.batch_allowed_in_scope(&g.batches[idx]) {
                        return Err(
                            "refusing to pause batch containing accounts outside --only-steam-ids allowlist"
                                .into(),
                        );
                    }
                    g.batches[idx].running = false;
                }
                "cancel-pending" => {
                    if !self.batch_allowed_in_scope(&g.batches[idx]) {
                        return Err(
                            "refusing to cancel-pending batch containing accounts outside --only-steam-ids allowlist"
                                .into(),
                        );
                    }
                    let b = &mut g.batches[idx];
                    b.running = false;
                    for r in &mut b.rows {
                        if matches!(r.state.as_str(), "queued" | "held") {
                            r.state = "cancelled".into();
                            r.message = "已取消，本项尚未提交".into();
                        }
                    }
                }
                "check" => {
                    if !self.batch_allowed_in_scope(&g.batches[idx]) {
                        return Err(
                            "refusing to resume batch containing accounts outside --only-steam-ids allowlist"
                                .into(),
                        );
                    }
                    let b = &mut g.batches[idx];
                    for r in &mut b.rows {
                        if b.kind == GiftBatchKind::Purchase
                            && r.state == "partial"
                            && r.order_id.as_deref().is_some_and(is_valid_numeric_id)
                        {
                            r.state = "settling".into();
                        }
                        if !is_terminal_state(&r.state) {
                            r.due_at = 0;
                        }
                    }
                }
                _ => return Err("批次操作无效".into()),
            }
            if let Err(save_err) = self.save_locked(&g) {
                // Roll back in-memory batch mutations under the same lock and latch journal error
                // so a failed resume can never leave the batch runnable even if later disk writes succeed.
                g.batches[idx] = prev_batch;
                let clean_save_err = sanitize_gift_message(&save_err);
                let banner = format!(
                    "归集账本落盘失败（已暂停新写入，请检查磁盘权限并核对状态）：{clean_save_err}"
                );
                eprintln!(
                    "[steam-gift] CRITICAL journal persistence failed during control({action}): {clean_save_err}"
                );
                if g.journal_load_error.is_none() {
                    g.journal_load_error = Some(banner);
                }
                return Err(save_err);
            }
        }
        Ok(self.view(disk))
    }

    pub async fn tick(self: &Arc<Self>) {
        if !self.enabled {
            return;
        }
        let _ = tokio::join!(
            self.tick_kind(GiftBatchKind::Purchase),
            self.tick_kind(GiftBatchKind::Gift),
        );
        let to_stop = self.collect_reclaimable_clash_groups(now_ms());
        self.stop_clash_groups_async(to_stop);
    }

    async fn tick_kind(self: &Arc<Self>, kind: GiftBatchKind) {
        let picked_list = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if g.closed || g.journal_load_error.is_some() {
                return;
            }
            let active_for_kind = g.inflight.values().filter(|e| e.kind == kind).count();
            let slots = MAX_EXEC_CONCURRENCY_PER_KIND.saturating_sub(active_for_kind);
            if slots == 0 {
                return;
            }
            let ts = now_ms();
            let next_clock = match kind {
                GiftBatchKind::Purchase => g.next_write.purchase,
                GiftBatchKind::Gift => g.next_write.gift,
            };
            let mut picked = Vec::new();
            if kind == GiftBatchKind::Gift {
                // Gift queue uses strict two-tier scheduling: active dispatch (`confirmation` > `queued`)
                // always takes precedence, while passive claim/status tracking (`offered` / `settling` /
                // `unknown` / `escrow` / `email`) is capped at MAX_GIFT_PASSIVE_CONCURRENCY (2) so
                // unclaimed offers never starve subsequent senders or new batches.
                let passive_active = g
                    .inflight
                    .values()
                    .filter(|e| e.kind == GiftBatchKind::Gift && e.passive)
                    .count();
                let mut passive_slots = MAX_GIFT_PASSIVE_CONCURRENCY
                    .saturating_sub(passive_active)
                    .min(slots);
                let mut candidates: Vec<(u8, bool, i64, usize, usize)> = Vec::new();
                for bi in 0..g.batches.len() {
                    if g.batches[bi].kind != GiftBatchKind::Gift || !g.batches[bi].approved {
                        continue;
                    }
                    let batch_running = g.batches[bi].running;
                    for ri in 0..g.batches[bi].rows.len() {
                        let r = &g.batches[bi].rows[ri];
                        let active_dispatch = is_gift_active_dispatch_state(&r.state);
                        if !self.steam_id_allowed(&r.steamid)
                            || g.inflight.contains_key(&r.steamid)
                            || is_terminal_state(&r.state)
                            || r.state == "held"
                            || (!batch_running && active_dispatch)
                            || r.due_at > ts
                        {
                            continue;
                        }
                        let prio = gift_dispatch_priority(&r.state);
                        candidates.push((prio, !active_dispatch, r.due_at, bi, ri));
                    }
                }
                candidates.sort_by_key(|&(prio, passive, due_at, bi, ri)| {
                    (prio, passive, due_at, bi, ri)
                });
                for (_prio, is_passive, _due_at, bi, ri) in candidates {
                    if picked.len() >= slots {
                        break;
                    }
                    if is_passive {
                        if passive_slots == 0 {
                            continue;
                        }
                        passive_slots -= 1;
                    }
                    let batch_id = g.batches[bi].id.clone();
                    let batch_running = g.batches[bi].running;
                    let enc_target = g.batches[bi].encrypted_target.clone();
                    let target_pub = g.batches[bi].target.clone();
                    let row_clone = g.batches[bi].rows[ri].clone();
                    if g.inflight.contains_key(&row_clone.steamid) {
                        continue;
                    }
                    g.inflight.insert(
                        row_clone.steamid.clone(),
                        InflightEntry {
                            kind: GiftBatchKind::Gift,
                            passive: is_passive,
                        },
                    );
                    g.batches[bi].rows[ri].due_at = ts
                        + if is_gift_active_dispatch_state(&row_clone.state) {
                            20_000
                        } else {
                            10_000
                        };
                    picked.push((batch_id, batch_running, enc_target, target_pub, row_clone));
                }
            } else {
                let mut write_picked = false;
                for bi in 0..g.batches.len() {
                    if picked.len() >= slots {
                        break;
                    }
                    if g.batches[bi].kind != kind || !g.batches[bi].approved {
                        continue;
                    }
                    let batch_id = g.batches[bi].id.clone();
                    let batch_running = g.batches[bi].running;
                    let enc_target = g.batches[bi].encrypted_target.clone();
                    let target_pub = g.batches[bi].target.clone();
                    for ri in 0..g.batches[bi].rows.len() {
                        if picked.len() >= slots {
                            break;
                        }
                        let r = &g.batches[bi].rows[ri];
                        let is_write_stage =
                            matches!(r.state.as_str(), "queued" | "confirmation" | "retry");
                        if !self.steam_id_allowed(&r.steamid)
                            || g.inflight.contains_key(&r.steamid)
                            || is_terminal_state(&r.state)
                            || r.state == "held"
                            || (!batch_running && is_write_stage)
                            || (is_write_stage && ts < next_clock)
                            || r.due_at > ts
                        {
                            continue;
                        }
                        // Allow multiple readback/preflight workers concurrently while avoiding duplicate
                        // write-slot contention on the very same tick when write_gap_ms > 0.
                        if is_write_stage
                            && write_picked
                            && self.write_gap_ms() > 0
                            && r.state != "queued"
                        {
                            continue;
                        }
                        if is_write_stage && r.state != "queued" {
                            write_picked = true;
                        }
                        let row_clone = r.clone();
                        g.inflight.insert(
                            row_clone.steamid.clone(),
                            InflightEntry {
                                kind,
                                passive: false,
                            },
                        );
                        g.batches[bi].rows[ri].due_at =
                            ts + if row_clone.state == "queued" { 5_000 } else { 10_000 };
                        picked.push((
                            batch_id.clone(),
                            batch_running,
                            enc_target.clone(),
                            target_pub.clone(),
                            row_clone,
                        ));
                    }
                }
            }
            picked
        };

        if picked_list.is_empty() {
            return;
        }

        let mut handles = Vec::with_capacity(picked_list.len());
        for (batch_id, batch_running, enc_target, target_pub, row) in picked_list {
            let svc = Arc::clone(self);
            handles.push(tokio::spawn(async move {
                svc.run_picked_row(kind, batch_id, batch_running, enc_target, target_pub, row)
                    .await;
            }));
        }
        // Keep deterministic await in loopback tests; live mode runs non-blocking up to 8 concurrent rows.
        if self.test_overrides.is_some() {
            for h in handles {
                let _ = h.await;
            }
        }
    }

    async fn run_picked_row(
        self: &Arc<Self>,
        kind: GiftBatchKind,
        batch_id: String,
        batch_running: bool,
        enc_target: Option<String>,
        target_pub: Option<GiftTargetIdentity>,
        mut row: GiftBatchRow,
    ) {
        let steamid = row.steamid.clone();
        let initial_state = row.state.clone();
        let initial_resume_epoch = row.resume_epoch;
        let is_direct_write_state =
            matches!(initial_state.as_str(), "queued" | "retry" | "confirmation");
        let may_cancel_order = kind == GiftBatchKind::Purchase && initial_state == "order";

        // Coordinate per-account mutual exclusion with market_batch/market_reprice via `market.lock`
        // and enforce unified account market block & unresolved write-intent checks before any new
        // purchase, gift, confirmation, or buy-order cancel dispatch.
        let mut _account_market_lock = None;
        let mut defer_due_to_busy_lock = false;
        let is_loopback_test = self.test_overrides.is_some();
        let data_dir = self.data_dir.clone();
        let sid = steamid.clone();
        let lock_res = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let (canon_profile, canon_steam_id) = canonicalize_account_identity(&sid, None)?;
            if !is_loopback_test {
                ensure_steam_id_not_disabled_in_pool(&data_dir, &canon_steam_id)?;
            }
            let ledger_db =
                account_ledger_path_for_mode(&data_dir, &canon_profile, is_loopback_test)?;
            let lock = if !is_loopback_test {
                let acct_dir = ledger_db
                    .parent()
                    .ok_or_else(|| "账号账本目录无效".to_string())?;
                std::fs::create_dir_all(acct_dir)
                    .map_err(|e| format!("创建账号目录失败: {e}"))?;
                Some(
                    acquire_exclusive_lock_file(acct_dir, "market.lock")
                        .map_err(|_| "MARKET_LOCK_BUSY".to_string())?,
                )
            } else if let Some(acct_dir) = ledger_db.parent() {
                if acct_dir.is_dir() {
                    Some(
                        acquire_exclusive_lock_file(acct_dir, "market.lock")
                            .map_err(|_| "MARKET_LOCK_BUSY".to_string())?,
                    )
                } else {
                    None
                }
            } else {
                None
            };
            let write_boundary_err = if is_direct_write_state || may_cancel_order {
                check_gift_account_write_boundary(
                    &data_dir,
                    &ledger_db,
                    &canon_profile,
                    is_loopback_test,
                )
                .err()
            } else {
                None
            };
            Ok((lock, write_boundary_err))
        })
        .await
        .map_err(|e| format!("检查账号互斥锁失败: {e}"))
        .and_then(|r| r);

        let step_res = match lock_res {
            Ok((lock, write_boundary_err)) => {
                _account_market_lock = lock;
                if is_direct_write_state {
                    if let Some(reason) = write_boundary_err {
                        Err(reason)
                    } else {
                        match self.resolve_account_session(&steamid).await {
                            Ok(sess) => match kind {
                                GiftBatchKind::Purchase => {
                                    self.execute_purchase_step(
                                        &batch_id,
                                        batch_running,
                                        None,
                                        &mut row,
                                        &sess,
                                    )
                                    .await
                                }
                                GiftBatchKind::Gift => {
                                    self.execute_gift_step(
                                        &batch_id,
                                        batch_running,
                                        enc_target.as_deref(),
                                        target_pub.as_ref(),
                                        &mut row,
                                        &sess,
                                    )
                                    .await
                                }
                            },
                            Err(e) => Err(e),
                        }
                    }
                } else {
                    match self.resolve_account_session(&steamid).await {
                        Ok(sess) => match kind {
                            GiftBatchKind::Purchase => {
                                self.execute_purchase_step(
                                    &batch_id,
                                    batch_running,
                                    write_boundary_err.as_deref(),
                                    &mut row,
                                    &sess,
                                )
                                .await
                            }
                            GiftBatchKind::Gift => {
                                self.execute_gift_step(
                                    &batch_id,
                                    batch_running,
                                    enc_target.as_deref(),
                                    target_pub.as_ref(),
                                    &mut row,
                                    &sess,
                                )
                                .await
                            }
                        },
                        Err(e) => Err(e),
                    }
                }
            }
            Err(e) if e == "MARKET_LOCK_BUSY" => {
                defer_due_to_busy_lock = true;
                Ok(())
            }
            Err(e) => Err(e),
        };

        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.inflight.remove(&steamid);
        let ts = now_ms();
        if defer_due_to_busy_lock {
            if let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) {
                if let Some(slot) = b.rows.iter_mut().find(|x| x.steamid == steamid) {
                    slot.due_at = ts + 5_000;
                }
            }
            return;
        }
        if let Err(err) = step_res {
            row.last_error_at = Some(ts);
            if row.state == "sending" {
                row.state = "unknown".into();
                row.message = format!("提交阶段异常，状态待只读核对（不自动重发）：{}", sanitize_gift_message(&err));
            } else if row.state == "cancelling" {
                row.message = format!(
                    "撤单请求结果待核对（仅只读回查，不重复撤单）：{}",
                    sanitize_gift_message(&err)
                );
            } else if row.state == "confirmation" && row.confirmation_attempted_id.is_some() {
                row.state = "unknown".into();
                row.message = format!(
                    "安全确认提交结果待核对（不自动重复确认）：{}",
                    sanitize_gift_message(&err)
                );
            } else if kind == GiftBatchKind::Purchase && row.state == "unknown" {
                row.message = format!("原采购结果待核对；回查尚未完成：{}", sanitize_gift_message(&err));
            } else {
                row.message = sanitize_gift_message(&err);
            }
            if row.state == "queued" && !g.closed {
                row.state = "held".into();
            }
        }

        let next_clock = match kind {
            GiftBatchKind::Purchase => g.next_write.purchase,
            GiftBatchKind::Gift => g.next_write.gift,
        };
        row.due_at = if (initial_state == "queued" && row.state == "confirmation")
            || (initial_state == "confirmation" && row.state == "retry")
        {
            (ts + 1_500).max(next_clock)
        } else if kind == GiftBatchKind::Gift && row.state == "queued" {
            (ts + 1_500).max(next_clock)
        } else if row.state == "order" && matches!(initial_state.as_str(), "queued" | "retry") {
            ts + 3_000
        } else if row.state == "order" {
            ts + 8_000
        } else if matches!(row.state.as_str(), "escrow" | "email") {
            ts + 300_000
        } else if row.state == "offered" {
            ts + next_gift_offered_poll_delay_ms(row.sent_at, ts)
        } else if row.state == "unknown" || (row.state == "settling" && row.history_pending) {
            ts + 300_000
        } else {
            ts + 10_000
        };

        if let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) {
            if let Some(slot) = b.rows.iter_mut().find(|x| x.steamid == steamid) {
                if slot.manual_completion.is_some() {
                    // Keep manual force-complete status while preserving newly learned Steam IDs/responses.
                    if slot.order_id.is_none() && row.order_id.is_some() {
                        slot.order_id = row.order_id.clone();
                    }
                    if slot.offer_id.is_none() && row.offer_id.is_some() {
                        slot.offer_id = row.offer_id.clone();
                    }
                    if slot.purchase_response.is_none() && row.purchase_response.is_some() {
                        slot.purchase_response = row.purchase_response.clone();
                    }
                    if slot.gift_response.is_none() && row.gift_response.is_some() {
                        slot.gift_response = row.gift_response.clone();
                    }
                } else if slot.state == "superseded"
                    || (initial_state == "queued" && slot.state == "cancelled")
                    || (kind == GiftBatchKind::Gift
                        && initial_state == "queued"
                        && slot.resume_epoch != initial_resume_epoch
                        && row.offer_id.is_none()
                        && row.state != "sending"
                        && row.state != "unknown")
                {
                    // Never overwrite concurrent cancel-pending, recovery supersession, or a newer resume epoch.
                } else {
                    *slot = row;
                }
            }
            if kind == GiftBatchKind::Purchase {
                b.totals = Some(compute_currency_totals(&b.rows));
            }
            if b.rows.iter().all(|x| is_terminal_state(&x.state)) || b.waiting_for_repreview() {
                b.running = false;
            }
        }
        if let Err(save_err) = self.save_locked(&g) {
            let clean_save_err = sanitize_gift_message(&save_err);
            let banner = format!(
                "归集账本落盘失败（已暂停新写入，请检查磁盘权限并核对状态）：{clean_save_err}"
            );
            eprintln!("[steam-gift] CRITICAL journal persistence failed: {clean_save_err}");
            g.journal_load_error = Some(banner.clone());
            if let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) {
                b.running = false;
                if let Some(slot) = b.rows.iter_mut().find(|x| x.steamid == steamid) {
                    slot.last_error_at = Some(ts);
                    slot.message = if slot.message.is_empty() {
                        banner
                    } else {
                        format!("{} | {banner}", slot.message)
                    };
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_write_slot_status(
        &self,
        batch_id: &str,
        steamid: &str,
        kind: GiftBatchKind,
        expected_states: &[&str],
        new_state: &str,
        set_sent_at: bool,
        clear_purchase_response: bool,
        confirmation_attempt_id: Option<&str>,
        expected_resume_epoch: Option<u64>,
        gift_inv_verified_at: Option<i64>,
    ) -> Result<WriteSlotStatus, String> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // During graceful shutdown, reject silently so sleeping preflight workers do not turn
        // queued rows into `held` via error handling.
        if g.closed {
            return Ok(WriteSlotStatus::Rejected);
        }
        self.check_enabled_locked(&g)?;
        let ts = now_ms();
        let next_clock = match kind {
            GiftBatchKind::Purchase => g.next_write.purchase,
            GiftBatchKind::Gift => g.next_write.gift,
        };
        if ts < next_clock {
            return Ok(WriteSlotStatus::RateLimited {
                wait_ms: next_clock.saturating_sub(ts),
            });
        }
        // Validate batch/row state and newer-cache consistency before taking a mutable borrow of `g.batches`.
        {
            let Some(b) = g.batches.iter().find(|b| b.id == batch_id) else {
                return Err("批次不存在".into());
            };
            if !b.approved || !b.running {
                return Ok(WriteSlotStatus::Rejected);
            }
            let Some(slot) = b.rows.iter().find(|r| r.steamid == steamid) else {
                return Err("批次记录不存在".into());
            };
            if slot.manual_completion.is_some()
                || !expected_states.contains(&slot.state.as_str())
                || expected_resume_epoch.is_some_and(|exp| slot.resume_epoch != exp)
            {
                return Ok(WriteSlotStatus::Rejected);
            }
            if let Some(cid) = confirmation_attempt_id {
                if slot.confirmation_attempted_id.as_deref() == Some(cid) {
                    return Ok(WriteSlotStatus::Rejected);
                }
            }
            if kind == GiftBatchKind::Gift && new_state == "sending" {
                let Some(inv_ts) = gift_inv_verified_at else {
                    return Err("发送前缺少有效库存核实记录，请重新核对".into());
                };
                if !is_within_fresh_window(inv_ts, ts, EXEC_PREFLIGHT_REUSE_TTL_MS) {
                    return Err("发送前库存核实已超时，请重新核对".into());
                }
                if let Some(entry) = g.inventory.get(&slot.steamid) {
                    if slot.assets.iter().any(|a| entry.has_product_error(&a.product)) {
                        return Err("发送前对应品类库存读取失败，请核对库存后重试".into());
                    }
                }
                if Self::gift_assets_conflict_with_newer_cache_locked(
                    &g,
                    &slot.steamid,
                    &slot.assets,
                    inv_ts,
                    false,
                ) {
                    return Err("较新库存记录显示所选物品已变更或不可赠送，请重新预览".into());
                }
            }
        }
        {
            let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) else {
                return Err("批次不存在".into());
            };
            let Some(slot) = b.rows.iter_mut().find(|r| r.steamid == steamid) else {
                return Err("批次记录不存在".into());
            };
            if let Some(cid) = confirmation_attempt_id {
                slot.confirmation_attempted_id = Some(cid.to_string());
            }
            slot.state = new_state.into();
            if set_sent_at {
                slot.sent_at = Some(ts);
            }
            if clear_purchase_response {
                // Retire prior HTTP 406 challenge atomically before dispatching continuation POST.
                slot.purchase_response = None;
            }
        }
        let next_ts = ts + self.write_gap_ms();
        match kind {
            GiftBatchKind::Purchase => g.next_write.purchase = next_ts,
            GiftBatchKind::Gift => g.next_write.gift = next_ts,
        }
        self.save_locked(&g)?;
        Ok(WriteSlotStatus::Reserved)
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_write_slot(
        &self,
        batch_id: &str,
        steamid: &str,
        kind: GiftBatchKind,
        expected_states: &[&str],
        new_state: &str,
        set_sent_at: bool,
        clear_purchase_response: bool,
    ) -> Result<bool, String> {
        Ok(matches!(
            self.reserve_write_slot_status(
                batch_id,
                steamid,
                kind,
                expected_states,
                new_state,
                set_sent_at,
                clear_purchase_response,
                None,
                None,
                None,
            )?,
            WriteSlotStatus::Reserved
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn wait_and_reserve_write_slot(
        &self,
        batch_id: &str,
        steamid: &str,
        kind: GiftBatchKind,
        expected_states: &[&str],
        new_state: &str,
        set_sent_at: bool,
        clear_purchase_response: bool,
        confirmation_attempt_id: Option<&str>,
        expected_resume_epoch: Option<u64>,
        gift_inv_verified_at: Option<i64>,
    ) -> Result<bool, String> {
        let deadline = now_ms().saturating_add(MAX_GIFT_WRITE_WAIT_MS);
        loop {
            match self.reserve_write_slot_status(
                batch_id,
                steamid,
                kind,
                expected_states,
                new_state,
                set_sent_at,
                clear_purchase_response,
                confirmation_attempt_id,
                expected_resume_epoch,
                gift_inv_verified_at,
            )? {
                WriteSlotStatus::Reserved => return Ok(true),
                WriteSlotStatus::Rejected => return Ok(false),
                WriteSlotStatus::RateLimited { wait_ms } => {
                    let remaining = deadline.saturating_sub(now_ms());
                    if remaining <= 0 {
                        return Ok(false);
                    }
                    let sleep_ms = wait_ms.min(remaining).clamp(25, 500) as u64;
                    tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn approve_unique_confirmation(
        &self,
        batch_id: &str,
        kind: GiftBatchKind,
        steamid: &str,
        conf_type: i64,
        creator_id: &str,
        confirmation_attempted_id: &mut Option<String>,
        sess: &CachedGiftSession,
    ) -> Result<ConfirmApprovalState, String> {
        if confirmation_attempted_id.as_deref() == Some(creator_id) {
            return Ok(ConfirmApprovalState::Unknown(
                "该笔确认已尝试提交，仅只读回查不再重复确认".into(),
            ));
        }
        let offset = query_steam_time_offset(steamid, &sess.proxy, &self.gate, self.api_origin())
            .await
            .unwrap_or(0);
        let time_secs = chrono::Utc::now().timestamp().saturating_add(offset);
        let confs = fetch_mobile_confirmations(
            steamid,
            &sess.identity_secret,
            time_secs,
            &sess.cookies_header,
            &sess.proxy,
            &self.gate,
            self.comm_origin(),
        )
        .await
        .map_err(|e| e.to_string())?;
        let Some(_) = select_unique_confirmation_by_type(&confs, conf_type, creator_id)
            .map_err(|e| e.to_string())?
        else {
            return Ok(ConfirmApprovalState::Missing);
        };
        let reserved = if kind == GiftBatchKind::Gift {
            self.wait_and_reserve_write_slot(
                batch_id,
                steamid,
                kind,
                &["confirmation"],
                "confirmation",
                false,
                false,
                Some(creator_id),
                None,
                None,
            )
            .await?
        } else {
            matches!(
                self.reserve_write_slot_status(
                    batch_id,
                    steamid,
                    kind,
                    &["confirmation"],
                    "confirmation",
                    false,
                    false,
                    Some(creator_id),
                    None,
                    None,
                )?,
                WriteSlotStatus::Reserved
            )
        };
        if !reserved {
            return Ok(ConfirmApprovalState::Deferred);
        }
        // Mirror persisted write-ahead attempt marker onto the in-memory row before HTTP send.
        *confirmation_attempted_id = Some(creator_id.to_string());
        let out = match approve_gift_confirmation(
            steamid,
            &sess.identity_secret,
            time_secs,
            &confs,
            conf_type,
            creator_id,
            &sess.cookies_header,
            &sess.proxy,
            &self.gate,
            self.comm_origin(),
        )
        .await
        {
            Ok(o) => o,
            Err(ListingError::Community(
                CommunityError::GateThrottled { .. }
                | CommunityError::GateTimeout { .. }
                | CommunityError::Cancelled(_),
            )) => {
                // Local pre-send gate rejection proves 0 HTTP bytes left the host; persist the
                // rollback BEFORE clearing the in-memory marker so disk and memory stay consistent.
                let rollback_res = {
                    let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) {
                        if let Some(slot) = b.rows.iter_mut().find(|r| r.steamid == steamid) {
                            if slot.confirmation_attempted_id.as_deref() == Some(creator_id) {
                                slot.confirmation_attempted_id = None;
                            }
                        }
                    }
                    self.save_locked(&g)
                };
                match rollback_res {
                    Ok(()) => {
                        *confirmation_attempted_id = None;
                        return Ok(ConfirmApprovalState::Deferred);
                    }
                    Err(save_err) => {
                        return Err(format!("本地限流后回滚确认标记落盘失败: {save_err}"));
                    }
                }
            }
            Err(e) => return Err(e.to_string()),
        };
        match out {
            ApproveConfirmationOutcome::Accepted => Ok(ConfirmApprovalState::Approved),
            ApproveConfirmationOutcome::Unknown { reason } => {
                Ok(ConfirmApprovalState::Unknown(reason))
            }
        }
    }

    async fn execute_purchase_step(
        &self,
        batch_id: &str,
        batch_running: bool,
        account_write_blocked: Option<&str>,
        r: &mut GiftBatchRow,
        sess: &CachedGiftSession,
    ) -> Result<(), String> {
        let product = GiftProduct::parse(r.product.as_deref().unwrap_or("key"))
            .map_err(|e| e.to_string())?;
        let exp_cur = r.currency;

        if r.state == "queued" {
            let w = read_gift_wallet(
                &r.steamid,
                exp_cur,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.persist_wallet_cache(&w).await;
            let quote = read_gift_orderbook(
                &r.steamid,
                product,
                w.currency,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            assert_gift_quote_matches_wallet(&quote, &w).map_err(|e| e.to_string())?;
            let orders = read_open_buy_orders(
                &r.steamid,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            let billing = match w.billing_country.clone() {
                Some(country) => a3_market::GiftBillingInfo {
                    country,
                    currency: w.currency,
                },
                None => read_gift_billing(
                    &r.steamid,
                    w.currency,
                    &sess.cookies_header,
                    &sess.proxy,
                    &self.gate,
                    self.comm_origin(),
                )
                .await
                .map_err(|e| e.to_string())?,
            };
            if !orders.is_empty() || r.country.as_deref() != Some(billing.country.as_str()) {
                r.state = "held".into();
                r.message = "存在其他买单或账单地区变化，请核对后继续".into();
                return Ok(());
            }
            let reserve = r.reserve.unwrap_or(0);
            let (qty, total_fen) =
                compute_gift_affordable(w.balance_fen, quote.unit_fen, reserve)
                    .map_err(|e| e.to_string())?;
            r.before = Some(w.balance_fen);
            r.unit_fen = Some(quote.unit_fen);
            r.quantity = Some(qty);
            r.total_fen = Some(total_fen);
            if qty == 0 {
                r.state = "skipped".into();
                r.after = Some(w.balance_fen);
                r.spent_fen = Some(0);
                r.message = "扣除保留额后不足购买一件，未提交买单".into();
                return Ok(());
            }
            let inv_before = read_gift_inventory(
                &r.steamid,
                &[product],
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            r.inventory_before = Some(inv_before);

            // Persist `inventory_before` + `sending` atomically before network dispatch.
            {
                let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(b) = g.batches.iter_mut().find(|b| b.id == batch_id) {
                    if let Some(slot) = b.rows.iter_mut().find(|x| x.steamid == r.steamid) {
                        slot.before = r.before;
                        slot.unit_fen = r.unit_fen;
                        slot.quantity = r.quantity;
                        slot.total_fen = r.total_fen;
                        slot.inventory_before = r.inventory_before.clone();
                    }
                }
            }
            if !self.reserve_write_slot(
                batch_id,
                &r.steamid,
                GiftBatchKind::Purchase,
                &["queued"],
                "sending",
                true,
                false,
            )? {
                return Ok(());
            }
            r.state = "sending".into();
            r.sent_at = Some(now_ms());
            match submit_create_buy_order(
                &r.steamid,
                &sess.session_id,
                product,
                w.currency,
                quote.unit_fen,
                qty,
                &billing.country,
                r.challenge.as_deref(),
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            {
                Ok(out) => Self::apply_buy_order_outcome(r, out),
                Err(
                    e @ ListingError::Community(
                        CommunityError::GateThrottled { .. }
                            | CommunityError::GateTimeout { .. }
                            | CommunityError::Cancelled(_),
                    ),
                ) => {
                    r.state = "queued".into();
                    return Err(e.to_string());
                }
                Err(other) => {
                    r.state = "unknown".into();
                    r.message = format!(
                        "买单提交结果待核对，不重复下单：{}",
                        sanitize_gift_message(&other.to_string())
                    );
                }
            }
            return Ok(());
        }

        if r.state == "confirmation" {
            let cid = r
                .challenge
                .clone()
                .ok_or_else(|| "缺少采购确认编号".to_string())?;
            match self
                .approve_unique_confirmation(
                    batch_id,
                    GiftBatchKind::Purchase,
                    &r.steamid,
                    MARKET_CONFIRMATION_TYPE_BUY_ORDER,
                    &cid,
                    &mut r.confirmation_attempted_id,
                    sess,
                )
                .await?
            {
                ConfirmApprovalState::Approved => {
                    r.state = "retry".into();
                    r.message = "安全确认已提交，准备续提原买单".into();
                }
                ConfirmApprovalState::Missing => {
                    r.message = "暂未在令牌列表找到本笔购买确认，等待同步或人工核对".into();
                }
                ConfirmApprovalState::Deferred => {}
                ConfirmApprovalState::Unknown(reason) => {
                    r.state = "unknown".into();
                    r.message = format!("安全确认结果待核对（不自动重复确认）：{reason}");
                }
            }
            return Ok(());
        }

        if r.state == "retry" {
            let w = read_gift_wallet(
                &r.steamid,
                exp_cur,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.persist_wallet_cache(&w).await;
            let total = r.total_fen.unwrap_or(0);
            let reserve = r.reserve.unwrap_or(0);
            if w.balance_fen.saturating_sub(total) < reserve {
                return Err("余额变化，原购买确认尚不能续提".into());
            }
            let country = r
                .country
                .clone()
                .ok_or_else(|| "缺少账单国家代码".to_string())?;
            if !self.reserve_write_slot(
                batch_id,
                &r.steamid,
                GiftBatchKind::Purchase,
                &["retry"],
                "sending",
                false,
                true,
            )? {
                return Ok(());
            }
            r.state = "sending".into();
            r.purchase_response = None;
            match submit_create_buy_order(
                &r.steamid,
                &sess.session_id,
                product,
                w.currency,
                r.unit_fen.unwrap_or(1),
                r.quantity.unwrap_or(1),
                &country,
                r.challenge.as_deref(),
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            {
                Ok(out) => Self::apply_buy_order_outcome(r, out),
                Err(
                    e @ ListingError::Community(
                        CommunityError::GateThrottled { .. }
                            | CommunityError::GateTimeout { .. }
                            | CommunityError::Cancelled(_),
                    ),
                ) => {
                    r.state = "retry".into();
                    return Err(e.to_string());
                }
                Err(other) => {
                    r.state = "unknown".into();
                    r.message = format!(
                        "续提买单结果待核对，不重复下单：{}",
                        sanitize_gift_message(&other.to_string())
                    );
                }
            }
            return Ok(());
        }

        if matches!(r.state.as_str(), "order" | "cancelling" | "settling") {
            let order_id = r
                .order_id
                .clone()
                .ok_or_else(|| "缺少买单编号".to_string())?;
            let qty = r.quantity.unwrap_or(1);
            let st = read_buy_order_status(
                &r.steamid,
                &sess.session_id,
                &order_id,
                product,
                qty,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            let orders = read_open_buy_orders(
                &r.steamid,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            let open = orders.iter().find(|o| o.buy_orderid == order_id);
            if st.success_code != 1 && !(st.success_code == 8 && open.is_none()) {
                return Err("买单状态尚未可核实".into());
            }
            let purchased = st.filled_quantity.or(r.purchased).unwrap_or(0);
            if purchased > qty {
                return Err("成交数量超过本批范围".into());
            }
            r.purchased = Some(purchased);

            let sent_at = r.sent_at.unwrap_or(0);
            if let Some(open_order) = open {
                if r.state == "cancelling" {
                    // B-P1-7: Never re-dispatch cancelbuyorder from `cancelling`; reconcile read-only.
                    r.message = "已提交撤单，买单仍在等待 Steam 关闭；仅只读回查，不再重复撤单".into();
                    return Ok(());
                }
                if now_ms().saturating_sub(sent_at) >= self.cancel_after_ms() {
                    if !batch_running {
                        r.state = "order".into();
                        r.message = "买单尚未结束；本批已暂停，仅回查".into();
                        return Ok(());
                    }
                    if let Some(reason) = account_write_blocked {
                        return Err(reason.to_string());
                    }
                    if open_order.appid != product.appid()
                        || open_order.hash != product.market_hash_name()
                    {
                        return Err("买单身份发生变化".into());
                    }
                    if !self.reserve_write_slot(
                        batch_id,
                        &r.steamid,
                        GiftBatchKind::Purchase,
                        &["order"],
                        "cancelling",
                        false,
                        false,
                    )? {
                        return Ok(());
                    }
                    r.state = "cancelling".into();
                    let ok = submit_cancel_buy_order(
                        &r.steamid,
                        &sess.session_id,
                        &order_id,
                        &sess.cookies_header,
                        &sess.proxy,
                        &self.gate,
                        self.comm_origin(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    if !ok {
                        return Err("未成交买单尚未撤回（仅只读回查，不重复撤单）".into());
                    }
                    r.state = "settling".into();
                    r.message = "已提交撤单，等待到账回查".into();
                    return Ok(());
                }
                r.state = "order".into();
                r.message = if purchased > 0 {
                    "部分成交，等待剩余数量".into()
                } else {
                    "等待成交；两分钟后撤回未成交部分".into()
                };
                return Ok(());
            }

            // Order closed on Steam; verify wallet + inventory (+ history fallback).
            r.order_closed_at.get_or_insert_with(now_ms);
            let wallet = read_gift_wallet(
                &r.steamid,
                exp_cur,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.persist_wallet_cache(&wallet).await;
            let inv_req_ts = now_ms();
            let inv = read_gift_inventory(
                &r.steamid,
                &[product],
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.merge_product_inventory_at(&r.steamid, product, &inv, inv_req_ts);

            let before = r.before.unwrap_or(0);
            let after = wallet.balance_fen;
            let spent_fen = before.saturating_sub(after);
            let total_fen = r.total_fen.unwrap_or(0);
            let qty_sum = |items: &[GiftInventoryItem]| -> i64 {
                items
                    .iter()
                    .filter(|a| a.product == product.key())
                    .map(|a| a.amount)
                    .sum()
            };
            let inv_before = r.inventory_before.as_deref().unwrap_or(&[]);
            let increase = qty_sum(&inv).saturating_sub(qty_sum(inv_before));
            let covered = st.receipts.as_deref().is_some_and(|rs| {
                rs.iter().all(|rc| {
                    let after_amt = inv
                        .iter()
                        .find(|i| i.assetid == rc.assetid)
                        .map_or(0, |i| i.amount);
                    let before_amt = inv_before
                        .iter()
                        .find(|i| i.assetid == rc.assetid)
                        .map_or(0, |i| i.amount);
                    after_amt.saturating_sub(before_amt) >= rc.amount
                })
            });

            if let Some(receipts) = st.receipts.clone() {
                if covered
                    && purchased > 0
                    && increase >= purchased
                    && spent_fen > 0
                    && spent_fen <= total_fen
                {
                    r.after = Some(after);
                    r.spent_fen = Some(spent_fen);
                    r.receipts = Some(receipts);
                    r.state = if purchased == qty { "complete" } else { "partial" }.into();
                    r.message = if r.state == "complete" {
                        "采购完成；在库存赠送页查看解锁状态".into()
                    } else {
                        "部分成交；未成交买单已结束".into()
                    };
                    return Ok(());
                }
                if purchased == 0
                    && spent_fen == 0
                    && increase == 0
                    && now_ms().saturating_sub(sent_at) >= self.cancel_after_ms()
                {
                    r.after = Some(after);
                    r.spent_fen = Some(0);
                    r.state = "cancelled".into();
                    r.message = "未成交；买单已撤回，余额未消耗".into();
                    return Ok(());
                }
            }

            // Fallback: triple-reconcile via `/market/myhistory/`.
            r.state = "settling".into();
            r.history_pending = true;
            let end_ms = r.order_closed_at.unwrap_or_else(now_ms).min(now_ms());
            let proof = read_gift_purchase_history(
                &r.steamid,
                product,
                wallet.currency,
                sent_at,
                end_ms,
                qty,
                r.unit_fen.unwrap_or(1),
                total_fen,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            if proof.quantity == 0
                && increase == 0
                && spent_fen == 0
                && now_ms().saturating_sub(sent_at) >= self.cancel_after_ms()
            {
                r.purchased = Some(0);
                r.after = Some(after);
                r.spent_fen = Some(0);
                r.state = "cancelled".into();
                r.history_pending = false;
                r.message = "未成交；买单已结束，余额未消耗".into();
                return Ok(());
            }
            if proof.quantity > 0
                && increase == proof.quantity
                && spent_fen == proof.spent_fen
                && after >= r.reserve.unwrap_or(0)
            {
                r.purchased = Some(proof.quantity);
                r.spent_fen = Some(proof.spent_fen);
                r.after = Some(after);
                r.receipts = Some(proof.receipts);
                r.history_pending = false;
                r.state = if proof.quantity == qty { "complete" } else { "partial" }.into();
                r.message = if r.state == "complete" {
                    "采购完成；分笔成交已通过历史与库存核对".into()
                } else {
                    "部分成交；历史、库存与余额已核对".into()
                };
            } else {
                r.message = "成交历史、库存与余额记录尚未一致，等待回查".into();
            }
            return Ok(());
        }

        if r.state == "unknown" && r.offer_id.is_none() {
            // Recover saved HTTP 406 mobile challenge without re-posting a new buy order.
            if let Some(ref resp) = r.purchase_response {
                if resp.is_purchase_challenge() {
                    if let Some(cid) = resp.challenge_id.clone() {
                        if (r.challenge.is_none() || r.challenge.as_deref() == Some(cid.as_str()))
                            && r.confirmation_attempted_id.as_deref() != Some(cid.as_str())
                        {
                            r.challenge = Some(cid);
                            r.state = "confirmation".into();
                            r.message = "等待本笔购买安全确认".into();
                            return Ok(());
                        }
                    }
                }
            }
            let wallet = read_gift_wallet(
                &r.steamid,
                exp_cur,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.persist_wallet_cache(&wallet).await;
            let inv_req_ts = now_ms();
            let inv = read_gift_inventory(
                &r.steamid,
                &[product],
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            self.merge_product_inventory_at(&r.steamid, product, &inv, inv_req_ts);
            let orders = read_open_buy_orders(
                &r.steamid,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            .map_err(|e| e.to_string())?;
            let open_cnt = orders
                .iter()
                .filter(|o| o.appid == product.appid() && o.hash == product.market_hash_name())
                .count();
            r.after = Some(wallet.balance_fen);
            r.message = format!(
                "结果待核对（不自动重发）· 已回查余额与库存，同品挂单 {open_cnt} 笔"
            );
        }
        Ok(())
    }

    fn apply_buy_order_outcome(r: &mut GiftBatchRow, out: CreateBuyOrderOutcome) {
        match out {
            CreateBuyOrderOutcome::Created { order_id, summary } => {
                r.purchase_response = Some(summary);
                r.order_id = Some(order_id);
                r.state = "order".into();
                r.message = "买单已创建，正在核对成交".into();
            }
            CreateBuyOrderOutcome::NeedConfirmation {
                challenge_id,
                summary,
            } => {
                r.purchase_response = Some(summary);
                if r.challenge
                    .as_deref()
                    .is_some_and(|old| old != challenge_id.as_str())
                {
                    r.state = "unknown".into();
                    r.message = "购买确认编号发生变化，结果待核对".into();
                } else {
                    r.challenge = Some(challenge_id);
                    r.state = "confirmation".into();
                    r.message = "等待本笔购买安全确认".into();
                }
            }
            CreateBuyOrderOutcome::Rejected { summary } => {
                let msg = summary
                    .message
                    .clone()
                    .unwrap_or_else(|| format!("返回码 {}", summary.result.unwrap_or(0)));
                r.purchase_response = Some(summary);
                r.state = "rejected".into();
                r.message = format!("Steam 拒绝采购：{msg}");
            }
            CreateBuyOrderOutcome::Unknown { summary } => {
                let msg = summary
                    .message
                    .clone()
                    .unwrap_or_else(|| format!("HTTP {}", summary.status));
                r.purchase_response = Some(summary);
                r.state = "unknown".into();
                r.message = format!("采购结果待核对（不自动重发）：{msg}");
            }
        }
    }

    #[cfg(test)]
    fn merge_product_inventory(&self, steamid: &str, product: GiftProduct, fresh: &[GiftInventoryItem]) {
        self.merge_product_inventory_at(steamid, product, fresh, now_ms());
    }

    fn merge_product_inventory_at(
        &self,
        steamid: &str,
        product: GiftProduct,
        fresh: &[GiftInventoryItem],
        fetched_at: i64,
    ) {
        let snap = if let Ok(mut g) = self.inner.lock() {
            let entry = g.inventory.entry(steamid.to_string()).or_insert(InventoryCacheEntry {
                rows: Vec::new(),
                at: 0,
                product_at: BTreeMap::new(),
                product_errors: BTreeMap::new(),
                error: None,
            });
            let pkey = product.key();
            let existing_at = entry.product_at.get(pkey).copied().unwrap_or(0);
            let merge_now = now_ms();
            if existing_at > fetched_at && existing_at <= merge_now {
                // Never let an older/slower fetch overwrite a newer valid per-product snapshot,
                // while still allowing a live read to heal a future-dated clock-skew entry.
                None
            } else {
                if entry.at > 0 && entry.product_at.is_empty() {
                    let prev_at = entry.at;
                    for old_item in &entry.rows {
                        entry
                            .product_at
                            .entry(old_item.product.clone())
                            .or_insert(prev_at);
                    }
                }
                // If an account-wide error was present (e.g. legacy or session failure),
                // preserve it on other products instead of silently clearing them.
                if entry.product_errors.is_empty() {
                    if let Some(acct_err) = entry.error.clone() {
                        for other in GiftProduct::all() {
                            if other != product {
                                entry
                                    .product_errors
                                    .insert(other.key().to_string(), acct_err.clone());
                            }
                        }
                    }
                }
                entry.rows.retain(|a| a.product != pkey);
                entry.rows.extend(fresh.iter().cloned());
                entry.product_at.insert(pkey.to_string(), fetched_at);
                entry.product_errors.remove(pkey);
                // Keep existing full-account timestamp intact on single-product merges; only initialize when absent.
                if entry.at == 0 {
                    entry.at = fetched_at;
                }
                entry.rebuild_error_summary();
                // Never bump global `inventory_updated_at` on background per-account/per-product merges.
                Some(Self::snapshot_inventory_cache_locked(&mut g, false))
            }
        } else {
            None
        };
        if let Some((seq, payload)) = snap {
            self.persist_inventory_cache_async(seq, payload);
        }
    }

    /// Invalidates cached freshness for delivered product categories before releasing
    /// a completed gift row's local hold, so a failed post-delivery inventory readback
    /// can never allow just-delivered assets to be reused from a still-fresh 5m cache.
    fn invalidate_products_inventory_cache(&self, steamid: &str, products: &[GiftProduct]) {
        if products.is_empty() {
            return;
        }
        let snap = if let Ok(mut g) = self.inner.lock() {
            if let Some(entry) = g.inventory.get_mut(steamid) {
                let prev_at = entry.at;
                if prev_at > 0 && entry.product_at.is_empty() {
                    for old_item in &entry.rows {
                        entry
                            .product_at
                            .entry(old_item.product.clone())
                            .or_insert(prev_at);
                    }
                }
                for &p in products {
                    entry.product_at.insert(p.key().to_string(), 0);
                }
                Some(Self::snapshot_inventory_cache_locked(&mut g, false))
            } else {
                None
            }
        } else {
            None
        };
        if let Some((seq, payload)) = snap {
            self.persist_inventory_cache_async(seq, payload);
        }
    }

    async fn execute_gift_step(
        &self,
        batch_id: &str,
        batch_running: bool,
        encrypted_target: Option<&str>,
        target_pub: Option<&GiftTargetIdentity>,
        r: &mut GiftBatchRow,
        sess: &CachedGiftSession,
    ) -> Result<(), String> {
        let enc = encrypted_target.ok_or_else(|| "缺少加密的目标交易链接".to_string())?;
        let target: ParsedTradeLink =
            dpapi_unprotect_json(enc).map_err(|e| format!("解密目标交易链接失败: {e}"))?;
        if let Some(pub_id) = target_pub {
            let expected_partner = pub_id
                .steamid
                .parse::<u64>()
                .ok()
                .and_then(|s| s.checked_sub(STEAM_ID64_BASE))
                .map(|p| p.to_string());
            if target.steamid != pub_id.steamid || expected_partner.as_deref() != Some(target.partner.as_str()) {
                return Err("保存的目标身份不一致".into());
            }
        }

        if r.state == "queued" {
            let now = now_ms();
            let target_fresh = r
                .target_verified_at
                .is_some_and(|t| is_within_fresh_window(t, now, EXEC_PREFLIGHT_REUSE_TTL_MS));
            if !target_fresh {
                let target_req_ts = now_ms();
                let identity = read_gift_target(
                    &r.steamid,
                    &target,
                    &sess.cookies_header,
                    &sess.proxy,
                    &self.gate,
                    self.comm_origin(),
                )
                .await
                .map_err(|e| e.to_string())?;
                if identity.escrow_days > r.escrow_days.unwrap_or(0) {
                    return Err("交易暂挂期限增加，请重新预览".into());
                }
                r.target_verified_at = Some(target_req_ts);
            }

            let inv_check_now = now_ms();
            let inv_fresh = r.inventory_verified_at.is_some_and(|inv_ts| {
                if !is_within_fresh_window(inv_ts, inv_check_now, EXEC_PREFLIGHT_REUSE_TTL_MS) {
                    return false;
                }
                let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = g.inventory.get(&r.steamid) {
                    if r.assets.iter().any(|a| entry.has_product_error(&a.product)) {
                        return false;
                    }
                }
                !Self::gift_assets_conflict_with_newer_cache_locked(
                    &g,
                    &r.steamid,
                    &r.assets,
                    inv_ts,
                    false,
                )
            });
            if !inv_fresh {
                let prods: Vec<GiftProduct> = r
                    .assets
                    .iter()
                    .filter_map(|a| GiftProduct::parse(&a.product).ok())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut inv = Vec::new();
                let mut min_fetched_at: Option<i64> = None;
                for &prod in &prods {
                    let req_ts = now_ms();
                    let subset = read_gift_inventory(
                        &r.steamid,
                        &[prod],
                        &sess.cookies_header,
                        &sess.proxy,
                        &self.gate,
                        self.comm_origin(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    self.merge_product_inventory_at(&r.steamid, prod, &subset, req_ts);
                    inv.extend(subset);
                    min_fetched_at = Some(min_fetched_at.map_or(req_ts, |m| m.min(req_ts)));
                }
                for a in &r.assets {
                    let found = inv.iter().find(|x| {
                        x.assetid == a.assetid && x.appid == a.appid && x.contextid == a.contextid
                    });
                    if found.is_none_or(|f| !f.tradable || f.amount < a.amount) {
                        return Err("所选物品已变化或不可赠送".into());
                    }
                }
                r.inventory_verified_at = min_fetched_at;
            }
            if !self
                .wait_and_reserve_write_slot(
                    batch_id,
                    &r.steamid,
                    GiftBatchKind::Gift,
                    &["queued"],
                    "sending",
                    true,
                    false,
                    None,
                    Some(r.resume_epoch),
                    r.inventory_verified_at,
                )
                .await?
            {
                return Ok(());
            }
            r.state = "sending".into();
            r.sent_at = Some(now_ms());
            let marker = r
                .marker
                .clone()
                .unwrap_or_else(|| format!("道具赠送 {}", Uuid::new_v4()));
            r.marker = Some(marker.clone());
            let out = match submit_gift_trade_offer(
                &r.steamid,
                &sess.session_id,
                &target,
                &r.assets,
                &marker,
                &sess.cookies_header,
                &sess.proxy,
                &self.gate,
                self.comm_origin(),
            )
            .await
            {
                Ok(o) => o,
                Err(
                    e @ ListingError::Community(
                        CommunityError::GateThrottled { .. }
                            | CommunityError::GateTimeout { .. }
                            | CommunityError::Cancelled(_),
                    ),
                ) => {
                    r.state = "queued".into();
                    return Err(e.to_string());
                }
                Err(other) => {
                    r.state = "unknown".into();
                    r.message = format!(
                        "报价发送结果待核对，不重复赠送：{}",
                        sanitize_gift_message(&other.to_string())
                    );
                    return Ok(());
                }
            };
            match out {
                SendGiftOfferOutcome::Sent {
                    offer_id,
                    needs_mobile_confirmation,
                    needs_email_confirmation,
                } => {
                    r.offer_id = Some(offer_id);
                    r.state = if needs_mobile_confirmation {
                        "confirmation"
                    } else if needs_email_confirmation {
                        "email"
                    } else {
                        "offered"
                    }
                    .into();
                    r.message = if needs_email_confirmation {
                        "需要发送账号在邮箱确认".into()
                    } else {
                        "报价已发送".into()
                    };
                }
                SendGiftOfferOutcome::Unknown { summary } => {
                    let msg = summary
                        .message
                        .clone()
                        .unwrap_or_else(|| format!("HTTP {}", summary.status));
                    r.gift_response = Some(summary);
                    r.state = "unknown".into();
                    r.message = format!("报价发送结果待核对，不重复赠送；{msg}");
                }
            }
            return Ok(());
        }

        if r.state == "unknown" && r.offer_id.is_none() {
            let sent_at = r.sent_at.unwrap_or(0);
            let cutoff = ((sent_at / 1000).saturating_sub(60)).to_string();
            let marker = r.marker.as_deref().unwrap_or("");
            let mut all_sent: Vec<Value> = Vec::new();
            let mut cursor = String::new();
            let mut truncated = false;
            for page in 0..5 {
                let mut params: Vec<(&str, &str)> = vec![
                    ("get_sent_offers", "1"),
                    ("get_received_offers", "0"),
                    ("get_descriptions", "1"),
                    ("active_only", "0"),
                    ("time_historical_cutoff", &cutoff),
                ];
                if !cursor.is_empty() {
                    params.push(("cursor", &cursor));
                }
                let data = query_econ_service(
                    &r.steamid,
                    "GetTradeOffers",
                    &params,
                    &sess.cookies_header,
                    &sess.proxy,
                    &self.gate,
                    self.api_origin(),
                )
                .await
                .map_err(|e| e.to_string())?;
                if let Some(arr) = data.get("trade_offers_sent").and_then(Value::as_array) {
                    all_sent.extend(arr.iter().cloned());
                }
                let next = data
                    .get("next_cursor")
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
                    .filter(|c| !c.is_empty() && c != "0");
                match next {
                    Some(c) => {
                        if page == 4 {
                            truncated = true;
                        }
                        cursor = c;
                    }
                    None => break,
                }
            }
            let any_marker_hit = !marker.is_empty()
                && all_sent
                    .iter()
                    .any(|o| o.get("message").and_then(Value::as_str) == Some(marker));
            let matches: Vec<&Value> = all_sent
                .iter()
                .filter(|o| {
                    o.get("message").and_then(Value::as_str) == Some(marker)
                        && o.get("time_created")
                            .and_then(Value::as_i64)
                            .is_some_and(|t| t * 1000 >= sent_at.saturating_sub(60_000))
                        && matches_gift_offer(o, &r.assets, &target.partner)
                })
                .collect();
            if matches.is_empty()
                && !any_marker_hit
                && !truncated
                && r.gift_response
                    .as_ref()
                    .is_some_and(GiftResponseSummary::is_recipient_pending_offer_limit)
            {
                r.state = "held".into();
                r.message = "目标账号待处理报价已达 Steam 上限（已只读核实未创建报价）；请领取部分报价后点击“继续待处理项”续发".into();
                return Ok(());
            }
            if matches.is_empty()
                && !any_marker_hit
                && !truncated
                && r.gift_response
                    .as_ref()
                    .is_some_and(GiftResponseSummary::is_connect_before_send)
            {
                r.state = "held".into();
                r.message = "发送报价前建立连接失败（已只读核实未创建报价）；请点击“继续待处理项”续发".into();
                return Ok(());
            }
            if matches.len() != 1 {
                r.message = if any_marker_hit {
                    "发现同标记报价但字段不完整，保留待核对，绝不重新发送".into()
                } else {
                    "未找到唯一对应报价，只回查，不重新发送".into()
                };
                return Ok(());
            }
            let oid = matches[0]
                .get("tradeofferid")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let st = matches[0]
                .get("trade_offer_state")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            r.offer_id = Some(oid);
            r.gift_response = None;
            r.state = if st == 9 { "confirmation" } else { "offered" }.into();
        }

        let Some(offer_id) = r.offer_id.clone() else {
            return Ok(());
        };
        let data = query_econ_service(
            &r.steamid,
            "GetTradeOffer",
            &[("tradeofferid", &offer_id), ("language", "english")],
            &sess.cookies_header,
            &sess.proxy,
            &self.gate,
            self.api_origin(),
        )
        .await
        .map_err(|e| e.to_string())?;
        let offer = data
            .get("offer")
            .filter(|o| o.is_object())
            .ok_or_else(|| "报价详情不可用".to_string())?;
        if offer.get("tradeofferid").and_then(Value::as_str) != Some(offer_id.as_str())
            || !matches_gift_offer(offer, &r.assets, &target.partner)
        {
            return Err("报价目标或物品与本批不一致".into());
        }
        let offer_state = offer
            .get("trade_offer_state")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        r.offer_state = Some(offer_state);

        match offer_state {
            9 => {
                // Never replay 2FA `allow` for an offer whose confirmation was already attempted
                // (across timeout, `unknown` readback, or process restart); stay read-only until
                // Steam transitions out of state 9 or the operator confirms manually.
                if r.confirmation_attempted_id.as_deref() == Some(offer_id.as_str()) {
                    r.state = "unknown".into();
                    r.message = "该笔报价已尝试提交安全确认（Steam 仍为待确认），仅只读回查不再重复确认；如需处理请在 Steam 令牌确认后回查".into();
                } else {
                    r.state = "confirmation".into();
                    if batch_running {
                        match self
                            .approve_unique_confirmation(
                                batch_id,
                                GiftBatchKind::Gift,
                                &r.steamid,
                                MARKET_CONFIRMATION_TYPE_TRADE_OFFER,
                                &offer_id,
                                &mut r.confirmation_attempted_id,
                                sess,
                            )
                            .await?
                        {
                            ConfirmApprovalState::Approved => {
                                r.state = "offered".into();
                                r.message = "安全确认已提交，等待目标接受".into();
                            }
                            ConfirmApprovalState::Missing => {
                                r.message = "暂未在令牌列表找到本笔报价确认，等待回查".into();
                            }
                            ConfirmApprovalState::Deferred => {}
                            ConfirmApprovalState::Unknown(reason) => {
                                r.state = "unknown".into();
                                r.message = format!("报价安全确认结果待核对（不自动重复确认）：{reason}");
                            }
                        }
                    }
                }
            }
            2 => {
                r.state = "offered".into();
                r.message = "等待目标账号在 Steam 接受".into();
            }
            11 => {
                r.state = "escrow".into();
                r.message = "目标已接受，Steam 暂挂中".into();
            }
            3 => {
                let trade_id = offer
                    .get("tradeid")
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_u64().map(|n| n.to_string())))
                    .filter(|s| is_valid_numeric_id(s));
                let Some(tid) = trade_id else {
                    r.state = "settling".into();
                    r.message = "目标已接受，等待交割编号".into();
                    return Ok(());
                };
                let tr = query_econ_service(
                    &r.steamid,
                    "GetTradeStatus",
                    &[("tradeid", &tid)],
                    &sess.cookies_header,
                    &sess.proxy,
                    &self.gate,
                    self.api_origin(),
                )
                .await
                .map_err(|e| e.to_string())?;
                let trade = tr
                    .get("trades")
                    .and_then(Value::as_array)
                    .and_then(|arr| {
                        arr.iter()
                            .find(|t| t.get("tradeid").and_then(Value::as_str) == Some(tid.as_str()))
                    })
                    .ok_or_else(|| "交易交割状态尚未可用".to_string())?;
                let t_status = trade.get("status").and_then(Value::as_i64).unwrap_or(-1);
                r.trade_id = Some(tid);
                r.trade_status = Some(t_status);
                if t_status == 3 {
                    let delivered_prods: Vec<GiftProduct> = r
                        .assets
                        .iter()
                        .filter_map(|a| GiftProduct::parse(&a.product).ok())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    // Invalidate cached freshness for delivered products BEFORE marking `complete`
                    // (which releases the local hold), then merge per-product readback without
                    // clobbering newer concurrent refreshes.
                    self.invalidate_products_inventory_cache(&r.steamid, &delivered_prods);
                    r.state = "complete".into();
                    r.message = "赠送完成，Steam 已交割".into();
                    for p in GiftProduct::all() {
                        let req_ts = now_ms();
                        if let Ok(fresh) = read_gift_inventory(
                            &r.steamid,
                            &[p],
                            &sess.cookies_header,
                            &sess.proxy,
                            &self.gate,
                            self.comm_origin(),
                        )
                        .await
                        {
                            self.merge_product_inventory_at(&r.steamid, p, &fresh, req_ts);
                        }
                    }
                } else if t_status == 10 {
                    r.state = "escrow".into();
                    r.message = "Steam 暂挂中，尚未完成交割".into();
                } else if t_status >= 4 {
                    r.state = "failed".into();
                    r.message = "交易失败或发生回滚，请核对 Steam 记录".into();
                } else {
                    r.state = "settling".into();
                    r.message = "已接受，Steam 正在交割".into();
                }
            }
            4 | 5 | 6 | 7 | 8 | 10 => {
                r.state = "failed".into();
                r.message = "报价被取消、拒绝、过期或物品不可用".into();
            }
            _ => return Err("报价状态尚未可识别".into()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_identity_secret() -> String {
        // 20 bytes of 0x42 in standard base64
        "QkJCQkJCQkJCQkJCQkJCQkJCQkI=".to_string()
    }

    async fn spawn_mock_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
    where
        F: Fn(String, String) -> (u16, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first_line = raw.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("/").to_string();
                    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                    let (status, resp_body) = h(path, body);
                    let reason = match status {
                        200 => "OK",
                        406 => "Not Acceptable",
                        _ => "Error",
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (origin, handle)
    }

    #[tokio::test]
    async fn purchase_flow_handles_406_challenge_type12_confirm_and_fills_completely() {
        let dir = std::env::temp_dir().join(format!("a3-gift-buy-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000777".to_string();
        let buy_attempts = Arc::new(AtomicUsize::new(0));
        let confirmed = Arc::new(AtomicUsize::new(0));
        let bought = Arc::new(AtomicUsize::new(0));

        let ba = Arc::clone(&buy_attempts);
        let cf = Arc::clone(&confirmed);
        let bt = Arc::clone(&bought);
        let (origin, srv) = spawn_mock_server(move |path, body| {
            if path.starts_with("/ITwoFactorService/QueryTime") {
                return (
                    200,
                    json!({"response": {"server_time": chrono::Utc::now().timestamp()}}).to_string(),
                );
            }
            if path.starts_with("/market/userbillinginfo") {
                let bal = if bt.load(Ordering::SeqCst) > 0 { 1500 } else { 5000 };
                return (
                    200,
                    json!({
                        "require_billing_info": false,
                        "country_code": "CN",
                        "wallet_info": {
                            "wallet_currency": 23,
                            "wallet_balance_cents": bal,
                            "wallet_currency_increment": 1,
                            "wallet_market_minimum": 1
                        },
                        "tax_rate": {"tradefee_addtax": false, "tradefee_taxrate": 0}
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/orderbook") {
                return (
                    200,
                    json!({
                        "data": {
                            "success": true,
                            "data": {
                                "eCurrency": 23,
                                "amtMinSellOrder": 1750,
                                "cSellOrders": 20,
                                "rgCompactSellOrders": [1750, 10]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/mylistings/") {
                return (200, json!({"success": true, "buy_orders": []}).to_string());
            }
            if path.starts_with("/inventory/") {
                if bt.load(Ordering::SeqCst) > 0 {
                    return (
                        200,
                        json!({
                            "success": 1,
                            "total_inventory_count": 2,
                            "assets": [
                                {"appid": 440, "contextid": "2", "assetid": "9001", "classid": "c1", "instanceid": "0", "amount": "1"},
                                {"appid": 440, "contextid": "2", "assetid": "9002", "classid": "c1", "instanceid": "0", "amount": "1"}
                            ],
                            "descriptions": [
                                {"appid": 440, "classid": "c1", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": 0}
                            ]
                        })
                        .to_string(),
                    );
                }
                return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
            }
            if path.starts_with("/market/createbuyorder/") {
                let n = ba.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    assert!(body.contains("confirmation=0"));
                    return (
                        406,
                        json!({
                            "success": 22,
                            "need_confirmation": true,
                            "confirmation": {"confirmation_id": "555001"}
                        })
                        .to_string(),
                    );
                }
                assert!(body.contains("confirmation=555001"));
                bt.store(1, Ordering::SeqCst);
                return (200, json!({"success": 1, "buy_orderid": "888001"}).to_string());
            }
            if path.starts_with("/mobileconf/getlist") {
                if cf.load(Ordering::SeqCst) == 0 {
                    return (
                        200,
                        json!({
                            "success": true,
                            "conf": [{
                                "id": "777001",
                                "nonce": "9876543210001",
                                "type": 12,
                                "creator_id": "555001"
                            }]
                        })
                        .to_string(),
                    );
                }
                return (200, json!({"success": true, "conf": []}).to_string());
            }
            if path.starts_with("/mobileconf/ajaxop") {
                cf.fetch_add(1, Ordering::SeqCst);
                return (200, json!({"success": true}).to_string());
            }
            if path.starts_with("/market/getbuyorderstatus/") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "quantity": 2,
                        "quantity_remaining": 0,
                        "purchases": [
                            {"appid": 440, "contextid": "2", "assetid": "9001", "amount": 1},
                            {"appid": 440, "contextid": "2", "assetid": "9002", "amount": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "buyer1".into(),
                cookies_header: format!("sessionid=abc1234567890; steamLoginSecure={steamid}%7C%7Ctok123456789"),
                session_id: "abc1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 5000,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        let plan = svc
            .handle_preview_request(
                "client-1".into(),
                GiftBatchKind::Purchase,
                json!({"ids": [steamid], "product": "key", "reserves": {"23": "0"}}),
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan["rows"][0]["quantity"], 2);
        assert_eq!(plan["rows"][0]["totalFen"], 3500);

        let plan_id = plan["id"].as_str().unwrap().to_string();
        svc.submit("client-1", &plan_id, true, None).unwrap();

        // Step 1: queued -> 406 challenge -> confirmation
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "confirmation");
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 2: confirmation -> approve type=12 -> retry
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "retry");
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 3: retry -> createbuyorder with challenge -> order
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "order");
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 4: order -> getbuyorderstatus + wallet + inventory -> complete
        svc.tick().await;
        let view = svc.view(None);
        assert_eq!(view["batches"][0]["rows"][0]["state"], "complete");
        assert_eq!(view["batches"][0]["rows"][0]["purchased"], 2);
        assert_eq!(view["batches"][0]["rows"][0]["spentFen"], 3500);
        assert_eq!(confirmed.load(Ordering::SeqCst), 1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_flow_sends_one_way_offer_confirms_type2_and_completes() {
        let dir = std::env::temp_dir().join(format!("a3-gift-send-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000888".to_string();
        let target_partner = 123_456u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();
        let confirmed = Arc::new(AtomicUsize::new(0));
        let offer_stage = Arc::new(AtomicUsize::new(0));

        let cf = Arc::clone(&confirmed);
        let os = Arc::clone(&offer_stage);
        let ts_id = target_steamid.clone();
        let (origin, srv) = spawn_mock_server(move |path, body| {
            if path.starts_with("/ITwoFactorService/QueryTime") {
                return (
                    200,
                    json!({"response": {"server_time": chrono::Utc::now().timestamp()}}).to_string(),
                );
            }
            if path.starts_with("/inventory/") {
                if os.load(Ordering::SeqCst) >= 2 {
                    return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
                }
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 753, "contextid": "6", "assetid": "6001", "classid": "g1", "instanceid": "0", "amount": "5"}
                        ],
                        "descriptions": [
                            {"appid": 753, "classid": "g1", "instanceid": "0", "market_hash_name": "753-Sack of Gems", "tradable": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?") {
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "MainVault"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/tradeoffer/new/send") {
                assert!(body.contains("partner="));
                return (
                    200,
                    json!({"tradeofferid": "333001", "needs_mobile_confirmation": true}).to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            if path.starts_with("/IEconService/GetTradeOffer/") {
                let stage = os.load(Ordering::SeqCst);
                let state = if stage == 0 { 9 } else { 3 };
                return (
                    200,
                    json!({
                        "response": {
                            "offer": {
                                "tradeofferid": "333001",
                                "is_our_offer": true,
                                "accountid_other": target_partner,
                                "trade_offer_state": state,
                                "tradeid": "444001",
                                "items_to_receive": [],
                                "items_to_give": [{"appid": 753, "contextid": "6", "assetid": "6001", "amount": "3"}]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeStatus/") {
                os.store(2, Ordering::SeqCst);
                return (
                    200,
                    json!({"response": {"trades": [{"tradeid": "444001", "status": 3}]}}).to_string(),
                );
            }
            if path.starts_with("/mobileconf/getlist") {
                if cf.load(Ordering::SeqCst) == 0 {
                    return (
                        200,
                        json!({
                            "success": true,
                            "conf": [{
                                "id": "888002",
                                "nonce": "9876543210002",
                                "type": 2,
                                "creator_id": "333001"
                            }]
                        })
                        .to_string(),
                    );
                }
                return (200, json!({"success": true, "conf": []}).to_string());
            }
            if path.starts_with("/mobileconf/ajaxop") {
                cf.fetch_add(1, Ordering::SeqCst);
                os.store(1, Ordering::SeqCst);
                return (200, json!({"success": true}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "sender1".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        let plan = svc
            .handle_preview_request(
                "client-2".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "gems", "assetid": "6001", "amount": 3}]
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan["target"]["name"], "MainVault");
        assert_eq!(plan["rows"][0]["escrowDays"], 0);

        let plan_id = plan["id"].as_str().unwrap().to_string();
        svc.submit("client-2", &plan_id, true, None).unwrap();

        // Step 1: queued -> send -> confirmation
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "confirmation");
            assert!(g.batches[0].encrypted_target.is_some());
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 2: confirmation -> GetTradeOffer(9) -> approve type=2 -> offered
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "offered");
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 3: offered -> GetTradeOffer(3) -> GetTradeStatus(3) -> complete
        svc.tick().await;
        let view = svc.view(None);
        assert_eq!(view["batches"][0]["rows"][0]["state"], "complete");
        assert_eq!(confirmed.load(Ordering::SeqCst), 1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn restart_parks_sending_to_unknown_and_reconciles_without_replaying_send() {
        let dir = std::env::temp_dir().join(format!("a3-gift-recover-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000777".to_string();
        let target_partner = 654_321u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();
        let send_hits = Arc::new(AtomicUsize::new(0));
        let offer_present = Arc::new(AtomicUsize::new(0));
        let sh = Arc::clone(&send_hits);
        let op = Arc::clone(&offer_present);

        let ts_id = target_steamid.clone();
        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.starts_with("/tradeoffer/new/send") {
                sh.fetch_add(1, Ordering::SeqCst);
                return (500, json!({"error": "must not replay send"}).to_string());
            }
            if path.starts_with("/inventory/") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "7001", "classid": "k1", "instanceid": "0", "amount": "1"}
                        ],
                        "descriptions": [
                            {"appid": 440, "classid": "k1", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?") {
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "Vault2"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                if op.load(Ordering::SeqCst) == 0 {
                    return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
                }
                return (
                    200,
                    json!({
                        "response": {
                            "trade_offers_sent": [{
                                "tradeofferid": "999111",
                                "is_our_offer": true,
                                "accountid_other": target_partner,
                                "trade_offer_state": 2,
                                "time_created": chrono::Utc::now().timestamp(),
                                "message": "recover-marker-01",
                                "items_to_receive": [],
                                "items_to_give": [{"appid": 440, "contextid": "2", "assetid": "7001", "amount": "1"}]
                            }]
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffer/") {
                return (
                    200,
                    json!({
                        "response": {
                            "offer": {
                                "tradeofferid": "999111",
                                "is_our_offer": true,
                                "accountid_other": target_partner,
                                "trade_offer_state": 2,
                                "time_created": chrono::Utc::now().timestamp(),
                                "message": "recover-marker-01",
                                "items_to_receive": [],
                                "items_to_give": [{"appid": 440, "contextid": "2", "assetid": "7001", "amount": "1"}]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "sender2".into(),
                cookies_header: format!("sessionid=rec1234567890; steamLoginSecure={steamid}%7C%7Ctok555666777"),
                session_id: "rec1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 0,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 0,
        };

        // First instance: create and submit batch, then simulate mid-send crash (`state = "sending"`).
        let batch_id = {
            let svc1 = Arc::new(
                SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides.clone()),
            );
            let plan = svc1
                .handle_preview_request(
                    "client-r".into(),
                    GiftBatchKind::Gift,
                    json!({
                        "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                        "assets": [{"steamid": steamid, "product": "key", "assetid": "7001", "amount": 1}]
                    }),
                    None,
                )
                .await
                .unwrap();
            let pid = plan["id"].as_str().unwrap().to_string();
            svc1.submit("client-r", &pid, true, None).unwrap();
            let mut g = svc1.inner.lock().unwrap();
            g.batches[0].rows[0].state = "sending".into();
            g.batches[0].rows[0].sent_at = Some(now_ms());
            g.batches[0].rows[0].marker = Some("recover-marker-01".into());
            svc1.save_locked(&g).unwrap();
            offer_present.store(1, Ordering::SeqCst);
            g.batches[0].id.clone()
        };

        // Second instance (after restart): batch must be parked and `sending` must become `unknown`.
        let svc2 = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));
        {
            let g = svc2.inner.lock().unwrap();
            assert!(!g.batches[0].running);
            assert_eq!(g.batches[0].rows[0].state, "unknown");
        }
        // Ticking while parked must not send anything.
        svc2.tick().await;
        assert_eq!(send_hits.load(Ordering::SeqCst), 0);

        // Explicit resume reconciles read-only via GetTradeOffers without calling /tradeoffer/new/send.
        svc2.control(&batch_id, "resume", None).unwrap();
        svc2.tick().await;
        assert_eq!(send_hits.load(Ordering::SeqCst), 0);
        let view = svc2.view(None);
        assert_eq!(view["batches"][0]["rows"][0]["state"], "offered");
        assert_eq!(view["batches"][0]["rows"][0]["offerId"], "999111");

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn interrupted_continuation_retires_406_challenge_and_never_replays_createbuyorder() {
        let dir = std::env::temp_dir().join(format!("a3-gift-cont-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000666".to_string();
        let buy_hits = Arc::new(AtomicUsize::new(0));
        let bh = Arc::clone(&buy_hits);
        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.starts_with("/market/createbuyorder/") {
                bh.fetch_add(1, Ordering::SeqCst);
                return (500, json!({"error": "must not replay continuation"}).to_string());
            }
            if path.starts_with("/market/mylistings") {
                return (200, json!({"success": true, "buy_orders": []}).to_string());
            }
            if path.starts_with("/market/listings/") || path == "/market/" {
                return (
                    200,
                    r#"<script>var g_rgWalletInfo = {"wallet_currency": 23, "wallet_balance": 5000, "wallet_fee_percent": "0.05", "wallet_publisher_fee_percent_default": "0.10", "wallet_fee_minimum": "1", "wallet_currency_increment": "1"};</script>"#.into(),
                );
            }
            if path.starts_with("/inventory/") {
                return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "buyer_cont".into(),
                cookies_header: format!("sessionid=cont1234567890; steamLoginSecure={steamid}%7C%7Ctok777888999"),
                session_id: "cont1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 5000,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 0,
        };

        // Simulate `retry -> reserve_write_slot(sending, clear_purchase_response=true)` then crash.
        let batch_id = {
            let svc1 = Arc::new(
                SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides.clone()),
            );
            let mut g = svc1.inner.lock().unwrap();
            let bid = "batch-cont-1".to_string();
            g.batches.push(GiftBatch {
                id: bid.clone(),
                kind: GiftBatchKind::Purchase,
                at: now_ms(),
                running: true,
                approved: true,
                failed_accounts: Vec::new(),
                rows: vec![GiftBatchRow {
                    steamid: steamid.clone(),
                    label: "buyer_cont".into(),
                    state: "retry".into(),
                    due_at: 0,
                    message: String::new(),
                    last_error_at: None,
                    sent_at: Some(now_ms()),
                    previous_batch_id: None,
                    next_batch_id: None,
                    manual_completion: None,
                    product: Some("key".into()),
                    quantity: Some(1),
                    purchased: Some(0),
                    unit_fen: Some(1750),
                    total_fen: Some(1750),
                    spent_fen: None,
                    before: Some(5000),
                    after: None,
                    currency: Some(23),
                    increment: Some(1),
                    minimum: Some(1),
                    reserve: Some(0),
                    quantity_mode: Some("max_affordable".into()),
                    country: Some("CN".into()),
                    order_id: None,
                    order_closed_at: None,
                    challenge: Some("555009".into()),
                    purchase_response: Some(GiftResponseSummary {
                        status: 406,
                        format: "json".into(),
                        result: Some(22),
                        message: None,
                        order_id: None,
                        need_confirmation: true,
                        challenge_id: Some("555009".into()),
                    }),
                    inventory_before: Some(Vec::new()),
                    receipts: None,
                    history_pending: false,
                    assets: Vec::new(),
                    escrow_days: None,
                    marker: None,
                    offer_id: None,
                    offer_state: None,
                    trade_id: None,
                    trade_status: None,
                    gift_response: None,
                    confirmation_attempted_id: None,
                    inventory_verified_at: None,
                    target_verified_at: None,
                    resume_epoch: 0,
                }],
                totals: None,
                target: None,
                encrypted_target: None,
            });
            drop(g);
            assert!(svc1
                .reserve_write_slot(&bid, &steamid, GiftBatchKind::Purchase, &["retry"], "sending", false, true)
                .unwrap());
            bid
        };

        // Restart: `sending` becomes `unknown`, and retired 406 `purchase_response` must be None.
        let svc2 = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));
        {
            let g = svc2.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
            assert!(g.batches[0].rows[0].purchase_response.is_none());
        }
        // `resume` is rejected while an unknown purchase row is unresolved; ticking runs read-only
        // reconciliation and must NEVER re-enter `confirmation` or replay `createbuyorder`.
        assert!(svc2.control(&batch_id, "resume", None).is_err());
        svc2.tick().await;
        assert_eq!(buy_hits.load(Ordering::SeqCst), 0);
        let view = svc2.view(None);
        assert_eq!(view["batches"][0]["rows"][0]["state"], "unknown");

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupted_journal_is_preserved_on_stop_and_blocks_writes() {
        let dir = std::env::temp_dir().join(format!("a3-gift-corrupt-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join(GIFT_BATCHES_FILENAME);
        let original = "{corrupted-json-must-not-be-clobbered";
        std::fs::write(&file, original).unwrap();

        let svc = SteamGiftService::new(dir.clone(), true);
        let view = svc.view(None);
        assert!(view["journalError"].as_str().is_some_and(|s| s.contains("解析失败")));
        assert!(svc.control("any", "pause", None).is_err());
        svc.stop();

        // Original file bytes must remain untouched after stop().
        assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_ids_accepts_up_to_500_and_rejects_above() {
        let ids_250: Vec<String> = (0..250u64)
            .map(|i| (STEAM_ID64_BASE + 1_000_000 + i).to_string())
            .collect();
        assert_eq!(SteamGiftService::validate_ids(&ids_250).unwrap().len(), 250);
        let ids_500: Vec<String> = (0..500u64)
            .map(|i| (STEAM_ID64_BASE + 1_000_000 + i).to_string())
            .collect();
        assert_eq!(SteamGiftService::validate_ids(&ids_500).unwrap().len(), 500);
        let ids_501: Vec<String> = (0..501u64)
            .map(|i| (STEAM_ID64_BASE + 1_000_000 + i).to_string())
            .collect();
        assert!(SteamGiftService::validate_ids(&ids_501).is_err());
    }

    fn dummy_clash_node(idx: usize) -> ParsedClashNode {
        ParsedClashNode {
            id: format!("node-{idx:02}"),
            label: format!("Node-{idx:02}"),
            protocol: "ss".to_string(),
            fingerprint: format!("{idx:064x}"),
            supported: true,
            requires_insecure_tls: false,
            reason: None,
            raw_config: json!({
                "name": format!("Node-{idx:02}"),
                "type": "ss",
                "server": format!("10.0.0.{}", (idx % 200) + 1),
                "port": 10000 + idx as u16,
            }),
        }
    }

    #[tokio::test]
    async fn filter_valid_clash_nodes_binary_isolates_bad_node_and_keeps_all_valid() {
        let nodes: Vec<ParsedClashNode> = (0..64).map(dummy_clash_node).collect();
        let bad_fp = nodes[41].fingerprint.clone();
        let mut probes = 0usize;
        let (valid, rejected) = filter_valid_clash_nodes_binary(&nodes, 24, |slice| {
            probes += 1;
            let ok = !slice.iter().any(|n| n.fingerprint == bad_fp);
            async move { ok }
        })
        .await;
        assert_eq!(valid.len(), 63);
        assert_eq!(rejected, vec![bad_fp]);
        assert!(probes <= 15, "expected O(log N) probes, got {probes}");
    }

    #[tokio::test]
    async fn filter_valid_clash_nodes_binary_respects_probe_budget() {
        let nodes: Vec<ParsedClashNode> = (0..64).map(dummy_clash_node).collect();
        let mut probes = 0usize;
        let (valid, _rejected) = filter_valid_clash_nodes_binary(&nodes, 8, |_slice| {
            probes += 1;
            async { false }
        })
        .await;
        assert!(valid.is_empty());
        assert_eq!(probes, 8);
    }

    #[tokio::test]
    async fn idle_reclaim_clears_expired_shared_clash_and_skips_when_busy() {
        let dir = std::env::temp_dir().join(format!("a3-gift-reclaim-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let svc = SteamGiftService::new(dir.clone(), true);
        let t0 = 1_000_000i64;
        {
            let mut guard = svc.shared_clash.lock().await;
            *guard = Some(SharedClashPool {
                group_ids: vec!["g-primary".into(), "g-supp".into()],
                parsed_nodes: vec![],
                proxy_by_fp: HashMap::new(),
                rejected_fps: HashSet::new(),
                created_at_ms: t0,
                last_used_at_ms: t0,
            });
        }
        {
            let mut retiring = svc.retiring_clash_groups.lock().unwrap();
            retiring.push(("g-retiring".into(), t0 + SHARED_CLASH_RETIRE_GRACE_MS));
        }

        // Before grace/idle timeout: nothing reclaimed.
        assert!(svc.collect_reclaimable_clash_groups(t0 + 10_000).is_empty());
        // After grace timeout, only retiring group is collected; active pool stays.
        assert_eq!(
            svc.collect_reclaimable_clash_groups(t0 + SHARED_CLASH_RETIRE_GRACE_MS),
            vec!["g-retiring".to_string()]
        );
        assert!(svc.shared_clash.lock().await.is_some());

        // While a preview job is running, idle timeout must NOT reclaim the active pool.
        {
            let mut g = svc.inner.lock().unwrap();
            g.preview_jobs.insert(
                "p1".into(),
                PreviewJobState {
                    id: "p1".into(),
                    kind: GiftBatchKind::Purchase,
                    state: "running".into(),
                    completed: 0,
                    failed: 0,
                    retrying: 0,
                    retry_round: 0,
                    total: 1,
                    failed_accounts: vec![],
                    plan_id: None,
                    plan_view: None,
                    error: None,
                    expires_at: t0 + SHARED_CLASH_IDLE_RECLAIM_MS + 60_000,
                },
            );
        }
        assert!(svc
            .collect_reclaimable_clash_groups(t0 + SHARED_CLASH_IDLE_RECLAIM_MS + 1)
            .is_empty());
        assert!(svc.shared_clash.lock().await.is_some());

        // Once preview completes, idle timeout reclaims all active groups and clears shared_clash.
        {
            let mut g = svc.inner.lock().unwrap();
            g.preview_jobs.get_mut("p1").unwrap().state = "done".into();
        }
        assert_eq!(
            svc.collect_reclaimable_clash_groups(t0 + SHARED_CLASH_IDLE_RECLAIM_MS + 1),
            vec!["g-primary".to_string(), "g-supp".to_string()]
        );
        assert!(svc.shared_clash.lock().await.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn inventory_cache_persists_across_restart_and_preserves_rows_on_refresh_failure() {
        let dir = std::env::temp_dir().join(format!("a3-gift-inv-cache-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000888".to_string();
        let fail_mode = Arc::new(AtomicUsize::new(0));
        let fm = Arc::clone(&fail_mode);

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            let mode = fm.load(Ordering::SeqCst);
            if mode == 1 {
                return (500, "upstream down".into());
            }
            if path.contains("/440/2") {
                if mode == 2 {
                    return (500, "key endpoint down".into());
                }
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "10001", "classid": "k1", "instanceid": "0", "amount": "1"}
                        ],
                        "descriptions": [
                            {
                                "appid": 440,
                                "classid": "k1",
                                "instanceid": "0",
                                "market_hash_name": "Mann Co. Supply Crate Key",
                                "tradable": 1
                            }
                        ]
                    })
                    .to_string(),
                );
            }
            if path.contains("/753/6") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 753, "contextid": "6", "assetid": "20001", "classid": "g1", "instanceid": "0", "amount": "3"}
                        ],
                        "descriptions": [
                            {
                                "appid": 753,
                                "classid": "g1",
                                "instanceid": "0",
                                "market_hash_name": "753-Sack of Gems",
                                "tradable": 0,
                                "cache_expiration": "2026-12-11T08:00:00Z",
                                "owner_descriptions": [
                                    {"value": "Tradable After: 11 Dec @ 12:00am"}
                                ]
                            }
                        ]
                    })
                    .to_string(),
                );
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "cache-acct".into(),
                cookies_header: format!("sessionid=abc1234567890; steamLoginSecure={steamid}%7C%7Ctok"),
                session_id: "abc1234567890".into(),
                identity_secret: "MDEyMzQ1Njc4OTAxMjM0NTY3ODk=".into(),
                currency: 23,
                balance_fen: 5000,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin.clone(),
            accounts,
            fast_write_gap_ms: 10,
            fast_cancel_after_ms: 100,
        };

        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides.clone()));
        let _ = svc.start_refresh(vec![steamid.clone()], None).unwrap();

        // Wait for async refresh + persistence to complete.
        let cache_path = dir.join(GIFT_INVENTORY_CACHE_FILENAME);
        let mut ready = false;
        for _ in 0..80 {
            let v = svc.view(None);
            if v["refreshing"] == false && cache_path.exists() {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(ready, "expected refresh and cache persistence to complete");

        let expected_unlock = chrono::DateTime::parse_from_rfc3339("2026-12-11T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        let v1 = svc.view(None);
        assert!(v1["inventoryUpdatedAt"].as_i64().is_some_and(|t| t > 0));
        let inv1 = v1["inventory"].as_array().unwrap();
        assert_eq!(inv1.len(), 2);
        let gems1 = inv1.iter().find(|x| x["product"] == "gems").unwrap();
        assert_eq!(gems1["tradable"], false);
        assert_eq!(gems1["amount"], 3);
        assert_eq!(gems1["tradableAfterMs"], expected_unlock);

        // Restart into read-only service (enabled=false): persisted inventory must still be visible without refresh.
        let restarted_ro = SteamGiftService::new(dir.clone(), false);
        let v_ro = restarted_ro.view(None);
        assert!(v_ro["journalError"].is_null());
        assert_eq!(v_ro["inventory"].as_array().unwrap().len(), 2);
        let gems_ro = v_ro["inventory"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["product"] == "gems")
            .unwrap();
        assert_eq!(gems_ro["tradableAfterMs"], expected_unlock);

        // Trigger a failing refresh: previously cached rows MUST be preserved while error is recorded.
        fail_mode.store(1, Ordering::SeqCst);
        let _ = svc.start_refresh(vec![steamid.clone()], None).unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let v_fail = svc.view(None);
        assert_eq!(
            v_fail["inventory"].as_array().unwrap().len(),
            2,
            "failed refresh must not wipe previously cached inventory rows"
        );
        assert_eq!(v_fail["inventoryErrors"].as_array().unwrap().len(), 1);

        // Partial failure (Key fails, Gems succeeds): cached Key must be preserved!
        fail_mode.store(2, Ordering::SeqCst);
        let _ = svc.start_refresh(vec![steamid.clone()], None).unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let v_partial = svc.view(None);
        assert_eq!(v_partial["inventory"].as_array().unwrap().len(), 2);
        assert!(v_partial["inventory"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["product"] == "key"));

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupted_inventory_cache_degrades_gracefully_without_blocking_journal() {
        let dir = std::env::temp_dir().join(format!("a3-gift-corrupt-cache-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(GIFT_INVENTORY_CACHE_FILENAME), "{corrupted-json").unwrap();
        let svc = SteamGiftService::new(dir.clone(), true);
        let v = svc.view(None);
        assert!(
            v["journalError"].is_null(),
            "corrupted inventory cache must never block main gift journal"
        );
        assert_eq!(v["inventory"].as_array().unwrap().len(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unclaimed_offered_rows_never_starve_new_gift_batch_and_respect_passive_cap() {
        let dir = std::env::temp_dir().join(format!("a3-gift-nonblock-{}", Uuid::new_v4()));
        let target_partner = "12345678";
        let target_sid = (STEAM_ID64_BASE + 12345678).to_string();
        let sent_calls = Arc::new(AtomicUsize::new(0));
        let offered_poll_calls = Arc::new(AtomicUsize::new(0));
        let sent_calls_c = Arc::clone(&sent_calls);
        let offered_poll_calls_c = Arc::clone(&offered_poll_calls);

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            let sc = Arc::clone(&sent_calls_c);
            let op = Arc::clone(&offered_poll_calls_c);
            let tsid = target_sid.clone();
            if path.starts_with("/inventory/") {
                let asset_id = path.split('/').nth(2).unwrap_or("0");
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [{
                            "appid": 753, "contextid": "6", "assetid": asset_id,
                            "classid": "901", "instanceid": "0", "amount": "1"
                        }],
                        "descriptions": [{
                            "appid": 753, "classid": "901", "instanceid": "0",
                            "market_hash_name": "753-Sack of Gems", "tradable": 1
                        }]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?partner=") {
                return (
                    200,
                    format!(
                        r#"<html><script>var g_ulTradePartnerSteamID = '{tsid}'; var g_strTradePartnerPersonaName = "Vault"; var g_daysTheirEscrow = 0; var g_daysMyEscrow = 0;</script></html>"#
                    ),
                );
            }
            if path == "/tradeoffer/new/send" {
                let n = sc.fetch_add(1, Ordering::SeqCst) + 1;
                return (
                    200,
                    json!({"tradeofferid": format!("9900{n}"), "needs_mobile_confirmation": false})
                        .to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffer/v1/") {
                op.fetch_add(1, Ordering::SeqCst);
                let oid = path
                    .split("tradeofferid=")
                    .nth(1)
                    .and_then(|s| s.split('&').next())
                    .unwrap_or("0");
                return (
                    200,
                    json!({
                        "response": {
                            "offer": {
                                "tradeofferid": oid,
                                "accountid_other": 12345678,
                                "is_our_offer": true,
                                "trade_offer_state": 2,
                                "items_to_give": [{"appid": 753, "contextid": "6", "assetid": oid, "amount": "1"}],
                                "items_to_receive": []
                            }
                        }
                    })
                    .to_string(),
                );
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        let mut old_rows = Vec::new();
        for i in 0..20usize {
            let sid = format!("7656119810000{:04}", i);
            accounts.insert(
                sid.clone(),
                GiftTestFixtureAccount {
                    steamid: sid.clone(),
                    label: format!("old-{i}"),
                    cookies_header: format!("sessionid=abc1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                    session_id: "abc1234567890".into(),
                    identity_secret: test_identity_secret(),
                    currency: 23,
                    balance_fen: 100,
                },
            );
            old_rows.push(GiftBatchRow {
                steamid: sid.clone(),
                label: format!("old-{i}"),
                state: "offered".into(),
                due_at: 0,
                message: "等待目标接受".into(),
                sent_at: Some(now_ms().saturating_sub(600_000)),
                last_error_at: None,
                manual_completion: None,
                previous_batch_id: None,
                next_batch_id: None,
                product: None,
                quantity: None,
                purchased: None,
                unit_fen: None,
                total_fen: None,
                spent_fen: None,
                before: None,
                after: None,
                currency: None,
                increment: None,
                minimum: None,
                reserve: None,
                quantity_mode: None,
                country: None,
                order_id: None,
                order_closed_at: None,
                challenge: None,
                purchase_response: None,
                inventory_before: None,
                receipts: None,
                history_pending: false,
                assets: vec![GiftOfferAsset {
                    product: "gems".into(),
                    appid: 753,
                    contextid: "6".into(),
                    assetid: format!("8800{i}"),
                    amount: 1,
                    name: "一袋宝石".into(),
                    inventory_amount: 1,
                }],
                escrow_days: Some(0),
                marker: Some(format!("old-{i}")),
                offer_id: Some(format!("8800{i}")),
                offer_state: Some(2),
                trade_id: None,
                trade_status: None,
                gift_response: None,
                confirmation_attempted_id: None,
                inventory_verified_at: None,
                target_verified_at: None,
                resume_epoch: 0,
            });
        }
        let mut new_rows = Vec::new();
        for i in 0..4usize {
            let sid = format!("7656119820000{:04}", i);
            accounts.insert(
                sid.clone(),
                GiftTestFixtureAccount {
                    steamid: sid.clone(),
                    label: format!("new-{i}"),
                    cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                    session_id: "xyz1234567890".into(),
                    identity_secret: test_identity_secret(),
                    currency: 23,
                    balance_fen: 100,
                },
            );
            new_rows.push(GiftBatchRow {
                steamid: sid.clone(),
                label: format!("new-{i}"),
                state: "queued".into(),
                due_at: 0,
                message: String::new(),
                sent_at: None,
                last_error_at: None,
                manual_completion: None,
                previous_batch_id: None,
                next_batch_id: None,
                product: None,
                quantity: None,
                purchased: None,
                unit_fen: None,
                total_fen: None,
                spent_fen: None,
                before: None,
                after: None,
                currency: None,
                increment: None,
                minimum: None,
                reserve: None,
                quantity_mode: None,
                country: None,
                order_id: None,
                order_closed_at: None,
                challenge: None,
                purchase_response: None,
                inventory_before: None,
                receipts: None,
                history_pending: false,
                assets: vec![GiftOfferAsset {
                    product: "gems".into(),
                    appid: 753,
                    contextid: "6".into(),
                    assetid: sid.clone(),
                    amount: 1,
                    name: "一袋宝石".into(),
                    inventory_amount: 1,
                }],
                escrow_days: Some(0),
                marker: Some(format!("new-{i}")),
                offer_id: None,
                offer_state: None,
                trade_id: None,
                trade_status: None,
                gift_response: None,
                confirmation_attempted_id: None,
                inventory_verified_at: None,
                target_verified_at: None,
                resume_epoch: 0,
            });
        }

        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );
        let enc_target = dpapi_protect_json(&ParsedTradeLink {
            partner: target_partner.into(),
            steamid: (STEAM_ID64_BASE + 12345678).to_string(),
            token: "AbCdEf12".into(),
        })
        .unwrap();
        let pub_target = GiftTargetIdentity {
            steamid: (STEAM_ID64_BASE + 12345678).to_string(),
            name: "Vault".into(),
            escrow_days: 0,
        };
        {
            let mut g = svc.inner.lock().unwrap();
            g.batches.push(GiftBatch {
                id: "old-batch".into(),
                kind: GiftBatchKind::Gift,
                at: now_ms() - 600_000,
                running: true,
                approved: true,
                failed_accounts: Vec::new(),
                rows: old_rows,
                totals: None,
                target: Some(pub_target.clone()),
                encrypted_target: Some(enc_target.clone()),
            });
            g.batches.push(GiftBatch {
                id: "new-batch".into(),
                kind: GiftBatchKind::Gift,
                at: now_ms(),
                running: true,
                approved: true,
                failed_accounts: Vec::new(),
                rows: new_rows,
                totals: None,
                target: Some(pub_target),
                encrypted_target: Some(enc_target),
            });
        }

        svc.tick().await;
        assert_eq!(
            sent_calls.load(Ordering::SeqCst),
            4,
            "all 4 queued rows in new batch must dispatch immediately despite 20 due offered rows"
        );
        assert!(
            offered_poll_calls.load(Ordering::SeqCst) <= MAX_GIFT_PASSIVE_CONCURRENCY,
            "passive offered tracking must never exceed MAX_GIFT_PASSIVE_CONCURRENCY"
        );
        let v = svc.view(None);
        assert_eq!(v["batches"][1]["pendingDispatchCount"], 0);
        assert_eq!(v["batches"][1]["awaitingClaimCount"], 4);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn offered_poll_backoff_grows_with_age_and_median_recovers_legacy_cache() {
        let now = 1_796_635_000_000i64;
        assert_eq!(next_gift_offered_poll_delay_ms(Some(now - 60_000), now), 60_000);
        assert_eq!(
            next_gift_offered_poll_delay_ms(Some(now - 10 * 60_000), now),
            180_000
        );
        assert_eq!(
            next_gift_offered_poll_delay_ms(Some(now - 2 * 3_600_000), now),
            600_000
        );
        assert_eq!(
            next_gift_offered_poll_delay_ms(Some(now - 8 * 3_600_000), now),
            1_800_000
        );
        // Legacy cache with 196 bulk rows at T1 and 3 background settling rows at T2 recovers T1.
        let mut legacy_accounts = serde_json::Map::new();
        for i in 0..7usize {
            let sid = format!("7656119830000{:04}", i);
            let at = if i < 6 { 1_796_600_000_000i64 } else { 1_796_635_000_000i64 };
            legacy_accounts.insert(
                sid,
                json!({ "rows": [], "at": at }),
            );
        }
        let dir = std::env::temp_dir().join(format!("a3-gift-legacy-cache-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(GIFT_INVENTORY_CACHE_FILENAME),
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "updatedAt": 1_796_635_000_000i64,
                "accounts": legacy_accounts
            }))
            .unwrap(),
        )
        .unwrap();
        let svc = SteamGiftService::new(dir.clone(), true);
        let v = svc.view(None);
        assert_eq!(v["inventoryUpdatedAt"], 1_796_600_000_000i64);

        // Background single-product merge must never bump global `inventoryUpdatedAt`.
        svc.merge_product_inventory("76561198300000000", GiftProduct::Gems, &[]);
        let v_after_merge = svc.view(None);
        assert_eq!(v_after_merge["inventoryUpdatedAt"], 1_796_600_000_000i64);
        let _ = std::fs::remove_dir_all(&dir);

        // New-format cache with explicit `lastFullRefreshAt: 0` (only background merges) must NOT
        // fabricate a full-refresh timestamp on restart.
        let dir2 = std::env::temp_dir().join(format!("a3-gift-newzero-cache-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir2).unwrap();
        std::fs::write(
            dir2.join(GIFT_INVENTORY_CACHE_FILENAME),
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "updatedAt": 0,
                "lastFullRefreshAt": 0,
                "accounts": legacy_accounts
            }))
            .unwrap(),
        )
        .unwrap();
        let svc2 = SteamGiftService::new(dir2.clone(), true);
        let v2 = svc2.view(None);
        assert!(v2["inventoryUpdatedAt"].is_null());
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[tokio::test]
    async fn recipient_pending_limit_turns_unknown_into_held_only_after_empty_readback() {
        let dir = std::env::temp_dir().join(format!("a3-gift-reclimit-{}", Uuid::new_v4()));
        let sid = "76561198399990001".to_string();
        let target_partner = "12345678";
        let target_sid = (STEAM_ID64_BASE + 12345678).to_string();
        let (origin, srv) = spawn_mock_server(move |path, _body| {
            let tsid = target_sid.clone();
            if path.starts_with("/inventory/") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [{
                            "appid": 753, "contextid": "6", "assetid": "7001",
                            "classid": "901", "instanceid": "0", "amount": "1"
                        }],
                        "descriptions": [{
                            "appid": 753, "classid": "901", "instanceid": "0",
                            "market_hash_name": "753-Sack of Gems", "tradable": 1
                        }]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?partner=") {
                return (
                    200,
                    format!(
                        r#"<html><script>var g_ulTradePartnerSteamID = '{tsid}'; var g_strTradePartnerPersonaName = "Vault"; var g_daysTheirEscrow = 0; var g_daysMyEscrow = 0;</script></html>"#
                    ),
                );
            }
            if path == "/tradeoffer/new/send" {
                return (
                    500,
                    json!({"strError": "There was an error sending your trade offer. The recipient has too many pending trade offers."})
                        .to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/v1/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            sid.clone(),
            GiftTestFixtureAccount {
                steamid: sid.clone(),
                label: "sender-limit".into(),
                cookies_header: format!("sessionid=lim1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                session_id: "lim1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );
        let plan = svc
            .handle_preview_request(
                "client-lim".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": sid, "product": "gems", "assetid": "7001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let pid = plan["id"].as_str().unwrap().to_string();
        let sub = svc.submit("client-lim", &pid, true, None).unwrap();
        let bid = sub["submittedBatchId"].as_str().unwrap().to_string();

        // Step 1: send hits explicit recipient pending limit -> parks safely in `unknown` (never blind replay).
        svc.tick().await;
        let orig_marker = {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
            g.batches[0].rows[0].due_at = 0;
            g.batches[0].rows[0].marker.clone()
        };
        // Step 2: full non-truncated GetTradeOffers readback proves 0 matching offers -> transitions to `held`.
        svc.tick().await;
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "held");
            assert!(g.batches[0].rows[0].message.contains("Steam 上限"));
        }
        // Step 3: user clicks "继续待处理项" (`resume`) -> returns to `queued` with a fresh marker.
        svc.control(&bid, "resume", None).unwrap();
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "queued");
            assert_ne!(g.batches[0].rows[0].marker, orig_marker);
            assert!(g.batches[0].rows[0].gift_response.is_none());
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_connect_before_send_reconciles_to_held_while_timeout_stays_unknown() {
        let dir = std::env::temp_dir().join(format!("a3-gift-connect-held-{}", Uuid::new_v4()));
        let sid = "76561198399990009".to_string();
        let target_partner = "12345678";
        let target_sid = (STEAM_ID64_BASE + 12345678).to_string();
        let tsid = target_sid.clone();
        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.starts_with("/inventory/") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [{"appid": 753, "contextid": "6", "assetid": "7009", "classid": "901", "instanceid": "0", "amount": "3"}],
                        "descriptions": [{
                            "appid": 753, "classid": "901", "instanceid": "0",
                            "market_hash_name": "753-Sack of Gems", "tradable": 1
                        }]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?partner=") {
                return (
                    200,
                    format!(
                        r#"<html><script>var g_ulTradePartnerSteamID = '{tsid}'; var g_strTradePartnerPersonaName = "Vault"; var g_daysTheirEscrow = 0; var g_daysMyEscrow = 0;</script></html>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/v1/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            sid.clone(),
            GiftTestFixtureAccount {
                steamid: sid.clone(),
                label: "sender-conn".into(),
                cookies_header: format!("sessionid=con1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                session_id: "con1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );
        let plan = svc
            .handle_preview_request(
                "client-conn".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": sid, "product": "gems", "assetid": "7009", "amount": 3}]
                }),
                None,
            )
            .await
            .unwrap();
        let pid = plan["id"].as_str().unwrap().to_string();
        let sub = svc.submit("client-conn", &pid, true, None).unwrap();
        let bid = sub["submittedBatchId"].as_str().unwrap().to_string();

        // Case A: timeout MUST remain strictly `unknown` even after full empty GetTradeOffers readback.
        {
            let mut g = svc.inner.lock().unwrap();
            let row = &mut g.batches[0].rows[0];
            row.state = "unknown".into();
            row.sent_at = Some(now_ms());
            row.due_at = 0;
            row.gift_response = Some(GiftResponseSummary {
                status: 0,
                format: "network".into(),
                result: None,
                message: Some("Steam 社区网络传输失败: http_request_timeout".into()),
                order_id: None,
                need_confirmation: false,
                challenge_id: None,
            });
        }
        svc.tick().await;
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown", "timeout must stay fail-closed unknown");
        }

        // Case B: pre-send connect error (`http_connect_error`) + full non-truncated empty GetTradeOffers
        // readback safely transitions to `held`, allowing explicit `resume` with a fresh marker.
        let orig_marker = {
            let mut g = svc.inner.lock().unwrap();
            let row = &mut g.batches[0].rows[0];
            row.due_at = 0;
            row.gift_response = Some(GiftResponseSummary {
                status: 0,
                format: "network".into(),
                result: None,
                message: Some("Steam 社区网络传输失败: http_connect_error".into()),
                order_id: None,
                need_confirmation: false,
                challenge_id: None,
            });
            row.marker.clone()
        };
        svc.tick().await;
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "held");
            assert!(g.batches[0].rows[0].message.contains("建立连接失败"));
        }
        svc.control(&bid, "resume", None).unwrap();
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "queued");
            assert_ne!(g.batches[0].rows[0].marker, orig_marker);
            assert!(g.batches[0].rows[0].gift_response.is_none());
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn confirmation_attempt_is_never_replayed_on_unknown_or_restart_and_marker_hit_blocks_held() {
        let dir = std::env::temp_dir().join(format!("a3-gift-no-replay-2fa-{}", Uuid::new_v4()));
        let sid = "76561198399990002".to_string();
        let target_partner = "12345678";
        let target_sid = (STEAM_ID64_BASE + 12345678).to_string();
        let allow_calls = Arc::new(AtomicUsize::new(0));
        let allow_calls_c = Arc::clone(&allow_calls);
        let marker_for_srv = Arc::new(Mutex::new(String::new()));
        let marker_for_srv_c = Arc::clone(&marker_for_srv);

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            let ac = Arc::clone(&allow_calls_c);
            let mlock = Arc::clone(&marker_for_srv_c);
            let tsid = target_sid.clone();
            if path.starts_with("/inventory/") {
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [{
                            "appid": 753, "contextid": "6", "assetid": "7002",
                            "classid": "901", "instanceid": "0", "amount": "1"
                        }],
                        "descriptions": [{
                            "appid": 753, "classid": "901", "instanceid": "0",
                            "market_hash_name": "753-Sack of Gems", "tradable": 1
                        }]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?partner=") {
                return (
                    200,
                    format!(
                        r#"<html><script>var g_ulTradePartnerSteamID = '{tsid}'; var g_strTradePartnerPersonaName = "Vault"; var g_daysTheirEscrow = 0; var g_daysMyEscrow = 0;</script></html>"#
                    ),
                );
            }
            if path == "/tradeoffer/new/send" {
                return (
                    200,
                    json!({"tradeofferid": "555001", "needs_mobile_confirmation": true}).to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffer/v1/") {
                return (
                    200,
                    json!({
                        "response": {
                            "offer": {
                                "tradeofferid": "555001",
                                "accountid_other": 12345678,
                                "is_our_offer": true,
                                "trade_offer_state": 9,
                                "items_to_give": [{"appid": 753, "contextid": "6", "assetid": "7002", "amount": "1"}],
                                "items_to_receive": []
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/v1/") {
                let mk = mlock.lock().unwrap().clone();
                // Incomplete offer record containing the same marker (missing time_created & items_to_give).
                return (
                    200,
                    json!({
                        "response": {
                            "trade_offers_sent": [{
                                "tradeofferid": "555099",
                                "message": mk,
                                "trade_offer_state": 9
                            }]
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/ITwoFactorService/QueryTime/v1/") {
                return (200, json!({"response": {"server_time": chrono::Utc::now().timestamp().to_string()}}).to_string());
            }
            if path.starts_with("/mobileconf/getlist") {
                return (
                    200,
                    json!({
                        "success": true,
                        "conf": [{
                            "id": "999001",
                            "nonce": "9876543210009",
                            "type": 2,
                            "creator_id": "555001"
                        }]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/mobileconf/ajaxop") {
                ac.fetch_add(1, Ordering::SeqCst);
                // Ambiguous 500 response after bytes were sent -> must become `unknown` and never replay.
                return (500, "internal error".into());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            sid.clone(),
            GiftTestFixtureAccount {
                steamid: sid.clone(),
                label: "sender-2fa".into(),
                cookies_header: format!("sessionid=two1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                session_id: "two1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin.clone(),
                accounts: accounts.clone(),
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );
        let plan = svc
            .handle_preview_request(
                "client-2fa".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": sid, "product": "gems", "assetid": "7002", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let pid = plan["id"].as_str().unwrap().to_string();
        let sub = svc.submit("client-2fa", &pid, true, None).unwrap();
        let bid = sub["submittedBatchId"].as_str().unwrap().to_string();

        // Step 1: send -> confirmation
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "confirmation");
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 2: confirmation calls allow once -> 500 -> unknown with persisted confirmation_attempted_id.
        svc.tick().await;
        assert_eq!(allow_calls.load(Ordering::SeqCst), 1);
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
            assert_eq!(
                g.batches[0].rows[0].confirmation_attempted_id.as_deref(),
                Some("555001")
            );
            g.batches[0].rows[0].due_at = 0;
        }
        // Step 3: follow-up readback sees state 9 again -> MUST stay `unknown` and NEVER call allow a 2nd time.
        svc.tick().await;
        assert_eq!(allow_calls.load(Ordering::SeqCst), 1);
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
        }

        // Step 4: restart with interrupted `confirmation` + persisted `confirmation_attempted_id` -> parks in `unknown` and never replays allow on resume.
        {
            let mut g = svc.inner.lock().unwrap();
            g.batches[0].rows[0].state = "confirmation".into();
            svc.save_locked(&g).unwrap();
        }
        let restarted = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin.clone(),
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );
        {
            let g = restarted.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
        }
        restarted.control(&bid, "resume", None).unwrap();
        restarted.tick().await;
        assert_eq!(allow_calls.load(Ordering::SeqCst), 1);

        // Step 5: an `unknown` row that ALREADY has a verified `offer_id` must bypass GetTradeOffers
        // and never transition to `held` or requeue via `resume`, even if a stale `gift_response` exists.
        {
            let mut g = restarted.inner.lock().unwrap();
            g.batches[0].rows[0].offer_id = Some("555001".into());
            g.batches[0].rows[0].state = "unknown".into();
            g.batches[0].rows[0].due_at = 0;
            g.batches[0].rows[0].gift_response = Some(GiftResponseSummary {
                status: 500,
                format: "json".into(),
                result: None,
                message: Some("The recipient has too many pending trade offers.".into()),
                order_id: None,
                need_confirmation: false,
                challenge_id: None,
            });
        }
        restarted.tick().await;
        {
            let mut g = restarted.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
            // Even if manually forced to `held` with an existing `offer_id`, `resume` must NOT requeue.
            g.batches[0].rows[0].state = "held".into();
        }
        restarted.control(&bid, "resume", None).unwrap();
        {
            let g = restarted.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "unknown");
        }

        // Step 6: legacy journal without `confirmationTracking` parks both `confirmation` and
        // `unknown` (with offer_id/challenge) rows safely with `confirmation_attempted_id`.
        for legacy_state in ["confirmation", "unknown"] {
            {
                let raw = std::fs::read_to_string(dir.join(GIFT_BATCHES_FILENAME)).unwrap();
                let mut doc: Value = serde_json::from_str(&raw).unwrap();
                doc.as_object_mut().unwrap().remove("confirmationTracking");
                doc["batches"][0]["rows"][0]["state"] = json!(legacy_state);
                doc["batches"][0]["rows"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("confirmationAttemptedId");
                std::fs::write(
                    dir.join(GIFT_BATCHES_FILENAME),
                    serde_json::to_vec_pretty(&doc).unwrap(),
                )
                .unwrap();
            }
            let legacy_restarted = Arc::new(
                SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                    community_origin: origin.clone(),
                    steam_api_origin: origin.clone(),
                    accounts: restarted
                        .test_overrides
                        .as_ref()
                        .unwrap()
                        .accounts
                        .clone(),
                    fast_write_gap_ms: 0,
                    fast_cancel_after_ms: 0,
                }),
            );
            {
                let g = legacy_restarted.inner.lock().unwrap();
                assert_eq!(g.batches[0].rows[0].state, "unknown");
                assert_eq!(
                    g.batches[0].rows[0].confirmation_attempted_id.as_deref(),
                    Some("555001")
                );
            }
            legacy_restarted.control(&bid, "resume", None).unwrap();
            legacy_restarted.tick().await;
            assert_eq!(allow_calls.load(Ordering::SeqCst), 1);
        }
        let legacy_restarted = restarted;

        // Step 7: incomplete marker hit in GetTradeOffers MUST keep `unknown` even with recipient limit response.
        {
            let mut g = legacy_restarted.inner.lock().unwrap();
            let mk = g.batches[0].rows[0].marker.clone().unwrap();
            *marker_for_srv.lock().unwrap() = mk;
            g.batches[0].rows[0].offer_id = None;
            g.batches[0].rows[0].state = "unknown".into();
            g.batches[0].rows[0].due_at = 0;
            g.batches[0].rows[0].gift_response = Some(GiftResponseSummary {
                status: 500,
                format: "json".into(),
                result: None,
                message: Some("The recipient has too many pending trade offers.".into()),
                order_id: None,
                need_confirmation: false,
                challenge_id: None,
            });
        }
        legacy_restarted.tick().await;
        {
            let g = legacy_restarted.inner.lock().unwrap();
            assert_eq!(
                g.batches[0].rows[0].state, "unknown",
                "incomplete marker hit must block unknown->held transition"
            );
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn only_steam_ids_blocks_resume_and_skips_excluded_rows_in_tick() {
        let dir = std::env::temp_dir().join(format!("gift_scope_fc_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        let allowed_sid = "76561198000000301";
        let excluded_sid = "76561198000000302";

        let make_row = |sid: &str, state: &str| GiftBatchRow {
            steamid: sid.to_string(),
            label: format!("acc-{sid}"),
            state: state.to_string(),
            due_at: 0,
            message: String::new(),
            sent_at: None,
            last_error_at: None,
            manual_completion: None,
            previous_batch_id: None,
            next_batch_id: None,
            product: None,
            quantity: None,
            purchased: None,
            unit_fen: None,
            total_fen: None,
            spent_fen: None,
            before: None,
            after: None,
            currency: None,
            increment: None,
            minimum: None,
            reserve: None,
            quantity_mode: None,
            country: None,
            order_id: None,
            order_closed_at: None,
            challenge: None,
            purchase_response: None,
            inventory_before: None,
            receipts: None,
            history_pending: false,
            assets: Vec::new(),
            escrow_days: None,
            marker: None,
            offer_id: None,
            offer_state: None,
            trade_id: None,
            trade_status: None,
            gift_response: None,
            confirmation_attempted_id: None,
            inventory_verified_at: None,
            target_verified_at: None,
            resume_epoch: 0,
        };

        let persisted = PersistedGiftState {
            version: 1,
            confirmation_tracking: true,
            next_write: NextWriteClocks::default(),
            batches: vec![
                GiftBatch {
                    id: "batch-mixed".into(),
                    kind: GiftBatchKind::Gift,
                    at: 1000,
                    running: false,
                    approved: true,
                    failed_accounts: Vec::new(),
                    rows: vec![
                        make_row(allowed_sid, "queued"),
                        make_row(excluded_sid, "queued"),
                    ],
                    totals: None,
                    target: None,
                    encrypted_target: None,
                },
                GiftBatch {
                    id: "batch-allowed-only".into(),
                    kind: GiftBatchKind::Purchase,
                    at: 1001,
                    running: false,
                    approved: true,
                    failed_accounts: Vec::new(),
                    rows: vec![make_row(allowed_sid, "held")],
                    totals: None,
                    target: None,
                    encrypted_target: None,
                },
            ],
        };
        std::fs::write(
            dir.join(GIFT_BATCHES_FILENAME),
            serde_json::to_string_pretty(&persisted).unwrap(),
        )
        .unwrap();

        let mut scope = BTreeSet::new();
        scope.insert(format!("m-{allowed_sid}"));
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_only_steam_ids(Some(scope)),
        );

        // Resuming a persisted batch containing an excluded account MUST fail closed
        let err = svc.control("batch-mixed", "resume", None).unwrap_err();
        assert!(
            err.contains("refusing to resume batch containing accounts outside --only-steam-ids allowlist"),
            "unexpected err: {err}"
        );
        {
            let g = svc.inner.lock().unwrap();
            assert!(!g.batches[0].running, "excluded batch must remain paused");
        }

        // Resuming a batch whose rows are all inside allowlist succeeds
        svc.control("batch-allowed-only", "resume", None).unwrap();
        {
            let g = svc.inner.lock().unwrap();
            assert!(g.batches[1].running);
            assert_eq!(g.batches[1].rows[0].state, "queued");
        }

        // Even if an excluded row is marked running in-memory, tick() MUST skip it (due_at stays 0)
        {
            let mut g = svc.inner.lock().unwrap();
            g.batches[0].running = true;
            g.batches[0].rows[0].state = "complete".into(); // only excluded row is queued
            g.batches[1].running = false; // don't run batch-allowed-only during this tick
        }
        svc.tick().await;
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(
                g.batches[0].rows[1].due_at, 0,
                "excluded row must never be picked/scheduled by tick()"
            );
            assert!(
                !g.inflight.contains_key(excluded_sid),
                "excluded account must never enter inflight"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn steam_gift_enforces_account_block_unresolved_intent_cancelling_guard_and_save_fail_closed() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-gift-p1-7-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sid_blocked = "76561198000077001";
        let sid_intent = "76561198000077002";
        let sid_cancelling = "76561198000077003";

        // Seed account_block for sid_blocked in loopback account ledger.
        let prof_blocked = format!("m-{sid_blocked}");
        let db_blocked = account_ledger_path_for_mode(&dir, &prof_blocked, true).unwrap();
        std::fs::create_dir_all(db_blocked.parent().unwrap()).unwrap();
        a3_ledger::initialize(&db_blocked).unwrap();
        a3_ledger::set_account_block(
            &db_blocked,
            &a3_ledger::AccountBlock {
                profile: prof_blocked.clone(),
                reason_code: "UNRESOLVED_WRITE_INTENT".into(),
                message: "market block active".into(),
                diagnostic: json!({}),
                blocked_at_ms: now_ms(),
            },
        )
        .unwrap();

        // Seed unresolved in-flight steam_gift_send write_intent for sid_intent.
        let prof_intent = format!("m-{sid_intent}");
        let db_intent = account_ledger_path_for_mode(&dir, &prof_intent, true).unwrap();
        std::fs::create_dir_all(db_intent.parent().unwrap()).unwrap();
        a3_ledger::initialize(&db_intent).unwrap();
        a3_ledger::begin_write_intent(
            &db_intent,
            &prof_intent,
            "steam_gift_send",
            "gift-77002",
            "gift_attempt:77002",
            "h-77002",
            now_ms(),
        )
        .unwrap();

        let create_hits = Arc::new(AtomicUsize::new(0));
        let cancel_hits = Arc::new(AtomicUsize::new(0));
        let create_srv = Arc::clone(&create_hits);
        let cancel_srv = Arc::clone(&cancel_hits);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let create_req = Arc::clone(&create_srv);
                let cancel_req = Arc::clone(&cancel_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.contains("/market/createbuyorder") {
                        create_req.fetch_add(1, Ordering::SeqCst);
                        r#"{"success":1,"buy_orderid":"999"}"#.to_string()
                    } else if path.contains("/market/cancelbuyorder") {
                        cancel_req.fetch_add(1, Ordering::SeqCst);
                        r#"{"success":1}"#.to_string()
                    } else if path.contains("/market/getbuyorderstatus") {
                        r#"{"success":1,"active":1,"purchased":0,"quantity":"1","quantity_remaining":"1","purchases":[]}"#.to_string()
                    } else if path.contains("/market/mylistings") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 0,
                            "listings": [],
                            "buy_orders": [{
                                "buy_orderid": "555003",
                                "appid": 440,
                                "hash_name": "Mann Co. Supply Crate Key",
                                "quantity": "1",
                                "quantity_remaining": "1",
                                "price": "1500"
                            }]
                        })
                        .to_string()
                    } else {
                        r#"{"success":1}"#.to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut accounts = HashMap::new();
        for sid in [sid_blocked, sid_intent, sid_cancelling] {
            accounts.insert(
                sid.to_string(),
                GiftTestFixtureAccount {
                    steamid: sid.to_string(),
                    label: sid.to_string(),
                    cookies_header: format!("sessionid=abc1234567890; steamLoginSecure={sid}%7C%7Cfixtok"),
                    session_id: "abc1234567890".into(),
                    identity_secret: "AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                    currency: 23,
                    balance_fen: 5000,
                },
            );
        }
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 1,
        };
        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));

        let make_purchase_row = |sid: &str, state: &str, order_id: Option<&str>| GiftBatchRow {
            steamid: sid.to_string(),
            label: sid.to_string(),
            state: state.to_string(),
            due_at: 0,
            message: String::new(),
            sent_at: Some(now_ms() - 600_000),
            last_error_at: None,
            manual_completion: None,
            previous_batch_id: None,
            next_batch_id: None,
            product: Some("key".into()),
            quantity: Some(1),
            purchased: Some(0),
            unit_fen: Some(1500),
            total_fen: Some(1500),
            spent_fen: None,
            before: Some(5000),
            after: None,
            currency: Some(23),
            increment: Some(1),
            minimum: Some(1),
            reserve: Some(0),
            quantity_mode: None,
            country: Some("CN".into()),
            order_id: order_id.map(ToString::to_string),
            order_closed_at: None,
            challenge: None,
            purchase_response: None,
            inventory_before: Some(Vec::new()),
            receipts: None,
            history_pending: false,
            assets: Vec::new(),
            escrow_days: None,
            marker: None,
            offer_id: None,
            offer_state: None,
            trade_id: None,
            trade_status: None,
            gift_response: None,
            confirmation_attempted_id: None,
            inventory_verified_at: None,
            target_verified_at: None,
            resume_epoch: 0,
        };

        {
            let mut g = svc.inner.lock().unwrap();
            g.batches.push(GiftBatch {
                id: "batch-p1-7".into(),
                kind: GiftBatchKind::Purchase,
                at: now_ms(),
                running: true,
                approved: true,
                failed_accounts: Vec::new(),
                rows: vec![
                    make_purchase_row(sid_blocked, "queued", None),
                    make_purchase_row(sid_intent, "queued", None),
                    make_purchase_row(sid_cancelling, "cancelling", Some("555003")),
                ],
                totals: None,
                target: None,
                encrypted_target: None,
            });
            svc.save_locked(&g).unwrap();
        }

        svc.tick().await;

        assert_eq!(
            create_hits.load(Ordering::SeqCst),
            0,
            "blocked account and unresolved-intent account MUST NOT dispatch createbuyorder"
        );
        assert_eq!(
            cancel_hits.load(Ordering::SeqCst),
            0,
            "row in cancelling MUST reconcile read-only and NEVER re-dispatch cancelbuyorder"
        );
        {
            let g = svc.inner.lock().unwrap();
            let rows = &g.batches[0].rows;
            assert_eq!(rows[0].state, "held");
            assert!(rows[0].message.contains("市场阻断"), "unexpected msg: {}", rows[0].message);
            assert_eq!(rows[1].state, "held");
            assert!(rows[1].message.contains("未决赠礼写意图"), "unexpected msg: {}", rows[1].message);
            assert_eq!(rows[2].state, "cancelling");
            assert!(rows[2].message.contains("不再重复撤单"), "unexpected msg: {}", rows[2].message);
        }

        // Verify persistence error at save_locked fails closed, surfaces journalError, and pauses batch!
        let journal_path = dir.join(GIFT_BATCHES_FILENAME);
        let _ = std::fs::remove_file(&journal_path);
        // Replace target file with a directory so `std::fs::rename(&tmp, &path)` fails deterministically.
        std::fs::create_dir_all(&journal_path).unwrap();
        {
            let mut g = svc.inner.lock().unwrap();
            g.batches[0].rows[2].due_at = 0;
        }
        svc.tick().await;
        srv.abort();

        let v = svc.view(None);
        assert!(
            v["journalError"]
                .as_str()
                .is_some_and(|s| s.contains("归集账本落盘失败")),
            "persistence failure MUST surface in view().journalError: {v:?}"
        );
        {
            let g = svc.inner.lock().unwrap();
            assert!(!g.batches[0].running, "batch must pause fail-closed on journal save failure");
            assert!(svc.check_enabled_locked(&g).is_err());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn steam_gift_resolve_session_reuses_shared_web_cookie_provider_and_fails_closed_on_managed_error() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use crate::price_refresh::{
            format_steam_web_cookie_pair, install_shared_web_cookie_provider,
            SharedWebCookieFuture, SharedWebCookieProvider,
        };

        struct MockGiftSharedProvider {
            managed_ok_sid: String,
            managed_err_sid: String,
            calls: Arc<AtomicUsize>,
        }

        impl SharedWebCookieProvider for MockGiftSharedProvider {
            fn fetch_web_cookie_for_account<'a>(
                &'a self,
                steam_id: &'a str,
                _account: &'a str,
            ) -> SharedWebCookieFuture<'a> {
                let calls = Arc::clone(&self.calls);
                let ok_sid = self.managed_ok_sid.clone();
                let err_sid = self.managed_err_sid.clone();
                let sid = steam_id.to_string();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if sid == ok_sid {
                        Ok(Some(format_steam_web_cookie_pair(&sid, "gift_shared_tok_ok")?))
                    } else if sid == err_sid {
                        Err("broker CM session unavailable (accessToken=\"gift_secret_leak\")".into())
                    } else {
                        Ok(None)
                    }
                })
            }
        }

        let dir = std::env::temp_dir().join(format!("a3-gift-shared-wc-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        let ok_sid = "76561198000088001";
        let err_sid = "76561198000088002";
        let unmanaged_sid = "76561198000088003";

        let accounts_payload = json!({
            "schema": "a3-accounts-v1",
            "accounts": {
                ok_sid: {
                    "profile": format!("m-{ok_sid}"),
                    "steamId": ok_sid,
                    "account": "acct_gift_ok",
                    "refreshToken": "rtok_ok",
                    "identitySecret": "AAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    "cmEndpoint": "invalid-cm-must-not-be-used",
                    "source": "unit-test",
                    "importedAtMs": now_ms(),
                    "disabled": false
                },
                err_sid: {
                    "profile": format!("m-{err_sid}"),
                    "steamId": err_sid,
                    "account": "acct_gift_err",
                    "refreshToken": "rtok_err",
                    "identitySecret": "AAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    "cmEndpoint": "invalid-cm-must-not-be-used",
                    "source": "unit-test",
                    "importedAtMs": now_ms(),
                    "disabled": false
                },
                unmanaged_sid: {
                    "profile": format!("m-{unmanaged_sid}"),
                    "steamId": unmanaged_sid,
                    "account": "acct_gift_unmanaged",
                    "refreshToken": "rtok_unmanaged",
                    "identitySecret": "AAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    "cmEndpoint": "invalid-cm-fallback-sentinel",
                    "source": "unit-test",
                    "importedAtMs": now_ms(),
                    "disabled": false
                }
            }
        });
        let encrypted = dpapi_protect_json(&accounts_payload).unwrap();
        let envelope = json!({
            "format": "a3-dpapi-v1",
            "schema": "a3-accounts-v1",
            "encrypted": encrypted,
        });
        std::fs::write(
            dir.join("accounts.dpapi.json"),
            serde_json::to_vec_pretty(&envelope).unwrap(),
        )
        .unwrap();

        let net_store = a3_proxy::network_store::AccountNetworkStore::new(&dir);
        let mut net_data = a3_proxy::network_store::AccountNetworkData::default();
        for sid in [ok_sid, err_sid, unmanaged_sid] {
            net_data.bindings.insert(
                sid.to_string(),
                a3_proxy::network_store::AccountNetworkBinding {
                    steam_id: sid.to_string(),
                    mode: "direct".into(),
                    proxy_id: None,
                    allocation: "shared".into(),
                    enabled: true,
                    revision: 1,
                    previous_proxy_id: None,
                },
            );
        }
        net_store.save(&net_data).unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let _provider_guard = install_shared_web_cookie_provider(
            &dir,
            Arc::new(MockGiftSharedProvider {
                managed_ok_sid: ok_sid.into(),
                managed_err_sid: err_sid.into(),
                calls: Arc::clone(&calls),
            }),
        );

        let svc = SteamGiftService::new(dir.clone(), true);

        // 1. Managed account cache miss short-circuits via SharedWebCookieProvider (zero SteamKitProbe).
        let sess = svc
            .resolve_account_session(ok_sid)
            .await
            .expect("managed account must reuse shared SteamBroker web cookies");
        assert!(
            sess.cookies_header
                .contains(&format!("steamLoginSecure={ok_sid}%7C%7Cgift_shared_tok_ok")),
            "unexpected cookies header: {}",
            sess.cookies_header
        );
        assert!(!sess.session_id.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Second call serves from session cache without re-querying provider.
        let sess_cached = svc.resolve_account_session(ok_sid).await.unwrap();
        assert_eq!(sess_cached.cookies_header, sess.cookies_header);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // 2. Managed account error fails closed without falling back to standalone SteamKitProbe.
        let err = svc
            .resolve_account_session(err_sid)
            .await
            .expect_err("managed provider error must fail closed");
        assert!(
            err.contains("shared SteamBroker web cookies failed"),
            "expected shared broker error, got: {err}"
        );
        assert!(
            !err.contains("gift_secret_leak"),
            "error must sanitize credentials: {err}"
        );
        assert!(
            !err.contains("invalid-cm-must-not-be-used"),
            "managed error must NEVER fall through to standalone CM login: {err}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // 3. Unmanaged account (`Ok(None)`) falls through to standalone CM path.
        let unmanaged_err = svc
            .resolve_account_session(unmanaged_sid)
            .await
            .expect_err("unmanaged account with sentinel invalid endpoint must hit standalone validation");
        assert!(
            !unmanaged_err.contains("shared SteamBroker web cookies failed"),
            "Ok(None) must fall through to standalone path, got: {unmanaged_err}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn steam_gift_failed_resume_rolls_back_and_latches_journal_error_so_batch_stays_parked() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-gift-resume-rb-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sid = "76561198000099001";

        let create_hits = Arc::new(AtomicUsize::new(0));
        let create_srv = Arc::clone(&create_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let create_req = Arc::clone(&create_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("/market/createbuyorder") {
                        create_req.fetch_add(1, Ordering::SeqCst);
                    }
                    let body = r#"{"success":1,"buy_orderid":"9999"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut accounts = HashMap::new();
        accounts.insert(
            sid.to_string(),
            GiftTestFixtureAccount {
                steamid: sid.to_string(),
                label: sid.to_string(),
                cookies_header: format!("sessionid=abc1234567890; steamLoginSecure={sid}%7C%7Cfixtok"),
                session_id: "abc1234567890".into(),
                identity_secret: "AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                currency: 23,
                balance_fen: 5000,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 1,
        };
        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));

        {
            let mut g = svc.inner.lock().unwrap();
            g.batches.push(GiftBatch {
                id: "batch-resume-rb".into(),
                kind: GiftBatchKind::Purchase,
                at: now_ms(),
                running: false,
                approved: true,
                failed_accounts: Vec::new(),
                rows: vec![GiftBatchRow {
                    steamid: sid.to_string(),
                    label: sid.to_string(),
                    state: "held".into(),
                    due_at: 0,
                    message: "paused for operator".into(),
                    sent_at: None,
                    last_error_at: None,
                    manual_completion: None,
                    previous_batch_id: None,
                    next_batch_id: None,
                    product: Some("key".into()),
                    quantity: Some(1),
                    purchased: Some(0),
                    unit_fen: Some(1500),
                    total_fen: Some(1500),
                    spent_fen: None,
                    before: Some(5000),
                    after: None,
                    currency: Some(23),
                    increment: Some(1),
                    minimum: Some(1),
                    reserve: Some(0),
                    quantity_mode: None,
                    country: Some("CN".into()),
                    order_id: None,
                    order_closed_at: None,
                    challenge: None,
                    purchase_response: None,
                    inventory_before: Some(Vec::new()),
                    receipts: None,
                    history_pending: false,
                    assets: Vec::new(),
                    escrow_days: None,
                    marker: None,
                    offer_id: None,
                    offer_state: None,
                    trade_id: None,
                    trade_status: None,
                    gift_response: None,
                    confirmation_attempted_id: None,
                    inventory_verified_at: None,
                    target_verified_at: None,
                    resume_epoch: 0,
                }],
                totals: None,
                target: None,
                encrypted_target: None,
            });
            svc.save_locked(&g).unwrap();
        }

        // Force save_locked to fail deterministically by replacing the journal file with a directory.
        let journal_path = dir.join(GIFT_BATCHES_FILENAME);
        let _ = std::fs::remove_file(&journal_path);
        std::fs::create_dir_all(&journal_path).unwrap();

        let err = svc
            .control("batch-resume-rb", "resume", None)
            .expect_err("resume must fail when journal persistence fails");
        assert!(!err.is_empty());

        // In-memory state must have rolled back AND journal_load_error must be latched!
        {
            let g = svc.inner.lock().unwrap();
            assert!(!g.batches[0].running, "failed resume must roll back running=false");
            assert_eq!(g.batches[0].rows[0].state, "held", "failed resume must roll back held rows");
            assert!(
                g.journal_load_error.is_some(),
                "failed resume must latch journal_load_error"
            );
        }
        let v = svc.view(None);
        assert!(
            v["journalError"]
                .as_str()
                .is_some_and(|s| s.contains("归集账本落盘失败")),
            "failed resume must surface journalError in view(): {v:?}"
        );

        // Even after the disk obstruction is cleared so subsequent writes WOULD succeed,
        // the batch MUST stay parked and tick() MUST dispatch nothing!
        std::fs::remove_dir_all(&journal_path).unwrap();
        svc.tick().await;
        assert_eq!(
            create_hits.load(Ordering::SeqCst),
            0,
            "dispatcher must not run after failed resume even if disk recovers"
        );
        assert!(
            svc.control("batch-resume-rb", "resume", None).is_err(),
            "latched journal_load_error must continue blocking subsequent resume calls"
        );

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_gift_account_write_boundary_blocks_legacy_swapped_market_intent_and_allows_recoverable_gameplay()
    {
        let dir = std::env::temp_dir().join(format!("a3-gift-legacy-guard-{}", Uuid::new_v4()));
        let sid = "76561198000099111";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        a3_ledger::initialize(&db).unwrap();
        let now = now_ms();

        // Recoverable gameplay intent (e.g. run_start) must still be permitted.
        assert_eq!(
            a3_ledger::begin_write_intent(&db, &prof, "run_start", "run-1", "gp-run-1", "h-gp", now)
                .unwrap(),
            a3_ledger::WriteIntentDecision::New
        );
        check_gift_account_write_boundary(&dir, &db, &prof, true)
            .expect("recoverable gameplay intent must not block gift writes");

        // Unrelated A3 `market_sell_item` intent must NOT brick SteamGift writes; in-flight
        // `steam_gift_send` intent MUST block SteamGift writes fail-closed.
        assert_eq!(
            a3_ledger::begin_write_intent(
                &db,
                &prof,
                "market_sell_item",
                "55501",
                "sell:76561198000099111:55501",
                "h-leg",
                now + 5,
            )
            .unwrap(),
            a3_ledger::WriteIntentDecision::New
        );
        check_gift_account_write_boundary(&dir, &db, &prof, true)
            .expect("unrelated A3 market_sell_item intent must not freeze SteamGift");

        assert_eq!(
            a3_ledger::begin_write_intent(
                &db,
                &prof,
                "steam_gift_send",
                "gift-55502",
                "gift:76561198000099111:55502",
                "h-gift",
                now + 6,
            )
            .unwrap(),
            a3_ledger::WriteIntentDecision::New
        );
        let err = check_gift_account_write_boundary(&dir, &db, &prof, true)
            .expect_err("in-flight steam_gift_send intent must block gift writes");
        assert!(
            err.contains("未决赠礼写意图"),
            "unexpected boundary error message: {err}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_fresh_cache_reuses_inventory_on_preview_and_skips_redundant_preflight_on_exec() {
        let dir = std::env::temp_dir().join(format!("a3-gift-reuse-ok-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900001001".to_string();
        let target_partner = 223_344u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();

        let inv_440_hits = Arc::new(AtomicUsize::new(0));
        let target_hits = Arc::new(AtomicUsize::new(0));
        let send_hits = Arc::new(AtomicUsize::new(0));
        let i440 = Arc::clone(&inv_440_hits);
        let th = Arc::clone(&target_hits);
        let sh = Arc::clone(&send_hits);
        let ts_id = target_steamid.clone();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") && path.contains("/440/2") {
                i440.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "91001", "classid": "k1", "instanceid": "0", "amount": "2"}
                        ],
                        "descriptions": [
                            {"appid": 440, "classid": "k1", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.contains("/inventory/") && path.contains("/753/6") {
                return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
            }
            if path.starts_with("/tradeoffer/new/?") {
                th.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "VaultReuse"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            if path.starts_with("/tradeoffer/new/send") {
                sh.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({"tradeofferid": "555101", "needs_mobile_confirmation": true}).to_string(),
                );
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "reuse-sender".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        // 1) Refresh populates fresh tradable inventory cache (1 hit on /440/2).
        svc.start_refresh_with_mode(vec![steamid.clone()], Some(true), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(inv_440_hits.load(Ordering::SeqCst), 1);

        // 2) Preview immediately after refresh MUST reuse cached 440/2 inventory (still 1 hit)
        //    and check target once (1 hit).
        let plan = svc
            .handle_preview_request(
                "client-reuse".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "91001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(inv_440_hits.load(Ordering::SeqCst), 1, "preview should reuse fresh inventory cache");
        assert_eq!(target_hits.load(Ordering::SeqCst), 1, "preview should read target once");
        assert!(
            plan["rows"][0].get("inventoryVerifiedAt").is_none()
                && plan["rows"][0].get("targetVerifiedAt").is_none()
                && plan["rows"][0].get("resumeEpoch").is_none(),
            "internal verification fields must stay hidden from public JSON"
        );

        // 3) Submit & execute immediately: MUST skip BOTH redundant inventory & target preflight!
        let plan_id = plan["id"].as_str().unwrap().to_string();
        svc.submit("client-reuse", &plan_id, true, None).unwrap();
        svc.tick().await;

        assert_eq!(
            inv_440_hits.load(Ordering::SeqCst),
            1,
            "execute_gift_step must skip redundant inventory fetch within fresh window"
        );
        assert_eq!(
            target_hits.load(Ordering::SeqCst),
            1,
            "execute_gift_step must skip redundant target fetch within fresh window"
        );
        assert_eq!(send_hits.load(Ordering::SeqCst), 1);
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "confirmation");
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_expected_unlocked_item_preview_fetches_live_updates_cache_and_handles_still_locked() {
        let dir = std::env::temp_dir().join(format!("a3-gift-exp-unlock-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900001002".to_string();
        let target_partner = 334_455u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();

        let steam_unlocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let inv_hits = Arc::new(AtomicUsize::new(0));
        let send_hits = Arc::new(AtomicUsize::new(0));
        let su = Arc::clone(&steam_unlocked);
        let ih = Arc::clone(&inv_hits);
        let sh = Arc::clone(&send_hits);
        let ts_id = target_steamid.clone();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") && path.contains("/440/2") {
                ih.fetch_add(1, Ordering::SeqCst);
                let unlocked = su.load(Ordering::SeqCst);
                let desc = if unlocked {
                    json!({
                        "appid": 440,
                        "classid": "k2",
                        "instanceid": "0",
                        "market_hash_name": "Mann Co. Supply Crate Key",
                        "tradable": 1
                    })
                } else {
                    json!({
                        "appid": 440,
                        "classid": "k2",
                        "instanceid": "0",
                        "market_hash_name": "Mann Co. Supply Crate Key",
                        "tradable": 0,
                        "cache_expiration": "2026-12-20T08:00:00Z",
                        "owner_descriptions": [{"value": "Tradable After: 20 Dec @ 12:00am"}]
                    })
                };
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "92001", "classid": "k2", "instanceid": "0", "amount": "1"}
                        ],
                        "descriptions": [desc]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?") {
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "VaultExp"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            if path.starts_with("/tradeoffer/new/send") {
                sh.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({"tradeofferid": "555202", "needs_mobile_confirmation": true}).to_string(),
                );
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "exp-sender".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        // Seed cache with a freshly-checked item whose `tradable=false` & `tradable_after_ms` is already in the past.
        {
            let ts = now_ms();
            let mut g = svc.inner.lock().unwrap();
            let mut product_at = BTreeMap::new();
            product_at.insert("key".into(), ts);
            g.inventory.insert(
                steamid.clone(),
                InventoryCacheEntry {
                    rows: vec![GiftInventoryItem {
                        steamid: steamid.clone(),
                        product: "key".into(),
                        appid: 440,
                        contextid: "2".into(),
                        assetid: "92001".into(),
                        hash: "Mann Co. Supply Crate Key".into(),
                        name: "曼恩公司供应商钥匙".into(),
                        amount: 1,
                        tradable: false,
                        restriction: "Tradable After: 1 Dec @ 12:00am".into(),
                        tradable_after_ms: Some(ts - 10_000),
                    }],
                    at: ts,
                    product_at,
                    product_errors: BTreeMap::new(),
                    error: None,
                },
            );
        }

        // Case A: Steam still reports locked -> preview MUST NOT reuse tradable=false cache,
        // MUST fetch live, reject clearly, and refresh local cache with the new unlock time.
        let err = svc
            .handle_preview_request(
                "client-exp".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "92001", "amount": 1}]
                }),
                None,
            )
            .await
            .expect_err("still-locked item must fail preview after live recheck");
        assert!(err.contains("冷却中"), "unexpected preview error: {err}");
        assert_eq!(inv_hits.load(Ordering::SeqCst), 1);
        let expected_new_unlock = chrono::DateTime::parse_from_rfc3339("2026-12-20T08:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            svc.view(None)["inventory"][0]["tradableAfterMs"],
            expected_new_unlock
        );

        // Case B: Steam now unlocked -> direct preview without refresh succeeds, updates cache to tradable=true,
        // and immediate execution reuses preview verification without re-fetching inventory.
        steam_unlocked.store(true, Ordering::SeqCst);
        let plan = svc
            .handle_preview_request(
                "client-exp".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "92001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(inv_hits.load(Ordering::SeqCst), 2);
        assert_eq!(svc.view(None)["inventory"][0]["tradable"], true);

        let plan_id = plan["id"].as_str().unwrap().to_string();
        svc.submit("client-exp", &plan_id, true, None).unwrap();
        svc.tick().await;
        assert_eq!(inv_hits.load(Ordering::SeqCst), 2, "exec must reuse fresh preview verification");
        assert_eq!(send_hits.load(Ordering::SeqCst), 1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_exec_forces_live_preflight_on_ttl_expiry_clock_skew_resume_and_restart() {
        let dir = std::env::temp_dir().join(format!("a3-gift-preflight-guard-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900001003".to_string();
        let target_partner = 445_566u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();

        let inv_hits = Arc::new(AtomicUsize::new(0));
        let target_hits = Arc::new(AtomicUsize::new(0));
        let send_hits = Arc::new(AtomicUsize::new(0));
        let escrow_days = Arc::new(AtomicUsize::new(0));
        let tradable_flag = Arc::new(AtomicUsize::new(1));

        let ih = Arc::clone(&inv_hits);
        let th = Arc::clone(&target_hits);
        let sh = Arc::clone(&send_hits);
        let ed = Arc::clone(&escrow_days);
        let tf = Arc::clone(&tradable_flag);
        let ts_id = target_steamid.clone();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") && path.contains("/440/2") {
                ih.fetch_add(1, Ordering::SeqCst);
                let tr = tf.load(Ordering::SeqCst);
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "93001", "classid": "k3", "instanceid": "0", "amount": "1"}
                        ],
                        "descriptions": [
                            {"appid": 440, "classid": "k3", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": tr}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?") {
                th.fetch_add(1, Ordering::SeqCst);
                let days = ed.load(Ordering::SeqCst);
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "VaultGuard"; var g_daysMyEscrow = {days}; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            if path.starts_with("/tradeoffer/new/send") {
                sh.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({"tradeofferid": "555303", "needs_mobile_confirmation": false}).to_string(),
                );
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "guard-sender".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 0,
        };
        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides.clone()));

        let plan = svc
            .handle_preview_request(
                "client-guard".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "93001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let plan_id = plan["id"].as_str().unwrap().to_string();
        let sub = svc.submit("client-guard", &plan_id, true, None).unwrap();
        let batch_id = sub["submittedBatchId"].as_str().unwrap().to_string();
        assert_eq!(inv_hits.load(Ordering::SeqCst), 1);
        assert_eq!(target_hits.load(Ordering::SeqCst), 1);

        // (a) Expired target timestamp -> MUST re-verify target; increased escrow (0 -> 15) MUST hold with 0 sends!
        escrow_days.store(15, Ordering::SeqCst);
        {
            let mut g = svc.inner.lock().unwrap();
            g.batches[0].rows[0].target_verified_at =
                Some(now_ms() - EXEC_PREFLIGHT_REUSE_TTL_MS - 1_000);
        }
        svc.tick().await;
        assert_eq!(target_hits.load(Ordering::SeqCst), 2, "expired target timestamp must re-fetch target");
        assert_eq!(inv_hits.load(Ordering::SeqCst), 1, "failed escrow check stops before inventory re-read");
        assert_eq!(send_hits.load(Ordering::SeqCst), 0, "escrow increase must block trade offer send");
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "held");
            assert!(g.batches[0].rows[0].message.contains("暂挂期限增加"));
        }

        // (b) Clock skew (future timestamp) on both row & cache MUST fail-closed, force live re-fetch,
        //     and heal the future-dated cache timestamp on merge.
        escrow_days.store(0, Ordering::SeqCst);
        tradable_flag.store(0, Ordering::SeqCst);
        {
            let mut g = svc.inner.lock().unwrap();
            let future_ts = now_ms() + 60_000;
            let row = &mut g.batches[0].rows[0];
            row.state = "queued".into();
            row.due_at = 0;
            row.inventory_verified_at = Some(future_ts);
            row.target_verified_at = Some(now_ms());
            if let Some(entry) = g.inventory.get_mut(&steamid) {
                entry.product_at.insert("key".into(), future_ts);
            }
        }
        svc.tick().await;
        assert_eq!(inv_hits.load(Ordering::SeqCst), 2, "future timestamp must fail-closed and re-fetch inventory");
        assert_eq!(send_hits.load(Ordering::SeqCst), 0, "untradable item must not send");
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "held");
            assert!(g.batches[0].rows[0].message.contains("不可赠送"));
            let healed_at = g.inventory.get(&steamid).unwrap().strict_checked_at_for_product("key");
            assert!(healed_at > 0 && healed_at <= now_ms(), "future cache timestamp must self-heal on live read");
        }

        // (c) Pause + resume clears `inventory_verified_at` & `target_verified_at` and increments `resume_epoch`;
        //     a stale in-flight worker attempting to reserve the write slot with the old epoch MUST be rejected.
        let old_epoch = {
            let mut g = svc.inner.lock().unwrap();
            let now = now_ms();
            let row = &mut g.batches[0].rows[0];
            row.inventory_verified_at = Some(now);
            row.target_verified_at = Some(now);
            row.resume_epoch
        };
        svc.control(&batch_id, "pause", None).unwrap();
        svc.control(&batch_id, "resume", None).unwrap();
        {
            let g = svc.inner.lock().unwrap();
            assert!(g.batches[0].rows[0].inventory_verified_at.is_none());
            assert!(g.batches[0].rows[0].target_verified_at.is_none());
            assert_eq!(g.batches[0].rows[0].resume_epoch, old_epoch + 1);
        }
        let stale_reserve = svc
            .reserve_write_slot_status(
                &batch_id,
                &steamid,
                GiftBatchKind::Gift,
                &["queued"],
                "sending",
                true,
                false,
                None,
                Some(old_epoch),
                Some(now_ms()),
            )
            .unwrap();
        assert_eq!(
            stale_reserve,
            WriteSlotStatus::Rejected,
            "stale pre-resume worker epoch must be rejected at write slot"
        );
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "queued");
        }
        svc.tick().await;
        assert_eq!(inv_hits.load(Ordering::SeqCst), 3, "resume must force live inventory re-check");
        assert_eq!(target_hits.load(Ordering::SeqCst), 3, "resume must force live target re-check");
        assert_eq!(send_hits.load(Ordering::SeqCst), 0);

        // (d) Process restart MUST also clear persisted verification timestamps and bump resume_epoch.
        let epoch_before_restart = {
            let mut g = svc.inner.lock().unwrap();
            let now = now_ms();
            g.batches[0].rows[0].state = "queued".into();
            g.batches[0].rows[0].inventory_verified_at = Some(now);
            g.batches[0].rows[0].target_verified_at = Some(now);
            let ep = g.batches[0].rows[0].resume_epoch;
            svc.save_locked(&g).unwrap();
            ep
        };
        let restarted = SteamGiftService::new(dir.clone(), true);
        {
            let g = restarted.inner.lock().unwrap();
            assert!(!g.batches[0].running);
            assert!(g.batches[0].rows[0].inventory_verified_at.is_none());
            assert!(g.batches[0].rows[0].target_verified_at.is_none());
            assert_eq!(g.batches[0].rows[0].resume_epoch, epoch_before_restart + 1);
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn partial_refresh_with_full_refresh_false_preserves_last_full_refresh_timestamp() {
        let dir = std::env::temp_dir().join(format!("a3-gift-partial-ref-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sid1 = "76561198900001011".to_string();
        let sid2 = "76561198900001012".to_string();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") {
                return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        for (sid, label) in [(&sid1, "acc-1"), (&sid2, "acc-2")] {
            accounts.insert(
                sid.clone(),
                GiftTestFixtureAccount {
                    steamid: sid.clone(),
                    label: label.into(),
                    cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={sid}%7C%7Ctok987654321"),
                    session_id: "xyz1234567890".into(),
                    identity_secret: test_identity_secret(),
                    currency: 23,
                    balance_fen: 100,
                },
            );
        }
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        // First-ever refresh with `full_refresh = Some(false)` MUST leave `lastFullRefreshAt` as null.
        svc.start_refresh_with_mode(vec![sid1.clone()], Some(false), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let v0 = svc.view(None);
        assert_eq!(v0["refreshing"], false, "initial targeted refresh must finish");
        assert!(
            v0["inventoryCacheSummary"]["lastFullRefreshAt"].is_null(),
            "initial fullRefresh=false must NOT fabricate lastFullRefreshAt"
        );

        // Full refresh sets `lastFullRefreshAt = t1`.
        svc.start_refresh_with_mode(vec![sid1.clone(), sid2.clone()], Some(true), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let v1 = svc.view(None);
        assert_eq!(v1["refreshing"], false, "full refresh must finish");
        let t1 = v1["inventoryCacheSummary"]["lastFullRefreshAt"]
            .as_i64()
            .expect("full refresh must set lastFullRefreshAt");
        let acc1_t1 = v1["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["steamid"] == sid1)
            .unwrap()["inventoryCheckedAt"]
            .as_i64()
            .unwrap();
        let acc2_t1 = v1["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["steamid"] == sid2)
            .unwrap()["inventoryCheckedAt"]
            .as_i64()
            .unwrap();

        tokio::time::sleep(Duration::from_millis(30)).await;

        // Targeted refresh (`full_refresh = Some(false)`) of both accounts MUST NOT overwrite `lastFullRefreshAt`.
        svc.start_refresh_with_mode(vec![sid1.clone(), sid2.clone()], Some(false), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let v2 = svc.view(None);
        assert_eq!(v2["refreshing"], false, "targeted refresh must finish");
        let t2 = v2["inventoryCacheSummary"]["lastFullRefreshAt"]
            .as_i64()
            .unwrap();
        let acc1_t2 = v2["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["steamid"] == sid1)
            .unwrap()["inventoryCheckedAt"]
            .as_i64()
            .unwrap();
        let acc2_t2 = v2["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["steamid"] == sid2)
            .unwrap()["inventoryCheckedAt"]
            .as_i64()
            .unwrap();

        assert_eq!(t2, t1, "targeted refresh with fullRefresh=false must preserve lastFullRefreshAt");
        assert!(acc1_t2 > acc1_t1 && acc2_t2 > acc2_t1, "targeted refresh must advance per-account checkedAt");

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_newer_cache_vetoes_stale_plan_and_per_product_errors_stay_isolated() {
        let dir = std::env::temp_dir().join(format!("a3-gift-veto-err-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900001021".to_string();
        let target_partner = 556_677u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();

        let key_hits = Arc::new(AtomicUsize::new(0));
        let gems_hits = Arc::new(AtomicUsize::new(0));
        let key_fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let key_present = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let send_hits = Arc::new(AtomicUsize::new(0));

        let kh = Arc::clone(&key_hits);
        let gh = Arc::clone(&gems_hits);
        let kf = Arc::clone(&key_fail);
        let kp = Arc::clone(&key_present);
        let sh = Arc::clone(&send_hits);
        let ts_id = target_steamid.clone();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") && path.contains("/440/2") {
                kh.fetch_add(1, Ordering::SeqCst);
                if kf.load(Ordering::SeqCst) {
                    return (500, "key endpoint error".into());
                }
                if !kp.load(Ordering::SeqCst) {
                    return (200, json!({"success": 1, "total_inventory_count": 0}).to_string());
                }
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 440, "contextid": "2", "assetid": "94001", "classid": "k4", "instanceid": "0", "amount": "1"}
                        ],
                        "descriptions": [
                            {"appid": 440, "classid": "k4", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.contains("/inventory/") && path.contains("/753/6") {
                gh.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({
                        "success": 1,
                        "total_inventory_count": 1,
                        "assets": [
                            {"appid": 753, "contextid": "6", "assetid": "94002", "classid": "g4", "instanceid": "0", "amount": "2"}
                        ],
                        "descriptions": [
                            {"appid": 753, "classid": "g4", "instanceid": "0", "market_hash_name": "753-Sack of Gems", "tradable": 1}
                        ]
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/tradeoffer/new/?") {
                return (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "VaultVeto"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                );
            }
            if path.starts_with("/IEconService/GetTradeOffers/") {
                return (200, json!({"response": {"trade_offers_sent": []}}).to_string());
            }
            if path.starts_with("/tradeoffer/new/send") {
                sh.fetch_add(1, Ordering::SeqCst);
                return (200, json!({"tradeofferid": "555404", "needs_mobile_confirmation": false}).to_string());
            }
            (404, "{}".into())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "veto-sender".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        // 1) Initial full refresh populates both key (94001) and gems (94002).
        svc.start_refresh_with_mode(vec![steamid.clone()], Some(true), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(svc.view(None)["refreshing"], false);
        assert_eq!(key_hits.load(Ordering::SeqCst), 1);

        // 2) Create preview plan for key 94001 (reuses fresh cache).
        let plan = svc
            .handle_preview_request(
                "client-veto".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "94001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let plan_id = plan["id"].as_str().unwrap().to_string();

        // 3) Before submit, another refresh observes that key 94001 disappeared!
        tokio::time::sleep(Duration::from_millis(20)).await;
        key_present.store(false, Ordering::SeqCst);
        svc.start_refresh_with_mode(vec![steamid.clone()], Some(false), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(svc.view(None)["refreshing"], false);

        // Submit MUST be vetoed by the newer cache snapshot (zero queued batch created).
        let submit_err = svc
            .submit("client-veto", &plan_id, true, None)
            .expect_err("newer empty cache must veto stale gift plan at submit");
        assert!(submit_err.contains("提交前核对失败"), "unexpected submit err: {submit_err}");
        assert_eq!(svc.view(None)["batches"].as_array().unwrap().len(), 0);

        // 4) Per-product error isolation: restore key, refresh cleanly, then fail key refresh while gems succeeds;
        //    previewing gems MUST NOT clear key's product_errors, so previewing key MUST hit live Steam!
        key_present.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(20)).await;
        svc.start_refresh_with_mode(vec![steamid.clone()], Some(false), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let key_hits_after_ok = key_hits.load(Ordering::SeqCst);

        tokio::time::sleep(Duration::from_millis(20)).await;
        key_fail.store(true, Ordering::SeqCst);
        svc.start_refresh_with_mode(vec![steamid.clone()], Some(false), None)
            .unwrap();
        for _ in 0..80 {
            if svc.view(None)["refreshing"] == false {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(key_hits.load(Ordering::SeqCst), key_hits_after_ok + 1);

        // Expire gems cache so previewing gems MUST perform a live fetch + merge_product_inventory_at;
        // key's product_errors MUST remain intact after gems merges!
        {
            let mut g = svc.inner.lock().unwrap();
            if let Some(entry) = g.inventory.get_mut(&steamid) {
                entry.product_at.insert("gems".into(), now_ms() - PREVIEW_INVENTORY_CACHE_TTL_MS - 5_000);
            }
        }
        let gems_hits_before = gems_hits.load(Ordering::SeqCst);
        let gems_plan = svc
            .handle_preview_request(
                "client-veto".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "gems", "assetid": "94002", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        assert!(gems_plan["rows"].as_array().unwrap().len() == 1);
        assert_eq!(
            gems_hits.load(Ordering::SeqCst),
            gems_hits_before + 1,
            "gems preview must actually hit live inventory and run merge_product_inventory_at"
        );

        // Now previewing key while key_fail is still true MUST NOT reuse pre-error cached key;
        // it must attempt live fetch (incrementing key_hits) and fail!
        let key_err = svc
            .handle_preview_request(
                "client-veto".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "94001", "amount": 1}]
                }),
                None,
            )
            .await
            .expect_err("key product error must prevent reusing stale cached key after gems preview");
        assert!(key_hits.load(Ordering::SeqCst) > key_hits_after_ok + 1);
        assert!(key_err.contains("读取失败"), "unexpected key error: {key_err}");

        // 5) Even if a batch is already queued with a fresh timestamp, a newer conflicting cache
        //    update MUST block write-slot reservation and force live check (0 sends).
        key_fail.store(false, Ordering::SeqCst);
        let ok_plan = svc
            .handle_preview_request(
                "client-veto".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "94001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let ok_pid = ok_plan["id"].as_str().unwrap().to_string();
        let sub = svc.submit("client-veto", &ok_pid, true, None).unwrap();
        let bid = sub["submittedBatchId"].as_str().unwrap().to_string();

        // Simulate concurrent refresh failing key after submit: write slot MUST reject when product_errors is set!
        {
            let mut g = svc.inner.lock().unwrap();
            if let Some(entry) = g.inventory.get_mut(&steamid) {
                entry.product_errors.insert("key".into(), "钥匙库存读取失败".into());
                entry.rebuild_error_summary();
            }
        }
        let row_inv_ts = {
            let g = svc.inner.lock().unwrap();
            g.batches[0].rows[0].inventory_verified_at
        };
        let err_slot = svc
            .reserve_write_slot_status(
                &bid,
                &steamid,
                GiftBatchKind::Gift,
                &["queued"],
                "sending",
                true,
                false,
                None,
                Some(0),
                row_inv_ts,
            )
            .expect_err("write slot must reject when product has active refresh error");
        assert!(err_slot.contains("读取失败"), "unexpected product_error slot err: {err_slot}");

        // Clear error and simulate concurrent refresh updating cache to empty after submit (newer timestamp).
        tokio::time::sleep(Duration::from_millis(20)).await;
        key_present.store(false, Ordering::SeqCst);
        svc.merge_product_inventory_at(&steamid, GiftProduct::Key, &[], now_ms());

        // Write slot lock-check rejects stale `inventory_verified_at` directly.
        let slot_err = svc
            .reserve_write_slot_status(
                &bid,
                &steamid,
                GiftBatchKind::Gift,
                &["queued"],
                "sending",
                true,
                false,
                None,
                Some(0),
                row_inv_ts,
            )
            .expect_err("write slot must reject newer conflicting cache");
        assert!(slot_err.contains("已变更"), "unexpected slot err: {slot_err}");

        // Executing tick also detects newer conflict, forces live re-read, and holds with 0 sends.
        svc.tick().await;
        assert_eq!(send_hits.load(Ordering::SeqCst), 0);
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "held");
        }

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gift_delivery_invalidates_cached_product_even_when_post_delivery_readback_fails() {
        let dir = std::env::temp_dir().join(format!("a3-gift-deliv-inval-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900001031".to_string();
        let target_partner = 667_788u64;
        let target_steamid = (STEAM_ID64_BASE + target_partner).to_string();

        let key_hits = Arc::new(AtomicUsize::new(0));
        let phase = Arc::new(AtomicUsize::new(0)); // 0=pre-delivery, 1=post-delivery readback fails, 2=next preview sees empty
        let kh = Arc::clone(&key_hits);
        let ph = Arc::clone(&phase);
        let ts_id = target_steamid.clone();

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.contains("/inventory/") && path.contains("/440/2") {
                kh.fetch_add(1, Ordering::SeqCst);
                match ph.load(Ordering::SeqCst) {
                    0 => (
                        200,
                        json!({
                            "success": 1,
                            "total_inventory_count": 1,
                            "assets": [
                                {"appid": 440, "contextid": "2", "assetid": "95001", "classid": "k5", "instanceid": "0", "amount": "1"}
                            ],
                            "descriptions": [
                                {"appid": 440, "classid": "k5", "instanceid": "0", "market_hash_name": "Mann Co. Supply Crate Key", "tradable": 1}
                            ]
                        })
                        .to_string(),
                    ),
                    1 => (500, "post-delivery readback failed".into()),
                    _ => (200, json!({"success": 1, "total_inventory_count": 0}).to_string()),
                }
            } else if path.contains("/inventory/") && path.contains("/753/6") {
                (200, json!({"success": 1, "total_inventory_count": 0}).to_string())
            } else if path.starts_with("/tradeoffer/new/?") {
                (
                    200,
                    format!(
                        r#"<script>var g_ulTradePartnerSteamID = "{ts_id}"; var g_strTradePartnerPersonaName = "VaultDeliv"; var g_daysMyEscrow = 0; var g_daysTheirEscrow = 0;</script>"#
                    ),
                )
            } else if path.starts_with("/IEconService/GetTradeOffers/") {
                (200, json!({"response": {"trade_offers_sent": []}}).to_string())
            } else if path.starts_with("/tradeoffer/new/send") {
                (200, json!({"tradeofferid": "555505", "needs_mobile_confirmation": false}).to_string())
            } else if path.starts_with("/IEconService/GetTradeOffer/") {
                (
                    200,
                    json!({
                        "response": {
                            "offer": {
                                "tradeofferid": "555505",
                                "is_our_offer": true,
                                "accountid_other": target_partner,
                                "trade_offer_state": 3,
                                "tradeid": "777505",
                                "items_to_receive": [],
                                "items_to_give": [{"appid": 440, "contextid": "2", "assetid": "95001", "amount": "1"}]
                            }
                        }
                    })
                    .to_string(),
                )
            } else if path.starts_with("/IEconService/GetTradeStatus/") {
                ph.store(1, Ordering::SeqCst);
                (
                    200,
                    json!({"response": {"trades": [{"tradeid": "777505", "status": 3}]}}).to_string(),
                )
            } else {
                (404, "{}".into())
            }
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "deliv-sender".into(),
                cookies_header: format!("sessionid=xyz1234567890; steamLoginSecure={steamid}%7C%7Ctok987654321"),
                session_id: "xyz1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 23,
                balance_fen: 100,
            },
        );
        let svc = Arc::new(
            SteamGiftService::new(dir.clone(), true).with_test_overrides(GiftTestOverrides {
                community_origin: origin.clone(),
                steam_api_origin: origin,
                accounts,
                fast_write_gap_ms: 0,
                fast_cancel_after_ms: 0,
            }),
        );

        // Preview + submit + send (`offered`).
        let plan = svc
            .handle_preview_request(
                "client-deliv".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "95001", "amount": 1}]
                }),
                None,
            )
            .await
            .unwrap();
        let pid = plan["id"].as_str().unwrap().to_string();
        svc.submit("client-deliv", &pid, true, None).unwrap();
        svc.tick().await;
        {
            let mut g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "offered");
            g.batches[0].rows[0].due_at = 0;
        }

        // Delivery completes (`t_status == 3`), post-delivery readback fails (HTTP 500).
        svc.tick().await;
        {
            let g = svc.inner.lock().unwrap();
            assert_eq!(g.batches[0].rows[0].state, "complete");
            let cached_at = g.inventory.get(&steamid).unwrap().strict_checked_at_for_product("key");
            assert_eq!(
                cached_at, 0,
                "delivered product cache must be invalidated before releasing local hold even if readback fails"
            );
        }

        // Immediate re-preview of the just-delivered asset MUST NOT reuse stale 5m cache;
        // it must hit live Steam (seeing empty inventory) and reject!
        let hits_before_repreview = key_hits.load(Ordering::SeqCst);
        phase.store(2, Ordering::SeqCst);
        let err = svc
            .handle_preview_request(
                "client-deliv".into(),
                GiftBatchKind::Gift,
                json!({
                    "url": format!("https://steamcommunity.com/tradeoffer/new/?partner={target_partner}&token=AbCdEf12"),
                    "assets": [{"steamid": steamid, "product": "key", "assetid": "95001", "amount": 1}]
                }),
                None,
            )
            .await
            .expect_err("re-previewing delivered asset must hit live Steam and fail");
        assert_eq!(key_hits.load(Ordering::SeqCst), hits_before_repreview + 1);
        assert!(err.contains("已不存在"), "unexpected re-preview err: {err}");

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purchase_preview_persists_live_wallet_and_delayed_balance_into_cache() {
        let dir = std::env::temp_dir().join(format!("a3-gift-wallet-cache-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steamid = "76561198900000912".to_string();
        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.starts_with("/market/userbillinginfo") {
                return (
                    200,
                    json!({
                        "require_billing_info": false,
                        "country_code": "JP",
                        "wallet_info": {
                            "wallet_currency": 8,
                            "wallet_balance_cents": 3098,
                            "wallet_delayed_balance_cents": 136907,
                            "wallet_currency_increment": 100,
                            "wallet_market_minimum": 200
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/orderbook") {
                return (
                    200,
                    json!({
                        "data": {
                            "success": true,
                            "data": {
                                "eCurrency": 8,
                                "amtMinSellOrder": 400,
                                "cSellOrders": 5,
                                "rgCompactSellOrders": [400, 5]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/mylistings") {
                return (200, json!({"success": true, "buy_orders": []}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        accounts.insert(
            steamid.clone(),
            GiftTestFixtureAccount {
                steamid: steamid.clone(),
                label: "fx2398396".into(),
                cookies_header: format!(
                    "sessionid=wcache1234567890; steamLoginSecure={steamid}%7C%7Ctok912"
                ),
                session_id: "wcache1234567890".into(),
                identity_secret: test_identity_secret(),
                currency: 8,
                balance_fen: 1000,
            },
        );
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 0,
        };
        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));

        let plan = svc
            .handle_preview_request(
                "client-wallet-cache".into(),
                GiftBatchKind::Purchase,
                json!({
                    "ids": [steamid],
                    "product": "key",
                    "reserves": {"8": "0"}
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan["rows"][0]["before"], 3098);

        let (profile, _) = canonicalize_account_identity(&steamid, None).unwrap();
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        let cached = a3_ledger::get_account_wallet_cache_readonly(&ledger_db, &profile)
            .unwrap()
            .expect("purchase preview must write back account_wallet_cache");
        assert_eq!(cached.currency, 8);
        assert_eq!(cached.balance_minor, Some(3098));
        assert_eq!(cached.delayed_balance_minor, Some(136907));
        assert_eq!(cached.market_minimum, Some(200));
        assert_eq!(cached.currency_increment, Some(100));

        // Verify SteamGiftService::view() exposes delayedBalanceMinor/delayedBalanceFen from wallet cache
        let mut disk = LivePoolDiskSnapshot::empty_for_test();
        disk.wallet_cache_by_profile.insert(profile.clone(), cached);
        let view = svc.view(Some(&disk));
        assert_eq!(view["accounts"][0]["delayedBalanceMinor"], 136907);
        assert_eq!(view["accounts"][0]["delayedBalanceFen"], 136907);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purchase_preview_shares_orderbook_auto_retries_transient_and_supports_merge_plan() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = std::env::temp_dir().join(format!("a3-gift-opt-preview-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sid_a = "76561198900001001".to_string();
        let sid_b = "76561198900001002".to_string();
        let sid_c = "76561198900001003".to_string();

        let orderbook_hits = Arc::new(AtomicUsize::new(0));
        let mylistings_hits = Arc::new(AtomicUsize::new(0));
        let billing_c_blocked = Arc::new(std::sync::atomic::AtomicBool::new(true));

        let ob_hits = Arc::clone(&orderbook_hits);
        let ml_hits = Arc::clone(&mylistings_hits);
        let c_blocked = Arc::clone(&billing_c_blocked);

        // We differentiate accounts via unique userbillinginfo response sequence + orderbook hits.
        let wallet_hits = Arc::new(AtomicUsize::new(0));
        let w_hits = Arc::clone(&wallet_hits);

        let (origin, srv) = spawn_mock_server(move |path, _body| {
            if path.starts_with("/market/userbillinginfo") {
                let n = w_hits.fetch_add(1, Ordering::SeqCst);
                // Force the 3rd wallet probe (sid_c) to fail with HTTP 500 across initial + tail retries
                // while c_blocked is true, so we can test `mergePlanId` partial retry afterwards.
                if c_blocked.load(Ordering::SeqCst) && n >= 2 {
                    return (500, "transient upstream error".into());
                }
                return (
                    200,
                    json!({
                        "require_billing_info": false,
                        "country_code": "JP",
                        "wallet_info": {
                            "wallet_currency": 8,
                            "wallet_balance_cents": 2000,
                            "wallet_currency_increment": 100,
                            "wallet_market_minimum": 200
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/orderbook") {
                ob_hits.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    json!({
                        "data": {
                            "success": true,
                            "data": {
                                "eCurrency": 8,
                                "amtMinSellOrder": 500,
                                "cSellOrders": 10,
                                "rgCompactSellOrders": [500, 10]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if path.starts_with("/market/mylistings") {
                let hit = ml_hits.fetch_add(1, Ordering::SeqCst);
                // First call returns transient HTTP 502 (community_request / tail retry recovers automatically).
                if hit == 0 {
                    return (502, "bad gateway".into());
                }
                return (200, json!({"success": true, "buy_orders": []}).to_string());
            }
            (404, json!({"error": "unexpected"}).to_string())
        })
        .await;

        let mut accounts = HashMap::new();
        for (sid, label) in [(&sid_a, "accA"), (&sid_b, "accB"), (&sid_c, "accC")] {
            accounts.insert(
                sid.clone(),
                GiftTestFixtureAccount {
                    steamid: sid.clone(),
                    label: label.into(),
                    cookies_header: format!(
                        "sessionid=opt1234567890; steamLoginSecure={sid}%7C%7Ctok"
                    ),
                    session_id: "opt1234567890".into(),
                    identity_secret: test_identity_secret(),
                    currency: 8,
                    balance_fen: 2000,
                },
            );
        }
        let overrides = GiftTestOverrides {
            community_origin: origin.clone(),
            steam_api_origin: origin,
            accounts,
            fast_write_gap_ms: 0,
            fast_cancel_after_ms: 0,
        };
        let svc = Arc::new(SteamGiftService::new(dir.clone(), true).with_test_overrides(overrides));

        // 1. Preview 3 same-currency accounts:
        //    - sid_a & sid_b succeed (sharing 1 singleflight orderbook request despite transient 502)
        //    - sid_c fails while c_blocked=true
        //    - plan TTL is 15 minutes (`>= 14m` remaining)
        let plan1 = svc
            .handle_preview_request(
                "client-opt-1".into(),
                GiftBatchKind::Purchase,
                json!({
                    "ids": [&sid_a, &sid_b, &sid_c],
                    "product": "key",
                    "reserves": {"8": "0"}
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan1["rows"].as_array().unwrap().len(), 2);
        assert_eq!(plan1["failedAccounts"].as_array().unwrap().len(), 1);
        assert_eq!(
            orderbook_hits.load(Ordering::SeqCst),
            1,
            "same-currency accounts must share a single orderbook fetch per preview batch"
        );
        let exp1 = plan1["expiresAt"].as_i64().unwrap();
        assert!(
            exp1 - now_ms() >= 14 * 60 * 1_000,
            "purchase preview plan TTL should be 15 minutes"
        );
        let plan1_id = plan1["id"].as_str().unwrap().to_string();
        let failed_sid = plan1["failedAccounts"][0]["steamid"]
            .as_str()
            .unwrap()
            .to_string();

        // 2. Unblock the failed account and retry ONLY that 1 account via `mergePlanId`:
        //    merged plan should contain all 3 accounts and 0 failures.
        billing_c_blocked.store(false, Ordering::SeqCst);
        let plan2 = svc
            .handle_preview_request(
                "client-opt-1".into(),
                GiftBatchKind::Purchase,
                json!({
                    "ids": [failed_sid],
                    "product": "key",
                    "reserves": {"8": "0"},
                    "mergePlanId": plan1_id
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan2["rows"].as_array().unwrap().len(), 3);
        assert_eq!(plan2["failedAccounts"].as_array().unwrap().len(), 0);
        assert_eq!(plan2["product"], "key");

        // Old plan1_id must have been superseded and removed cleanly.
        let old_err = svc
            .submit("client-opt-1", &plan1_id, true, None)
            .expect_err("merged source plan must be retired");
        assert!(old_err.contains("预览已过期"));

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
