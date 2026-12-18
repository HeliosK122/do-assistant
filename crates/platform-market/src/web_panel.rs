//! Read-only live pool aggregation & supervised single-account `market-sell` controller
//! for the local Web control plane (`serve`).
//!
//! Security & fail-closed invariants:
//! - Strict allowlisted public DTOs only; never returns credentials (`refresh_token`,
//!   `password`, `identity_secret`, cookies, JWTs), raw upstream JSON (`existingExports`),
//!   or raw local filesystem paths.
//! - Every read-only file open (`accounts.dpapi.json`, `account-network.dpapi.json`,
//!   `ledger.sqlite`, `session-ledger.sqlite`, `market-prices.sqlite`) validates regular-file,
//!   reparse-point/symlink, and hard-link invariants via `check_regular_db_file`.
//! - `POST /api/pool/market/run` uses `#[serde(deny_unknown_fields)]` and explicit `action`
//!   discriminant (`probe` | `export_and_list` | `resume_export` | `list_steam_asset`) so
//!   misspelled or mistyped fields can NEVER silently degrade a resume/direct-list into a fresh export.
//! - Live market write jobs require server opt-in (`--enable-pool-runtime` + `--enable-live-market`),
//!   request booleans (`dryRun: false`, `enableLiveSession: true`, `enableLiveMarket: true`),
//!   and explicit `confirmPhrase: "CONFIRM_LIVE_MARKET"`.
//! - Graceful shutdown propagates `stop_rx` into `run_market_sell`, awaits the handle in-place
//!   up to 45s so `logout` + `cleanup_broker` complete, and awaits `abort()` cleanup if timed out.

use crate::daemon::sanitize_public_error;
use platform_pool::pool_types::session_ledger_path;
use crate::price_refresh::{
    run_market_sell, GameTradableCandidate, MarketReadinessView, MarketSellArgs, MarketSellReport,
};
use platform_pool::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, guard_data_dir,
    list_pool_accounts_readonly, resolve_account_proxy_binding_from_net,
    AccountProxyBindingResolution,
};
use platform_pool::pool_types::{
    check_regular_db_file, market_prices_db_path, market_prices_db_path_for_app, PoolRunSnapshot,
};
use a3_ledger::{
    list_market_listings_readonly, read_account_ledger_summary_readonly, AccountBlock,
    MarketListingLedgerRecord, RunCheckpoint,
};
use a3_market::{
    load_fresh_baselines, SteamCommunityAsset, StoredPriceBaseline, DEFAULT_BASELINE_MAX_AGE_MS,
};
use a3_proxy::network_store::AccountNetworkStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub const LIVE_MARKET_CONFIRM_PHRASE: &str = "CONFIRM_LIVE_MARKET";
pub const DEFAULT_ANCHOR_KEY: &str = "bread:EXP-BREAD-KING";
const MARKET_JOB_HISTORY_LIMIT: usize = 20;
const MARKET_STOP_AWAIT_TIMEOUT_SECS: u64 = 45;
const DEFAULT_EXPORT_POLL_TIMEOUT_SECS: u64 = 180;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn is_hold_status(export_status: &str, listing_status: &str) -> bool {
    matches!(export_status, "pending_hold" | "pending" | "registered")
        || matches!(
            listing_status,
            "export_pending" | "awaiting_hold_release" | "waiting_export_hold"
        )
}

pub fn is_ready_to_list_status(export_status: &str, listing_status: &str) -> bool {
    matches!(export_status, "granted" | "succeeded")
        && matches!(
            listing_status,
            "inventory_ready" | "not_started" | "exported_ready" | "ready" | "pending_listing"
        )
}

pub fn is_resumable_listing_status(listing_status: &str) -> bool {
    matches!(
        listing_status,
        "export_pending"
            | "awaiting_hold_release"
            | "inventory_ready"
            | "exported_ready"
            | "sellitem_reconciled_inventory"
    )
}

pub fn is_unresolved_or_active_sellitem_status(listing_status: &str) -> bool {
    matches!(
        listing_status,
        "sellitem_dispatched"
            | "sellitem_unknown"
            | "awaiting_confirmation"
            | "submitted_no_conf"
            | "unverified_on_mylistings"
            | "verified_active"
            | "verified_sold"
    )
}

pub fn is_failed_market_status(
    export_status: &str,
    listing_status: &str,
    has_error: bool,
) -> bool {
    has_error
        || matches!(
            export_status,
            "review_required" | "submit_error" | "failed" | "rejected"
        )
        || matches!(
            listing_status,
            "export_review_required"
                | "sellitem_rejected"
                | "sellitem_unknown"
                | "unverified_on_mylistings"
        )
        || export_status.contains("fail")
        || listing_status.contains("fail")
        || listing_status.contains("error")
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountProxyView {
    pub mode: String,
    pub proxy_id: Option<String>,
    pub proxy_label: Option<String>,
    pub exit_ip: Option<String>,
    pub ready: bool,
    pub exit_changed: bool,
    pub quarantined: bool,
    pub issue: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountMarketSummary {
    pub total: usize,
    pub pending_hold: usize,
    pub ready_to_list: usize,
    pub verified_active: usize,
    pub failed: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountBlockView {
    pub source: String,
    pub reason_code: String,
    pub message: String,
    pub blocked_at_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountCheckpointView {
    pub stage: u32,
    pub difficulty: String,
    pub total_kills: u64,
    pub total_boss_kills: u64,
    pub egg_total: u64,
    pub box_total: u64,
    pub kill_gold_earned_total: u64,
    pub save_generation: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountRuntimeView {
    pub state: String,
    pub clash_node_label: Option<String>,
    pub logout_status: Option<u16>,
    pub blocked_reason: Option<String>,
    pub disconnect_reason: Option<String>,
    pub error: Option<String>,
    pub updated_at_ms: i64,
    pub engine_ok: Option<bool>,
    pub cycles_completed: Option<u32>,
    pub exported_count: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountOverview {
    pub profile: String,
    pub steam_id: String,
    pub account: String,
    pub source: String,
    pub imported_at_ms: i64,
    pub has_refresh_token: bool,
    pub has_identity_secret: bool,
    pub disabled: bool,
    pub disabled_reason: Option<String>,
    pub proxy: PoolAccountProxyView,
    pub block: Option<PoolAccountBlockView>,
    pub blocks: Vec<PoolAccountBlockView>,
    pub in_flight_intents: usize,
    pub in_flight_request_ids: Vec<String>,
    pub checkpoint: Option<PoolAccountCheckpointView>,
    pub market: PoolAccountMarketSummary,
    pub runtime: Option<PoolAccountRuntimeView>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolAccountsResponse {
    pub accounts: Vec<PoolAccountOverview>,
    pub total: usize,
    pub bound_count: usize,
    pub ready_proxy_bound_count: usize,
    pub blocked_count: usize,
    pub in_flight_count: usize,
    pub ledger_errors: Vec<String>,
}

pub fn summarize_market_records(records: &[MarketListingLedgerRecord]) -> PoolAccountMarketSummary {
    let mut s = PoolAccountMarketSummary {
        total: records.len(),
        ..PoolAccountMarketSummary::default()
    };
    for rec in records {
        if rec.listing_status == "verified_sold" {
            continue;
        } else if rec.verified_on_mylistings || rec.listing_status == "verified_active" {
            s.verified_active += 1;
        } else if is_failed_market_status(
            &rec.export_status,
            &rec.listing_status,
            rec.last_error.is_some(),
        ) {
            s.failed += 1;
        } else if is_hold_status(&rec.export_status, &rec.listing_status) {
            s.pending_hold += 1;
        } else if is_ready_to_list_status(&rec.export_status, &rec.listing_status) {
            s.ready_to_list += 1;
        }
    }
    s
}

pub fn merge_checkpoint(a: Option<RunCheckpoint>, b: Option<RunCheckpoint>) -> Option<RunCheckpoint> {
    match (a, b) {
        (Some(x), Some(y)) => {
            if x.updated_at_ms >= y.updated_at_ms {
                Some(x)
            } else {
                Some(y)
            }
        }
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

pub fn block_view(source: &str, b: AccountBlock) -> PoolAccountBlockView {
    PoolAccountBlockView {
        source: source.to_string(),
        reason_code: sanitize_public_error(&b.reason_code),
        message: sanitize_public_error(&b.message),
        blocked_at_ms: b.blocked_at_ms,
    }
}

pub fn checkpoint_view(cp: RunCheckpoint) -> PoolAccountCheckpointView {
    PoolAccountCheckpointView {
        stage: cp.stage,
        difficulty: cp.difficulty,
        total_kills: cp.total_kills,
        total_boss_kills: cp.total_boss_kills,
        egg_total: cp.egg_total,
        box_total: cp.box_total,
        kill_gold_earned_total: cp.kill_gold_earned_total,
        save_generation: cp.save_generation,
        updated_at_ms: cp.updated_at_ms,
    }
}

pub fn build_proxy_view(
    net: &a3_proxy::network_store::AccountNetworkData,
    steam_id: &str,
) -> PoolAccountProxyView {
    let resolution = resolve_account_proxy_binding_from_net(net, steam_id);
    let binding = net.binding_for_steam(steam_id);
    let proxy = binding
        .and_then(|b| b.proxy_id.as_deref())
        .and_then(|pid| net.find_proxy(pid));
    match resolution {
        AccountProxyBindingResolution::Unbound => PoolAccountProxyView {
            mode: "unbound".into(),
            proxy_id: None,
            proxy_label: None,
            exit_ip: None,
            ready: false,
            exit_changed: false,
            quarantined: false,
            issue: None,
        },
        AccountProxyBindingResolution::Direct => PoolAccountProxyView {
            mode: "direct".into(),
            proxy_id: None,
            proxy_label: Some("直连 (Direct)".into()),
            exit_ip: None,
            ready: true,
            exit_changed: false,
            quarantined: false,
            issue: None,
        },
        AccountProxyBindingResolution::ClashSelector(_)
        | AccountProxyBindingResolution::ManualProxy(_) => {
            let label = proxy.map(|p| {
                let raw = p
                    .clash_node_name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&p.label);
                sanitize_public_error(raw)
            });
            let exit_ip = proxy.and_then(|p| {
                p.last_verification
                    .as_ref()
                    .and_then(|v| v.observed_exit.clone())
                    .or_else(|| p.check.as_ref().map(|c| c.exit.clone()))
            });
            PoolAccountProxyView {
                mode: "proxy".into(),
                proxy_id: proxy.map(|p| p.id.clone()),
                proxy_label: label,
                exit_ip,
                ready: proxy.is_some_and(|p| p.is_ready()),
                exit_changed: proxy.is_some_and(|p| p.is_exit_changed()),
                quarantined: proxy.is_some_and(|p| p.quarantine.is_some()),
                issue: None,
            }
        }
        AccountProxyBindingResolution::BlockedOrInvalid(reason) => PoolAccountProxyView {
            mode: binding
                .map(|b| b.mode.clone())
                .unwrap_or_else(|| "invalid".into()),
            proxy_id: proxy.map(|p| p.id.clone()),
            proxy_label: proxy.map(|p| sanitize_public_error(&p.label)),
            exit_ip: proxy.and_then(|p| {
                p.last_verification
                    .as_ref()
                    .and_then(|v| v.observed_exit.clone())
                    .or_else(|| p.check.as_ref().map(|c| c.exit.clone()))
            }),
            ready: false,
            exit_changed: proxy.is_some_and(|p| p.is_exit_changed()),
            quarantined: proxy.is_some_and(|p| p.quarantine.is_some()),
            issue: Some(sanitize_public_error(&reason)),
        },
    }
}

pub fn load_pool_accounts_view(
    data_dir: &Path,
    runtime_snap: &PoolRunSnapshot,
) -> std::result::Result<PoolAccountsResponse, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let stored_accounts = list_pool_accounts_readonly(&data_dir)?;
    let net_store = AccountNetworkStore::new(&data_dir);
    let net = if check_regular_db_file(net_store.path())? {
        net_store
            .load()
            .map_err(|e| format!("failed to read account-network store: {e}"))?
    } else {
        Default::default()
    };

    let mut ledger_errors = Vec::new();
    let legacy_db = session_ledger_path(&data_dir);
    let has_legacy_db = match check_regular_db_file(&legacy_db) {
        Ok(exists) => exists,
        Err(e) => {
            ledger_errors.push(sanitize_public_error(&format!("legacy ledger: {e}")));
            false
        }
    };

    let mut accounts = Vec::with_capacity(stored_accounts.len());
    let mut bound_count = 0usize;
    let mut ready_proxy_bound_count = 0usize;
    let mut blocked_count = 0usize;
    let mut in_flight_count = 0usize;

    for entry in stored_accounts {
        let profile = entry.profile.clone();
        let steam_id = entry.steam_id.clone();
        let proxy = build_proxy_view(&net, &steam_id);
        if proxy.mode != "unbound" {
            bound_count += 1;
        }
        if proxy.ready {
            ready_proxy_bound_count += 1;
        }

        let mut blocks: Vec<PoolAccountBlockView> = Vec::new();
        let mut checkpoint_opt: Option<RunCheckpoint> = None;
        let mut in_flight_ids: Vec<String> = Vec::new();
        let mut market_map: BTreeMap<String, MarketListingLedgerRecord> = BTreeMap::new();

        match account_ledger_path_for_mode(&data_dir, &profile, false) {
            Ok(db_path) => match check_regular_db_file(&db_path) {
                Ok(true) => match read_account_ledger_summary_readonly(&db_path, &profile, None) {
                    Ok(summary) => {
                        if let Some(b) = summary.block {
                            blocks.push(block_view("primary", b));
                        }
                        checkpoint_opt = merge_checkpoint(checkpoint_opt, summary.checkpoint);
                        in_flight_ids.extend(summary.in_flight_request_ids);
                        for item in summary.market_listings {
                            market_map.insert(item.request_id.clone(), item);
                        }
                    }
                    Err(e) => {
                        ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}")))
                    }
                },
                Ok(false) => {}
                Err(e) => ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}"))),
            },
            Err(e) => ledger_errors.push(sanitize_public_error(&format!("{profile}: {e}"))),
        }

        if has_legacy_db {
            match read_account_ledger_summary_readonly(&legacy_db, &profile, Some(&steam_id)) {
                Ok(summary) => {
                    if let Some(b) = summary.block {
                        blocks.push(block_view("legacy", b));
                    }
                    checkpoint_opt = merge_checkpoint(checkpoint_opt, summary.checkpoint);
                    for req_id in summary.in_flight_request_ids {
                        if !in_flight_ids.contains(&req_id) {
                            in_flight_ids.push(req_id);
                        }
                    }
                    for item in summary.market_listings {
                        market_map.entry(item.request_id.clone()).or_insert(item);
                    }
                }
                Err(e) => {
                    ledger_errors.push(sanitize_public_error(&format!("legacy {profile}: {e}")))
                }
            }
        }

        if !blocks.is_empty() {
            blocked_count += 1;
        }
        in_flight_count += in_flight_ids.len();
        let market_vec: Vec<_> = market_map.into_values().collect();
        let market = summarize_market_records(&market_vec);

        let runtime = if runtime_snap.mode.contains("loopback") {
            None
        } else {
            runtime_snap.accounts.get(&profile).map(|rt| {
                PoolAccountRuntimeView {
                    state: rt.state.clone(),
                    clash_node_label: rt.clash_node_label.as_deref().map(sanitize_public_error),
                    logout_status: rt.logout_status,
                    blocked_reason: rt.blocked_reason.as_deref().map(sanitize_public_error),
                    disconnect_reason: rt.disconnect_reason.as_deref().map(sanitize_public_error),
                    error: rt.error.as_deref().map(sanitize_public_error),
                    updated_at_ms: rt.updated_at_ms,
                    engine_ok: rt.engine.as_ref().map(|e| e.ok),
                    cycles_completed: rt.engine.as_ref().map(|e| e.cycles_completed),
                    exported_count: rt.engine.as_ref().map(|e| e.exports_submitted),
                }
            })
        };

        let primary_block = blocks.first().cloned();
        accounts.push(PoolAccountOverview {
            profile,
            steam_id,
            account: entry.account.clone(),
            source: entry.source.clone(),
            imported_at_ms: entry.imported_at_ms,
            has_refresh_token: entry.refresh_token.as_deref().is_some_and(|s| !s.is_empty()),
            has_identity_secret: entry
                .identity_secret
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            disabled: entry.disabled,
            disabled_reason: entry
                .disabled_reason
                .as_deref()
                .map(sanitize_public_error),
            proxy,
            block: primary_block,
            blocks,
            in_flight_intents: in_flight_ids.len(),
            in_flight_request_ids: in_flight_ids,
            checkpoint: checkpoint_opt.map(checkpoint_view),
            market,
            runtime,
        });
    }

    let total = accounts.len();
    Ok(PoolAccountsResponse {
        accounts,
        total,
        bound_count,
        ready_proxy_bound_count,
        blocked_count,
        in_flight_count,
        ledger_errors,
    })
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceBaselinePublicView {
    pub canonical_key: String,
    pub hash_name: String,
    pub currency_id: i64,
    pub rolling_median_minor: i64,
    pub latest_lowest_minor: i64,
    pub sell_listings: u32,
    pub sample_count: u32,
    pub updated_at_ms: i64,
    pub collided: bool,
}

impl From<StoredPriceBaseline> for PriceBaselinePublicView {
    fn from(b: StoredPriceBaseline) -> Self {
        Self {
            canonical_key: b.canonical_key,
            hash_name: b.hash_name,
            currency_id: b.currency_id,
            rolling_median_minor: b.rolling_median_minor,
            latest_lowest_minor: b.latest_lowest_minor,
            sell_listings: b.sell_listings,
            sample_count: b.sample_count,
            updated_at_ms: b.updated_at_ms,
            collided: b.collided,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMarketLedgerItem {
    pub source: String,
    pub request_id: String,
    pub profile: String,
    pub asset_kind: String,
    pub instance_id: String,
    pub export_status: String,
    pub grant_id: Option<String>,
    pub steam_item_id: Option<String>,
    pub market_hash_name: Option<String>,
    pub available_at_ms: Option<i64>,
    pub steam_listing_id: Option<String>,
    pub currency: Option<i64>,
    pub buyer_fen: Option<i64>,
    pub seller_fen: Option<i64>,
    pub fee_fen: Option<i64>,
    pub listing_status: String,
    pub confirmation_state: Option<String>,
    pub verified_on_mylistings: bool,
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub in_hold: bool,
    pub can_resume: bool,
    pub can_list_steam_asset: bool,
}

impl PoolMarketLedgerItem {
    pub fn from_record(source: &str, rec: MarketListingLedgerRecord) -> Self {
        let verified = rec.verified_on_mylistings || rec.listing_status == "verified_active";
        let unresolved = is_unresolved_or_active_sellitem_status(&rec.listing_status);
        let in_hold = !verified && is_hold_status(&rec.export_status, &rec.listing_status);
        let is_primary = source == "primary";
        let can_resume = is_primary
            && !verified
            && !unresolved
            && is_resumable_listing_status(&rec.listing_status);
        let can_list_steam_asset = is_primary
            && !verified
            && !unresolved
            && rec
                .steam_item_id
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
        Self {
            source: source.to_string(),
            request_id: rec.request_id,
            profile: rec.profile,
            asset_kind: rec.asset_kind,
            instance_id: rec.instance_id,
            export_status: rec.export_status,
            grant_id: rec.grant_id,
            steam_item_id: rec.steam_item_id,
            market_hash_name: rec.market_hash_name,
            available_at_ms: rec.available_at_ms,
            steam_listing_id: rec.steam_listing_id,
            currency: rec.currency,
            buyer_fen: rec.buyer_fen,
            seller_fen: rec.seller_fen,
            fee_fen: rec.fee_fen,
            listing_status: rec.listing_status,
            confirmation_state: rec.confirmation_state,
            verified_on_mylistings: rec.verified_on_mylistings,
            last_error: rec.last_error.as_deref().map(sanitize_public_error),
            created_at_ms: rec.created_at_ms,
            updated_at_ms: rec.updated_at_ms,
            in_hold,
            can_resume,
            can_list_steam_asset,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMarketLedgerResponse {
    pub server_now_ms: i64,
    pub total_listings: usize,
    pub listings: Vec<PoolMarketLedgerItem>,
    pub anchor_key: String,
    pub anchor_baseline: Option<PriceBaselinePublicView>,
    pub baselines: Vec<PriceBaselinePublicView>,
    pub baseline_currency: i64,
    pub price_error: Option<String>,
    pub ledger_errors: Vec<String>,
}

pub fn load_anchor_baseline(
    data_dir: &Path,
    currency_id: i64,
    anchor_key: &str,
) -> std::result::Result<Option<PriceBaselinePublicView>, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let db_path = market_prices_db_path(&data_dir, false);
    if !check_regular_db_file(&db_path)? {
        return Ok(None);
    }
    let baselines =
        load_fresh_baselines(&db_path, currency_id, now_ms(), DEFAULT_BASELINE_MAX_AGE_MS)
            .map_err(|e| format!("failed to load market price baselines: {e}"))?;
    Ok(baselines
        .into_iter()
        .find(|b| b.canonical_key.eq_ignore_ascii_case(anchor_key))
        .map(PriceBaselinePublicView::from))
}

pub fn load_pool_market_ledger_view(
    data_dir: &Path,
    filter_profile: Option<&str>,
    currency_id: i64,
    anchor_key: &str,
    limit: usize,
    only_steam_ids: Option<&std::collections::BTreeSet<String>>,
) -> std::result::Result<PoolMarketLedgerResponse, String> {
    load_pool_market_ledger_view_with_workers(
        data_dir,
        filter_profile,
        currency_id,
        anchor_key,
        limit,
        only_steam_ids,
        &[],
    )
}

pub fn load_pool_market_ledger_view_with_workers(
    data_dir: &Path,
    filter_profile: Option<&str>,
    currency_id: i64,
    anchor_key: &str,
    limit: usize,
    only_steam_ids: Option<&std::collections::BTreeSet<String>>,
    worker_runtime_dirs: &[std::path::PathBuf],
) -> std::result::Result<PoolMarketLedgerResponse, String> {
    load_pool_market_ledger_view_with_workers_for_app(
        data_dir,
        filter_profile,
        currency_id,
        anchor_key,
        limit,
        only_steam_ids,
        worker_runtime_dirs,
        a3_market::A3_STEAM_APP_ID,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn load_pool_market_ledger_view_with_workers_for_app(
    data_dir: &Path,
    filter_profile: Option<&str>,
    currency_id: i64,
    anchor_key: &str,
    limit: usize,
    only_steam_ids: Option<&std::collections::BTreeSet<String>>,
    worker_runtime_dirs: &[std::path::PathBuf],
    price_app_id: u32,
) -> std::result::Result<PoolMarketLedgerResponse, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let in_scope = |profile_or_sid: &str| -> bool {
        let Some(scope) = only_steam_ids else {
            return true;
        };
        let p = profile_or_sid.trim();
        scope.contains(p) || p.strip_prefix("m-").is_some_and(|sid| scope.contains(sid))
    };

    let mut normalized_filter = None;
    if let Some(raw) = filter_profile.map(str::trim).filter(|s| !s.is_empty()) {
        let (canonical, _) = canonicalize_account_identity(raw, None)?;
        normalized_filter = Some(canonical);
    }

    let mut dedup: BTreeMap<String, PoolMarketLedgerItem> = BTreeMap::new();
    let mut ledger_errors = Vec::new();
    let mut insert_rec = |source: &str, rec: MarketListingLedgerRecord| {
        if !in_scope(&rec.profile) {
            return;
        }
        let item = PoolMarketLedgerItem::from_record(source, rec);
        match dedup.get(&item.request_id) {
            // Primary always wins over legacy for the same request_id; otherwise keep newest.
            Some(existing)
                if existing.source == "primary" && item.source != "primary" => {}
            Some(existing)
                if existing.source == item.source && existing.updated_at_ms >= item.updated_at_ms => {}
            _ => {
                dedup.insert(item.request_id.clone(), item);
            }
        }
    };

    if let Some(ref prof) = normalized_filter {
        if in_scope(prof) {
            match account_ledger_path_for_mode(&data_dir, prof, false) {
                Ok(db_path) => match check_regular_db_file(&db_path) {
                    Ok(true) => match list_market_listings_readonly(&db_path, Some(prof)) {
                        Ok(items) => items
                            .into_iter()
                            .for_each(|r| insert_rec("primary", r)),
                        Err(e) => ledger_errors.push(sanitize_public_error(&format!("{prof}: {e}"))),
                    },
                    Ok(false) => {}
                    Err(e) => ledger_errors.push(sanitize_public_error(&format!("{prof}: {e}"))),
                },
                Err(e) => ledger_errors.push(sanitize_public_error(&format!("{prof}: {e}"))),
            }
        }
    } else {
        let accounts_dir = data_dir.join("accounts");
        if accounts_dir.is_dir() {
            match std::fs::read_dir(&accounts_dir) {
                Ok(rd) => {
                    for entry in rd.flatten() {
                        let name = entry.file_name().to_string_lossy().to_string();
                        if let Ok((canonical, _)) = canonicalize_account_identity(&name, None) {
                            if !in_scope(&canonical) {
                                continue;
                            }
                            match account_ledger_path_for_mode(&data_dir, &canonical, false) {
                                Ok(db_path) => match check_regular_db_file(&db_path) {
                                    Ok(true) => {
                                        match list_market_listings_readonly(
                                            &db_path,
                                            Some(&canonical),
                                        ) {
                                            Ok(items) => items
                                                .into_iter()
                                                .for_each(|r| insert_rec("primary", r)),
                                            Err(e) => ledger_errors.push(sanitize_public_error(
                                                &format!("{canonical}: {e}"),
                                            )),
                                        }
                                    }
                                    Ok(false) => {}
                                    Err(e) => ledger_errors.push(sanitize_public_error(&format!(
                                        "{canonical}: {e}"
                                    ))),
                                },
                                Err(e) => ledger_errors
                                    .push(sanitize_public_error(&format!("{canonical}: {e}"))),
                            }
                        }
                    }
                }
                Err(e) => ledger_errors.push(sanitize_public_error(&e.to_string())),
            }
        }
    }

    let legacy_db = session_ledger_path(&data_dir);
    let filter_steam_id = normalized_filter
        .as_deref()
        .and_then(|p| p.strip_prefix("m-"));
    match check_regular_db_file(&legacy_db) {
        Ok(true) => match list_market_listings_readonly(&legacy_db, None) {
            Ok(items) => items
                .into_iter()
                .filter(|r| {
                    in_scope(&r.profile)
                        && match (&normalized_filter, filter_steam_id) {
                            (Some(prof), Some(sid)) => r.profile == *prof || r.profile == sid,
                            (Some(prof), None) => r.profile == *prof,
                            (None, _) => true,
                        }
                })
                .for_each(|r| insert_rec("legacy", r)),
            Err(e) => ledger_errors.push(sanitize_public_error(&format!("legacy: {e}"))),
        },
        Ok(false) => {}
        Err(e) => ledger_errors.push(sanitize_public_error(&format!("legacy: {e}"))),
    }

    if !worker_runtime_dirs.is_empty() {
        drop(insert_rec);
        let primary_assets: std::collections::BTreeSet<(String, String)> = dedup
            .values()
            .filter_map(|item| {
                let aid = item.steam_item_id.as_deref()?.trim();
                (!aid.is_empty()).then(|| (item.profile.clone(), aid.to_string()))
            })
            .collect();
        let mut worker_items = Vec::new();
        let mut collect_worker_account = |wdir: &Path, steam_id: &str, canonical_profile: &str| {
            let acct_dir = wdir.join(steam_id);
            if a3_win::layout::reject_redirected_path(&acct_dir).is_err() {
                ledger_errors.push(format!("{canonical_profile}: worker ledger dir rejected"));
                return;
            }
            let worker_db = acct_dir.join("gameplay.sqlite");
            match check_regular_db_file(&worker_db) {
                Ok(true) => match list_market_listings_readonly(&worker_db, Some(canonical_profile)) {
                    Ok(items) => {
                        for item in items {
                            if item.listing_status == "handed_off_to_core" {
                                continue;
                            }
                            if item
                                .steam_item_id
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .is_some_and(|aid| {
                                    primary_assets
                                        .contains(&(item.profile.clone(), aid.to_string()))
                                })
                            {
                                continue;
                            }
                            worker_items.push(item);
                        }
                    }
                    Err(_) => {
                        ledger_errors
                            .push(format!("{canonical_profile}: worker ledger read failed"));
                    }
                },
                Ok(false) => {}
                Err(_) => {
                    ledger_errors
                        .push(format!("{canonical_profile}: worker ledger file rejected"));
                }
            }
        };
        for wdir in worker_runtime_dirs {
            if let Some(ref prof) = normalized_filter {
                if in_scope(prof) {
                    if let Some(sid) = prof.strip_prefix("m-") {
                        collect_worker_account(wdir, sid, prof);
                    }
                }
            } else if let Ok(rd) = std::fs::read_dir(wdir) {
                for entry in rd.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_digit()) {
                        let canonical = format!("m-{name}");
                        if in_scope(&canonical) {
                            collect_worker_account(wdir, &name, &canonical);
                        }
                    }
                }
            }
        }
        for rec in worker_items {
            if !in_scope(&rec.profile) {
                continue;
            }
            let item = PoolMarketLedgerItem::from_record("worker", rec);
            dedup.entry(item.request_id.clone()).or_insert(item);
        }
    }

    let mut all_listings: Vec<_> = dedup.into_values().collect();
    all_listings.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));
    let total_listings = all_listings.len();
    let listings: Vec<_> = all_listings.into_iter().take(limit.clamp(1, 500)).collect();

    let db_path = market_prices_db_path_for_app(&data_dir, price_app_id, false);
    let baseline_max_age_ms = if price_app_id == a3_market::A3_STEAM_APP_ID {
        DEFAULT_BASELINE_MAX_AGE_MS
    } else {
        crate::daemon::NON_A3_EXPORT_BASELINE_MAX_AGE_MS
    };
    let mut price_error = None;
    let mut baselines: Vec<PriceBaselinePublicView> = Vec::new();
    let mut anchor_baseline = None;
    match check_regular_db_file(&db_path) {
        Ok(true) => {
            match load_fresh_baselines(&db_path, currency_id, now_ms(), baseline_max_age_ms) {
                Ok(mut rows) => {
                    rows.sort_by(|a, b| {
                        b.rolling_median_minor
                            .cmp(&a.rolling_median_minor)
                            .then_with(|| a.canonical_key.cmp(&b.canonical_key))
                    });
                    anchor_baseline = rows
                        .iter()
                        .find(|b| b.canonical_key.eq_ignore_ascii_case(anchor_key))
                        .cloned()
                        .map(PriceBaselinePublicView::from);
                    baselines = rows
                        .into_iter()
                        .take(500)
                        .map(PriceBaselinePublicView::from)
                        .collect();
                }
                Err(e) => {
                    price_error = Some(sanitize_public_error(&e.to_string()));
                }
            }
        }
        Ok(false) => {}
        Err(e) => {
            price_error = Some(sanitize_public_error(&e));
        }
    }

    Ok(PoolMarketLedgerResponse {
        server_now_ms: now_ms(),
        total_listings,
        listings,
        anchor_key: anchor_key.to_string(),
        anchor_baseline,
        baselines,
        baseline_currency: currency_id,
        price_error,
        ledger_errors,
    })
}

/// Strictly allowlisted readiness DTO for HTTP exposure (omits raw upstream `existingExports` JSON).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicMarketReadinessView {
    pub tamer_level: u32,
    pub n159_unlocked: bool,
    pub normal_cleared: u32,
    pub f2b_cleared: bool,
    pub gold_balance: u64,
    pub has_identity_secret: bool,
    pub has_web_cookies: bool,
    pub game_tradable_count: usize,
    pub game_tradable_samples: Vec<GameTradableCandidate>,
    pub existing_exports_count: usize,
    pub wallet_currency: Option<i64>,
    pub wallet_verified_for_listing: bool,
    pub wallet_verify_error: Option<String>,
    pub steam_inventory_total: usize,
    pub steam_marketable_assets: Vec<SteamCommunityAsset>,
    pub steam_active_listings_count: usize,
}

impl From<MarketReadinessView> for PublicMarketReadinessView {
    fn from(r: MarketReadinessView) -> Self {
        Self {
            tamer_level: r.tamer_level,
            n159_unlocked: r.n159_unlocked,
            normal_cleared: r.normal_cleared,
            f2b_cleared: r.f2b_cleared,
            gold_balance: r.gold_balance,
            has_identity_secret: r.has_identity_secret,
            has_web_cookies: r.has_web_cookies,
            game_tradable_count: r.game_tradable_count,
            game_tradable_samples: r.game_tradable_samples.into_iter().take(50).collect(),
            existing_exports_count: r.existing_exports_count,
            wallet_currency: r.wallet_profile.and_then(|w| w.currency),
            wallet_verified_for_listing: r.wallet_verified_for_listing,
            wallet_verify_error: r.wallet_verify_error.as_deref().map(sanitize_public_error),
            steam_inventory_total: r.steam_inventory_total,
            steam_marketable_assets: r.steam_marketable_assets.into_iter().take(50).collect(),
            steam_active_listings_count: r.steam_active_listings_count,
        }
    }
}

/// Strictly allowlisted market report DTO for HTTP exposure (all free-text fields & steps sanitized).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicMarketReportView {
    pub ok: bool,
    pub profile: String,
    pub mode: String,
    pub dry_run: bool,
    pub clash_node_label: Option<String>,
    pub readiness: Option<PublicMarketReadinessView>,
    pub export_request_id: Option<String>,
    pub export_grant_id: Option<String>,
    pub export_status: Option<String>,
    pub export_available_at: Option<String>,
    pub steam_asset_id: Option<String>,
    pub market_hash_name: Option<String>,
    pub currency: Option<i64>,
    pub quoted_lowest_buyer_fen: Option<i64>,
    pub target_buyer_fen: Option<i64>,
    pub seller_receive_fen: Option<i64>,
    pub total_fee_fen: Option<i64>,
    pub steam_listing_id: Option<String>,
    pub requires_confirmation: bool,
    pub confirmation_approved: bool,
    pub verified_on_mylistings: bool,
    pub steps: Vec<String>,
    pub logout_status: Option<u16>,
    pub error: Option<String>,
}

impl From<MarketSellReport> for PublicMarketReportView {
    fn from(r: MarketSellReport) -> Self {
        Self {
            ok: r.ok,
            profile: r.profile,
            mode: r.mode,
            dry_run: r.dry_run,
            clash_node_label: r.clash_node_label.as_deref().map(sanitize_public_error),
            readiness: r.readiness.map(PublicMarketReadinessView::from),
            export_request_id: r.export_request_id,
            export_grant_id: r.export_grant_id,
            export_status: r.export_status,
            export_available_at: r.export_available_at,
            steam_asset_id: r.steam_asset_id,
            market_hash_name: r.market_hash_name,
            currency: r.currency,
            quoted_lowest_buyer_fen: r.quoted_lowest_buyer_fen,
            target_buyer_fen: r.target_buyer_fen,
            seller_receive_fen: r.seller_receive_fen,
            total_fee_fen: r.total_fee_fen,
            steam_listing_id: r.steam_listing_id,
            requires_confirmation: r.requires_confirmation,
            confirmation_approved: r.confirmation_approved,
            verified_on_mylistings: r.verified_on_mylistings,
            steps: r.steps.iter().map(|s| sanitize_public_error(s)).collect(),
            logout_status: r.logout_status,
            error: r.error.as_deref().map(sanitize_public_error),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketJobRecord {
    pub job_id: u64,
    pub profile: String,
    pub action: String,
    pub mode: String,
    pub dry_run: bool,
    pub skip_export: bool,
    pub resume_request_id: Option<String>,
    pub asset_kind: String,
    pub instance_id: Option<String>,
    pub status: String,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub report: Option<PublicMarketReportView>,
    pub error: Option<String>,
}

/// Compact summary for `/api/pool/state` (omits full history payload to keep polling lightweight).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketJobBrief {
    pub running: bool,
    pub live_market_enabled: bool,
    pub active_job_id: Option<u64>,
    pub active_profile: Option<String>,
    pub active_status: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketSupervisorSnapshot {
    pub running: bool,
    pub live_market_enabled: bool,
    pub active_job: Option<MarketJobRecord>,
    pub history: Vec<MarketJobRecord>,
}

struct ActiveMarketTask {
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

pub struct MarketSellSupervisor {
    live_market_enabled: bool,
    admission_closed: AtomicBool,
    next_job_id: AtomicU64,
    active_job: Arc<RwLock<Option<MarketJobRecord>>>,
    history: Arc<RwLock<VecDeque<MarketJobRecord>>>,
    /// Linearizes `request_stop()` and `start_job()` so a stop broadcast can NEVER be skipped
    /// via `try_lock()` during job admission/registration.
    active_stop_tx: Arc<std::sync::Mutex<Option<watch::Sender<bool>>>>,
    task: tokio::sync::Mutex<Option<ActiveMarketTask>>,
}

impl MarketSellSupervisor {
    pub fn new(live_market_enabled: bool) -> Self {
        Self {
            live_market_enabled,
            admission_closed: AtomicBool::new(false),
            next_job_id: AtomicU64::new(1),
            active_job: Arc::new(RwLock::new(None)),
            history: Arc::new(RwLock::new(VecDeque::new())),
            active_stop_tx: Arc::new(std::sync::Mutex::new(None)),
            task: tokio::sync::Mutex::new(None),
        }
    }

    pub fn live_market_enabled(&self) -> bool {
        self.live_market_enabled
    }

    pub fn close_admission(&self) {
        self.admission_closed.store(true, Ordering::Release);
    }

    pub fn request_stop(&self) {
        let active = self
            .active_stop_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.admission_closed.store(true, Ordering::Release);
        if let Some(tx) = active.as_ref() {
            let _ = tx.send_replace(true);
        }
    }

    pub fn is_running(&self) -> bool {
        match self.task.try_lock() {
            Ok(guard) => guard.as_ref().is_some_and(|t| !t.handle.is_finished()),
            Err(_) => true,
        }
    }

    pub fn is_running_loopback(&self) -> bool {
        if !self.is_running() {
            return false;
        }
        let active = self.active_job.read().unwrap_or_else(|e| e.into_inner());
        active
            .as_ref()
            .is_some_and(|j| j.status == "running" && j.mode == "loopback")
    }

    pub fn brief(&self) -> MarketJobBrief {
        let active = self.active_job.read().unwrap_or_else(|e| e.into_inner());
        let running = self.is_running();
        MarketJobBrief {
            running,
            live_market_enabled: self.live_market_enabled,
            active_job_id: active.as_ref().map(|j| j.job_id),
            active_profile: active.as_ref().map(|j| j.profile.clone()),
            active_status: active.as_ref().map(|j| j.status.clone()),
        }
    }

    pub fn snapshot(&self) -> MarketSupervisorSnapshot {
        let active_job = self
            .active_job
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let history = self
            .history
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        let running = self.is_running();
        MarketSupervisorSnapshot {
            running,
            live_market_enabled: self.live_market_enabled,
            active_job,
            history,
        }
    }

    pub async fn start_job(
        &self,
        action: String,
        mut args: MarketSellArgs,
        daemon_lock: crate::daemon::DaemonLock,
    ) -> std::result::Result<MarketJobRecord, String> {
        let mut task_guard = self.task.lock().await;
        // Re-check admission inside the task lock to eliminate start/shutdown interleaving race.
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("control panel is shutting down; market admission closed".into());
        }
        if task_guard.as_ref().is_some_and(|t| !t.handle.is_finished()) {
            return Err("another market-sell job is already running".into());
        }
        *task_guard = None;
        // Per-job isolated stop channel, registered under `active_stop_tx` mutex alongside the
        // admission re-check so `request_stop()` can NEVER race past or skip this job.
        let (job_stop_tx, job_stop_rx) = watch::channel(false);
        {
            let mut stop_slot = self
                .active_stop_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.admission_closed.load(Ordering::Acquire) {
                return Err("control panel is shutting down; market admission closed".into());
            }
            *stop_slot = Some(job_stop_tx.clone());
        }
        args.stop_rx = Some(job_stop_rx);

        let job_id = self.next_job_id.fetch_add(1, Ordering::AcqRel);
        let mode = if args.loopback_api_base.is_some() || args.loopback_community_origin.is_some() {
            "loopback".to_string()
        } else if args.dry_run {
            "live-dry-run".to_string()
        } else {
            "live-write".to_string()
        };
        let initial = MarketJobRecord {
            job_id,
            profile: args.profile.clone(),
            action,
            mode,
            dry_run: args.dry_run,
            skip_export: args.skip_export,
            resume_request_id: args.resume_request_id.clone(),
            asset_kind: args.asset_kind.clone(),
            instance_id: args.instance_id.clone(),
            status: "running".into(),
            started_at_ms: now_ms(),
            finished_at_ms: None,
            report: None,
            error: None,
        };
        {
            let mut active = self.active_job.write().unwrap_or_else(|e| e.into_inner());
            *active = Some(initial.clone());
        }

        let active_ref = self.active_job.clone();
        let history_ref = self.history.clone();
        let active_stop_ref = self.active_stop_tx.clone();
        let initial_clone = initial.clone();
        let handle = tokio::spawn(async move {
            // Keep exclusive daemon.lock held for the ENTIRE duration of this job.
            let _held_daemon_lock = daemon_lock;
            let outcome = run_market_sell(args).await;
            {
                let mut stop_slot = active_stop_ref.lock().unwrap_or_else(|e| e.into_inner());
                *stop_slot = None;
            }
            let mut final_rec = initial_clone;
            final_rec.finished_at_ms = Some(now_ms());
            match outcome {
                Ok(raw_report) => {
                    let clean = PublicMarketReportView::from(raw_report);
                    final_rec.status = if clean.ok {
                        "completed".into()
                    } else if clean.export_status.as_deref() == Some("pending_hold") {
                        "awaiting_hold".into()
                    } else if clean
                        .error
                        .as_deref()
                        .is_some_and(|e| e.contains("CANCELLED_BY_SHUTDOWN"))
                    {
                        "stopped".into()
                    } else {
                        "failed".into()
                    };
                    final_rec.error = clean.error.clone();
                    final_rec.report = Some(clean);
                }
                Err(err) => {
                    let clean_err = sanitize_public_error(&err);
                    final_rec.status = if clean_err.contains("CANCELLED_BY_SHUTDOWN") {
                        "stopped".into()
                    } else {
                        "failed".into()
                    };
                    final_rec.error = Some(clean_err);
                }
            }
            {
                let mut active = active_ref.write().unwrap_or_else(|e| e.into_inner());
                *active = Some(final_rec.clone());
            }
            {
                let mut hist = history_ref.write().unwrap_or_else(|e| e.into_inner());
                hist.push_front(final_rec);
                while hist.len() > MARKET_JOB_HISTORY_LIMIT {
                    hist.pop_back();
                }
            }
        });

        *task_guard = Some(ActiveMarketTask {
            stop_tx: job_stop_tx,
            handle,
        });
        Ok(initial)
    }

    pub async fn wait_shutdown(&self) {
        self.request_stop();
        let mut guard = self.task.lock().await;
        if let Some(active_task) = guard.as_mut() {
            let _ = active_task.stop_tx.send_replace(true);
            let h = &mut active_task.handle;
            if tokio::time::timeout(Duration::from_secs(MARKET_STOP_AWAIT_TIMEOUT_SECS), &mut *h)
                .await
                .is_err()
            {
                h.abort();
                // Always await aborted JoinHandle so child-process & lock Drop guards complete.
                let _ = (&mut *h).await;
                let mut stop_slot = self
                    .active_stop_tx
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *stop_slot = None;
                let mut active = self.active_job.write().unwrap_or_else(|e| e.into_inner());
                if let Some(ref mut rec) = *active {
                    if rec.status == "running" {
                        rec.status = "stopped".into();
                        rec.finished_at_ms = Some(now_ms());
                        rec.error = Some("market job aborted after shutdown timeout".into());
                        let mut hist = self.history.write().unwrap_or_else(|e| e.into_inner());
                        hist.push_front(rec.clone());
                        while hist.len() > MARKET_JOB_HISTORY_LIMIT {
                            hist.pop_back();
                        }
                    }
                }
            }
        }
        *guard = None;
    }
}

/// Strictly typed request schema for `POST /api/pool/market/run`.
/// Unknown or mistyped fields are ALWAYS rejected with HTTP 400.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MarketRunHttpRequest {
    profile: String,
    /// Explicit operation intent:
    /// - `"probe"`: read-only dry-run readiness probe (`dryRun` must be true)
    /// - `"export_and_list"`: export a game asset (or dry-run) and list on Steam
    /// - `"resume_export"`: resume an existing primary-ledger export request (`resumeRequestId` required)
    /// - `"list_steam_asset"`: skip game export and list an existing Steam asset (`instanceId` required)
    action: String,
    #[serde(default = "default_true")]
    dry_run: bool,
    #[serde(default)]
    enable_live_session: bool,
    #[serde(default)]
    enable_live_market: bool,
    #[serde(default)]
    confirm_phrase: Option<String>,
    #[serde(default)]
    skip_export: Option<bool>,
    #[serde(default)]
    resume_request_id: Option<String>,
    #[serde(default)]
    asset_kind: Option<String>,
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    undercut_minor: Option<i64>,
    #[serde(default)]
    buy_mode_enabled: Option<bool>,
    #[serde(default)]
    buy_mode_threshold_percent: Option<i64>,
    #[serde(default)]
    buy_mode_min_buy_count: Option<i64>,
    #[serde(default)]
    min_buyer_minor: Option<i64>,
    #[serde(default)]
    fallback_buyer_minor: Option<i64>,
    #[serde(default)]
    auto_confirm_2fa: bool,
    #[serde(default)]
    export_poll_timeout_secs: Option<u64>,
    // Loopback-only test fields (strictly rejected in live mode)
    #[serde(default)]
    loopback_api_base: Option<String>,
    #[serde(default)]
    loopback_community_origin: Option<String>,
    #[serde(default)]
    loopback_steam_api_origin: Option<String>,
    #[serde(default)]
    fixture_ticket_hex: Option<String>,
    #[serde(default)]
    fixture_cookies_header: Option<String>,
    #[serde(default)]
    fixture_session_id: Option<String>,
    #[serde(default)]
    fixture_identity_secret: Option<String>,
}

fn default_true() -> bool {
    true
}

pub fn parse_market_run_args(
    data_dir: &Path,
    live_market_enabled: bool,
    body: &Value,
) -> std::result::Result<(String, MarketSellArgs), (axum::http::StatusCode, &'static str, String)> {
    use axum::http::StatusCode;
    let bad = |msg: String| (StatusCode::BAD_REQUEST, "MANAGEMENT_INPUT_INVALID", msg);

    let req: MarketRunHttpRequest = serde_json::from_value(body.clone()).map_err(|e| {
        bad(format!(
            "请求参数格式无效或包含未允许字段：{}",
            sanitize_public_error(&e.to_string())
        ))
    })?;

    let (canonical_profile, steam_id) =
        canonicalize_account_identity(&req.profile, None).map_err(bad)?;

    let action = req.action.trim().to_ascii_lowercase();
    if !matches!(
        action.as_str(),
        "probe" | "export_and_list" | "resume_export" | "list_steam_asset"
    ) {
        return Err(bad(
            "字段 action 仅支持 probe / export_and_list / resume_export / list_steam_asset".into(),
        ));
    }

    let validate_loopback = |name: &str, opt: Option<String>| -> std::result::Result<Option<String>, (StatusCode, &'static str, String)> {
        match opt {
            None => Ok(None),
            Some(raw) => {
                let s = raw.trim();
                if s.is_empty() || a3_proxy::parse_loopback_http_url(s).is_none() {
                    return Err(bad(format!("字段 {name} 必须为字面 loopback HTTP URL")));
                }
                Ok(Some(s.to_string()))
            }
        }
    };
    let loopback_api_base = validate_loopback("loopbackApiBase", req.loopback_api_base)?;
    let loopback_community_origin =
        validate_loopback("loopbackCommunityOrigin", req.loopback_community_origin)?;
    let loopback_steam_api_origin =
        validate_loopback("loopbackSteamApiOrigin", req.loopback_steam_api_origin)?;
    let loopback_mode = loopback_api_base.is_some() || loopback_community_origin.is_some();

    let fixture_cookies_header = req
        .fixture_cookies_header
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let fixture_session_id = req
        .fixture_session_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let fixture_identity_secret = req
        .fixture_identity_secret
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if !loopback_mode
        && (loopback_community_origin.is_some()
            || loopback_steam_api_origin.is_some()
            || req.fixture_ticket_hex.is_some()
            || fixture_cookies_header.is_some()
            || fixture_session_id.is_some()
            || fixture_identity_secret.is_some())
    {
        return Err(bad(
            "实网模式下禁止传入 loopback 或 fixture 字段".into(),
        ));
    }
    if loopback_mode && loopback_community_origin.is_none() {
        return Err(bad(
            "loopback 模式下必须提供 loopbackCommunityOrigin 以防误连实网 Steam".into(),
        ));
    }
    if loopback_mode {
        let Some(ref cookies) = fixture_cookies_header else {
            return Err(bad(
                "loopback 模式必须提供完整的合成会话 fixtureCookiesHeader（禁止回退读取实网凭据）"
                    .into(),
            ));
        };
        if cookies.chars().any(|c| c.is_control()) {
            return Err(bad("字段 fixtureCookiesHeader 包含非法控制字符".into()));
        }
        if a3_market::community::contains_live_steam_jwt_cookie(cookies) {
            return Err(bad(
                "loopback 模式禁止传入真实 Steam JWT Cookie（steamLoginSecure）".into(),
            ));
        }
        let Some(ref sid) = fixture_session_id else {
            return Err(bad(
                "loopback 模式必须提供完整的合成会话 fixtureSessionId（禁止回退读取实网凭据）"
                    .into(),
            ));
        };
        if sid.len() > 128 || !sid.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(bad(
                "字段 fixtureSessionId 必须为 1..=128 位 ASCII 字母数字".into(),
            ));
        }
    }

    // Enforce explicit action <-> flags invariants so no mistyped flag can silently change intent.
    let resume_request_id = req
        .resume_request_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if let Some(ref rid) = resume_request_id {
        if rid.len() > 128 || rid.chars().any(|c| c.is_control()) {
            return Err(bad("字段 resumeRequestId 格式无效".into()));
        }
    }
    let instance_id = match req.instance_id {
        None => None,
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(bad(
                    "显式传入的字段 instanceId 不能为空白（若要自动选择请省略或传 null）".into(),
                ));
            }
            if trimmed.len() > 128 || trimmed.chars().any(|c| c.is_control()) {
                return Err(bad("字段 instanceId 格式无效".into()));
            }
            Some(trimmed.to_string())
        }
    };

    let (dry_run, skip_export) = match action.as_str() {
        "probe" => {
            if !req.dry_run {
                return Err(bad("action=probe 仅允许 dryRun: true".into()));
            }
            if req.skip_export == Some(true) || resume_request_id.is_some() {
                return Err(bad("action=probe 不能携带 skipExport 或 resumeRequestId".into()));
            }
            (true, false)
        }
        "export_and_list" => {
            if req.skip_export == Some(true) {
                return Err(bad("action=export_and_list 不能设置 skipExport: true".into()));
            }
            if resume_request_id.is_some() {
                return Err(bad("action=export_and_list 不能携带 resumeRequestId".into()));
            }
            (req.dry_run, false)
        }
        "resume_export" => {
            if req.skip_export == Some(true) {
                return Err(bad("action=resume_export 不能设置 skipExport: true".into()));
            }
            if resume_request_id.is_none() {
                return Err(bad("action=resume_export 必须提供非空 resumeRequestId".into()));
            }
            if instance_id.is_some() {
                return Err(bad("action=resume_export 不能同时指定 instanceId".into()));
            }
            (req.dry_run, false)
        }
        "list_steam_asset" => {
            if req.skip_export == Some(false) {
                return Err(bad("action=list_steam_asset 要求 skipExport 不为 false".into()));
            }
            if resume_request_id.is_some() {
                return Err(bad("action=list_steam_asset 不能同时携带 resumeRequestId".into()));
            }
            if instance_id.is_none() {
                return Err(bad(
                    "action=list_steam_asset 必须提供精确 Steam AssetID (instanceId)".into(),
                ));
            }
            (req.dry_run, true)
        }
        _ => unreachable!(),
    };

    let asset_kind = req
        .asset_kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("equipment")
        .to_ascii_lowercase();
    if !matches!(
        asset_kind.as_str(),
        "auto" | "equipment" | "bread" | "egg" | "catalyst" | "monster"
    ) {
        return Err(bad(
            "字段 assetKind 仅支持 auto / equipment / bread / egg / catalyst / monster".into(),
        ));
    }

    let undercut_minor = req.undercut_minor.unwrap_or(0);
    if !(0..=1000).contains(&undercut_minor) {
        return Err(bad("字段 undercutMinor 必须为 0..=1000 整数".into()));
    }
    let buy_mode_enabled = req.buy_mode_enabled.unwrap_or(true);
    let buy_mode_threshold_percent = req.buy_mode_threshold_percent.unwrap_or(20);
    if !(0..=99).contains(&buy_mode_threshold_percent) {
        return Err(bad(
            "字段 buyModeThresholdPercent 必须为 0..=99 整数".into(),
        ));
    }
    let buy_mode_min_buy_count = req.buy_mode_min_buy_count.unwrap_or(1);
    if !(1..=1000).contains(&buy_mode_min_buy_count) {
        return Err(bad(
            "字段 buyModeMinBuyCount 必须为 1..=1000 整数".into(),
        ));
    }
    let min_buyer_minor = req.min_buyer_minor.unwrap_or(3);
    if !(1..=10_000_000).contains(&min_buyer_minor) {
        return Err(bad("字段 minBuyerMinor 必须为 1..=10000000 整数".into()));
    }
    let fallback_buyer_minor = req.fallback_buyer_minor;
    if let Some(fb) = fallback_buyer_minor {
        if fb < min_buyer_minor || fb > 10_000_000 {
            return Err(bad(
                "字段 fallbackBuyerMinor 必须 >= minBuyerMinor 且 <= 10000000".into(),
            ));
        }
    }
    let export_poll_timeout_secs = req
        .export_poll_timeout_secs
        .unwrap_or(DEFAULT_EXPORT_POLL_TIMEOUT_SECS);
    if !(10..=600).contains(&export_poll_timeout_secs) {
        return Err(bad(
            "字段 exportPollTimeoutSecs 必须为 10..=600 秒".into(),
        ));
    }

    if !loopback_mode {
        if !req.enable_live_session {
            return Err(bad(
                "实网市场操作必须显式传入 enableLiveSession: true".into(),
            ));
        }
        if !dry_run {
            if !live_market_enabled {
                return Err((
                    StatusCode::CONFLICT,
                    "LIVE_MARKET_DISABLED",
                    "服务端未开启实网市场写入（需通过 serve --enable-pool-runtime --enable-live-market 启用）".into(),
                ));
            }
            if !req.enable_live_market {
                return Err(bad(
                    "非 dryRun 实网导出/上架必须显式传入 enableLiveMarket: true".into(),
                ));
            }
            let phrase = req.confirm_phrase.as_deref().map(str::trim).unwrap_or("");
            if phrase != LIVE_MARKET_CONFIRM_PHRASE {
                return Err(bad(format!(
                    "非 dryRun 实网市场写入必须携带 confirmPhrase: \"{LIVE_MARKET_CONFIRM_PHRASE}\""
                )));
            }
        }

        // Fail closed if target profile does not exist in this data_dir's pool.
        let pool_accounts = list_pool_accounts_readonly(data_dir).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "POOL_STATUS_ERROR",
                sanitize_public_error(&e),
            )
        })?;
        let Some(pool_acct) = pool_accounts
            .iter()
            .find(|a| a.profile == canonical_profile)
        else {
            return Err(bad(format!(
                "账号 {canonical_profile} 不在当前号池中，请先导入"
            )));
        };
        if pool_acct.disabled {
            return Err((
                StatusCode::CONFLICT,
                "ACCOUNT_DISABLED",
                format!(
                    "账号 {canonical_profile} 已停用隔离（{}），禁止执行市场操作",
                    pool_acct
                        .disabled_reason
                        .as_deref()
                        .map(sanitize_public_error)
                        .unwrap_or_else(|| "disabled".to_string())
                ),
            ));
        }

        // Pre-validate resume_export against primary ledger so legacy-only or non-resumable rows fail immediately.
        if action == "resume_export" {
            let rid = resume_request_id.as_deref().unwrap_or("");
            let primary_db =
                account_ledger_path_for_mode(data_dir, &canonical_profile, false).map_err(bad)?;
            let exists = check_regular_db_file(&primary_db).map_err(bad)?;
            let rows = if exists {
                list_market_listings_readonly(&primary_db, Some(&canonical_profile))
                    .map_err(|e| bad(sanitize_public_error(&e.to_string())))?
            } else {
                Vec::new()
            };
            let Some(row) = rows.iter().find(|r| r.request_id == rid) else {
                return Err(bad(format!(
                    "主账本中找不到可续挂的 requestId={rid}（旧共享账本记录不支持直接续挂）"
                )));
            };
            if row.verified_on_mylistings || !is_resumable_listing_status(&row.listing_status) {
                return Err((
                    StatusCode::CONFLICT,
                    "RESUME_NOT_ALLOWED",
                    format!(
                        "requestId={rid} 当前状态为 {}，禁止续挂",
                        row.listing_status
                    ),
                ));
            }
        }
    }

    Ok((
        action,
        MarketSellArgs {
            data_dir: data_dir.to_path_buf(),
            profile: canonical_profile,
            enable_live_session: req.enable_live_session,
            enable_live_market: req.enable_live_market,
            dry_run,
            skip_export,
            resume_request_id,
            asset_kind,
            instance_id,
            undercut_minor,
            buy_mode_enabled,
            buy_mode_threshold_percent,
            buy_mode_min_buy_count,
            min_buyer_minor,
            currency_min_floors: BTreeMap::new(),
            expected_currency: None,
            require_explicit_currency_floor: false,
            fallback_buyer_minor,
            auto_confirm_2fa: req.auto_confirm_2fa,
            export_poll_timeout_secs,
            steam_id: Some(steam_id),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            // Official desktop client default ("tmw-desktop"); do not override via HTTP.
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base,
            loopback_community_origin,
            loopback_steam_api_origin,
            fixture_ticket_hex: req.fixture_ticket_hex,
            fixture_cookies_header,
            fixture_session_id,
            fixture_identity_secret,
            fast_poll_for_test: loopback_mode,
            stop_rx: None,
            shared_gate: None,
        },
    ))
}

pub fn build_capabilities_json(
    enable_pool_runtime: bool,
    enable_live_market: bool,
    enable_proxy_self_heal: bool,
    price_refresh_configured: bool,
    effective_currency: i64,
) -> Value {
    json!({
        "poolRuntime": enable_pool_runtime,
        "liveMarketControl": enable_pool_runtime && enable_live_market,
        "proxySelfHeal": enable_pool_runtime && enable_proxy_self_heal,
        "priceRefreshConfigured": price_refresh_configured,
        "effectiveCurrency": effective_currency,
        "confirmPhraseRequired": LIVE_MARKET_CONFIRM_PHRASE,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn parse_market_run_args_applies_unified_pricing_defaults_and_validates_bounds() {
        let dir = PathBuf::from(".");
        let base_body = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=fixsid1; steamLoginSecure=76561190000001234%7C%7Cfixtok",
            "fixtureSessionId": "fixsid1"
        });
        let (action, args) = parse_market_run_args(&dir, false, &base_body).unwrap();
        assert_eq!(action, "probe");
        assert_eq!(args.undercut_minor, 0);
        assert!(args.buy_mode_enabled);
        assert_eq!(args.buy_mode_threshold_percent, 20);
        assert_eq!(args.buy_mode_min_buy_count, 1);
        assert_eq!(args.fixture_session_id.as_deref(), Some("fixsid1"));

        let override_body = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "undercutMinor": 5,
            "buyModeEnabled": false,
            "buyModeThresholdPercent": 8,
            "buyModeMinBuyCount": 3,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=fixsid2; steamLoginSecure=76561190000001234%7C%7Cfixtok",
            "fixtureSessionId": "fixsid2"
        });
        let (_, args2) = parse_market_run_args(&dir, false, &override_body).unwrap();
        assert_eq!(args2.undercut_minor, 5);
        assert!(!args2.buy_mode_enabled);
        assert_eq!(args2.buy_mode_threshold_percent, 8);
        assert_eq!(args2.buy_mode_min_buy_count, 3);

        // Out-of-bounds threshold & min_buy_count fail closed with HTTP 400.
        let bad_pct = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "buyModeThresholdPercent": 100,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=fixsid1; steamLoginSecure=76561190000001234%7C%7Cfixtok",
            "fixtureSessionId": "fixsid1"
        });
        assert!(parse_market_run_args(&dir, false, &bad_pct).is_err());

        let bad_cnt = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "buyModeMinBuyCount": 0,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=fixsid1; steamLoginSecure=76561190000001234%7C%7Cfixtok",
            "fixtureSessionId": "fixsid1"
        });
        assert!(parse_market_run_args(&dir, false, &bad_cnt).is_err());
    }

    #[test]
    fn parse_market_run_args_rejects_loopback_without_complete_fixture_session() {
        let dir = PathBuf::from(".");
        let missing_both = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081"
        });
        let err = parse_market_run_args(&dir, false, &missing_both).unwrap_err();
        assert_eq!(err.0, axum::http::StatusCode::BAD_REQUEST);
        assert!(err.2.contains("fixtureCookiesHeader"), "unexpected err: {}", err.2);

        let missing_sid = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=abc; steamLoginSecure=76561190000001234%7C%7Cfixtok"
        });
        let err2 = parse_market_run_args(&dir, false, &missing_sid).unwrap_err();
        assert_eq!(err2.0, axum::http::StatusCode::BAD_REQUEST);
        assert!(err2.2.contains("fixtureSessionId"), "unexpected err: {}", err2.2);

        let live_jwt_in_loopback = json!({
            "profile": "m-76561190000001234",
            "action": "probe",
            "dryRun": true,
            "loopbackApiBase": "http://127.0.0.1:18080",
            "loopbackCommunityOrigin": "http://127.0.0.1:18081",
            "fixtureCookiesHeader": "sessionid=abc; steamLoginSecure=76561190000001234%7C%7CeyJhbGciOiJFZERTQSJ9.eyJzdWIiOiIxIn0.sig",
            "fixtureSessionId": "abc"
        });
        let err3 = parse_market_run_args(&dir, false, &live_jwt_in_loopback).unwrap_err();
        assert_eq!(err3.0, axum::http::StatusCode::BAD_REQUEST);
        assert!(err3.2.contains("JWT"), "unexpected err: {}", err3.2);
    }
}
