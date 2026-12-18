//! Conservative anti-stampede Steam Community Market auto-reprice engine.
//!
//! Safety & fail-closed invariants:
//! - Default disabled (`enabled = false`, `dry_run = true`, `enable_live_session = false`,
//!   `enable_live_market = false`, `auto_confirm_2fa = false`).
//! - Conservative anti-stampede defaults: `min_age_mins = 90`, `cooldown_mins = 120`,
//!   `min_overprice_percent = 12`, `min_overprice_steps = 2`, `max_reprices_per_item = 3`,
//!   `max_reprices_per_sweep = 5`, `sweep_interval_secs = 600`, `undercut_minor = 0`,
//!   `buy_mode_threshold_percent = 20`.
//! - Never cancels an existing listing before verifying it is still active on `/market/mylistings/`
//!   AND computing a strictly lower verified orderbook target price (skipping floor-locked items
//!   such as UYU 3.00 UYU with zero Steam write calls).
//! - Records two-phase `write_intents(op_kind = "market_reprice_cancel", status = "in_flight")`
//!   before `POST /market/removelisting/{listing_id}`; never retries unknown cancel or sell outcomes.
//! - Snapshots pre-cancel Steam inventory `assetid`s so newly minted post-cancel `assetid`s are
//!   uniquely matched without ever relisting an unrelated item of the same `market_hash_name`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use a3_ledger::{
    abort_market_reprice_sell_before_dispatch, abort_write_intent,
    begin_market_confirmation_attempt, begin_market_reprice_cancel, begin_market_reprice_sell,
    commit_market_reprice_cancel, commit_market_reprice_sell, commit_market_reprice_sell_with_sale,
    finish_market_confirmation_attempt, get_account_wallet_cache_readonly,
    has_attempted_or_committed_market_confirmation_readonly, list_in_flight_intents,
    list_market_listings, list_market_listings_readonly, list_market_reprice_meta_readonly,
    list_unresolved_market_write_intents_readonly, read_market_reprice_cancel_readonly,
    read_market_reprice_sell_readonly, settle_market_confirmation_readback,
    upsert_account_wallet_cache, upsert_market_listing, upsert_market_reprice_meta,
    AccountWalletCacheRecord, MarketConfirmAttemptOutcome, MarketListingLedgerRecord,
    MarketRepriceMetaRecord, WriteIntentDecision, WriteIntentRecord,
};
use a3_market::community::read_recent_market_sales_page;
use a3_market::{
    approve_mobile_confirmation, compute_target_buyer_fen, fee_quote, fetch_mobile_confirmations,
    load_fresh_baselines, query_steam_time_offset, read_listings, read_recent_market_sales,
    submit_cancel_listing, validate_identity_secret_b64, verify_wallet_for_listing,
    verify_wallet_for_preflight, wallet_min_valid_buyer_minor, ApproveConfirmationOutcome, CancelListingOutcome,
    ExpectedListingOrder, ListingPricingRule, SellItemOutcome, SteamCommunityAsset,
    SteamRequestGate, DEFAULT_BASELINE_MAX_AGE_MS,
};
use a3_proxy::clash::ManagedMihomoPool;
use a3_proxy::ProxySpec;
use a3_steam::SteamWebCookies;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use uuid::Uuid;

use crate::daemon::sanitize_public_error;
use crate::price_refresh::{format_minor_units, market_sale_record, persist_myhistory_sales_to_ledger};
use platform_pool::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, check_existing_account_block,
    ensure_steam_id_not_disabled_in_pool, guard_data_dir, list_pool_accounts_readonly,
    load_credential_from_pool, resolve_account_proxy_binding, AccountProxyBindingResolution,
};
use platform_pool::pool_types::{acquire_exclusive_lock_file, check_regular_db_file};
use platform_pool::statistics::{convert_minor_between_currencies, load_cached_fx_snapshot};

pub const DEFAULT_REPRICE_MIN_AGE_MINS: u64 = 90;
pub const DEFAULT_REPRICE_COOLDOWN_MINS: u64 = 120;
pub const DEFAULT_REPRICE_MIN_OVERPRICE_PERCENT: i64 = 12;
pub const DEFAULT_REPRICE_MIN_OVERPRICE_STEPS: i64 = 2;
pub const DEFAULT_REPRICE_MAX_PER_ITEM: u32 = 3;
pub const DEFAULT_REPRICE_MAX_PER_SWEEP: usize = 5;
pub const MAX_REPRICE_PER_SWEEP: usize = 20;
pub const DEFAULT_REPRICE_SWEEP_INTERVAL_SECS: u64 = 600;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn payload_hash(v: &Value) -> String {
    let mut h = Sha256::new();
    h.update(serde_json::to_vec(v).unwrap_or_default());
    hex::encode(h.finalize())
}

fn is_cancelled(stop_rx: &Option<watch::Receiver<bool>>) -> bool {
    stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

async fn sleep_or_cancel(stop_rx: &Option<watch::Receiver<bool>>, dur: Duration) -> bool {
    if is_cancelled(stop_rx) {
        return true;
    }
    if let Some(rx) = stop_rx {
        let mut rx = rx.clone();
        tokio::select! {
            biased;
            _ = async {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        if !*rx.borrow() {
                            std::future::pending::<()>().await;
                        }
                        break;
                    }
                }
            } => *rx.borrow(),
            _ = tokio::time::sleep(dur) => false,
        }
    } else {
        tokio::time::sleep(dur).await;
        false
    }
}

fn is_explicit_throttle_error(msg: &str) -> bool {
    msg.contains("Steam 请求频率受限（429）")
        || msg.contains("Steam 本地请求闸门限流冷却中")
        || msg.contains("GateThrottled")
        || msg.contains("throttled:")
}

fn is_local_exit_gate_throttled(msg: &str) -> bool {
    msg.contains("Steam 本地请求闸门限流冷却中") || msg.contains("GateThrottled")
}

fn should_halt_reprice_for_throttle(
    stop_on_throttle: bool,
    after_snap: &a3_market::community::SteamGateSnapshot,
    before_cooldowns: u64,
    error_msg: Option<&str>,
    live_429_hits: &mut usize,
) -> bool {
    if !stop_on_throttle {
        return false;
    }
    if after_snap.paused_ms > 0
        || after_snap.cooldown_ms > a3_market::community::SOFT_GLOBAL_429_DAMPER_MS
    {
        return true;
    }
    let cooldown_delta = after_snap.cooldowns.saturating_sub(before_cooldowns);
    if cooldown_delta > 0 {
        *live_429_hits = live_429_hits.saturating_add(cooldown_delta as usize);
        return *live_429_hits >= 3;
    }
    if error_msg.is_some_and(is_local_exit_gate_throttled) {
        return false;
    }
    if error_msg.is_some_and(is_explicit_throttle_error) {
        *live_429_hits += 1;
        return *live_429_hits >= 3;
    }
    false
}

#[derive(Debug, Clone)]
pub struct MarketRepriceConfig {
    pub enabled: bool,
    pub data_dir: PathBuf,
    pub dry_run: bool,
    pub enable_live_session: bool,
    pub enable_live_market: bool,
    pub auto_confirm_2fa: bool,
    pub min_age_mins: u64,
    pub cooldown_mins: u64,
    pub min_overprice_percent: i64,
    pub min_overprice_steps: i64,
    pub max_reprices_per_item: u32,
    pub max_reprices_per_sweep: usize,
    pub sweep_interval_secs: u64,
    pub undercut_minor: i64,
    pub buy_mode_enabled: bool,
    pub buy_mode_threshold_percent: i64,
    pub buy_mode_min_buy_count: i64,
    pub currency_min_floors: BTreeMap<i64, i64>,
    pub allow_any_price: bool,
    pub stop_on_throttle: bool,
    /// When true, skip regular `verified_active` equipment listings during reprice sweeps so
    /// low-value stale charms never starve high-value eggs/monsters. In-flight recovery rows
    /// (`reprice_relisting`, `pending_sell`, `pending_cancel`) are never skipped.
    pub skip_equipment: bool,
    /// Optional minimum estimated market price in USD cents (`0` = disabled, `0..=10_000`) for
    /// regular `verified_active` reprice candidates. In-flight recovery rows are never skipped.
    pub min_market_price_usd_cents: i64,
    pub allowed_profiles: Option<BTreeSet<String>>,
    pub clash_config: Option<PathBuf>,
    pub steamkit_exe: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    // Loopback-only test overrides
    pub loopback_community_origin: Option<String>,
    pub loopback_steam_api_origin: Option<String>,
    pub fixture_cookies_header: Option<String>,
    pub fixture_session_id: Option<String>,
    pub fixture_identity_secret: Option<String>,
    pub fast_poll_for_test: bool,
}

impl Default for MarketRepriceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            data_dir: PathBuf::new(),
            dry_run: true,
            enable_live_session: false,
            enable_live_market: false,
            auto_confirm_2fa: false,
            min_age_mins: DEFAULT_REPRICE_MIN_AGE_MINS,
            cooldown_mins: DEFAULT_REPRICE_COOLDOWN_MINS,
            min_overprice_percent: DEFAULT_REPRICE_MIN_OVERPRICE_PERCENT,
            min_overprice_steps: DEFAULT_REPRICE_MIN_OVERPRICE_STEPS,
            max_reprices_per_item: DEFAULT_REPRICE_MAX_PER_ITEM,
            max_reprices_per_sweep: DEFAULT_REPRICE_MAX_PER_SWEEP,
            sweep_interval_secs: DEFAULT_REPRICE_SWEEP_INTERVAL_SECS,
            undercut_minor: 0,
            buy_mode_enabled: true,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            currency_min_floors: BTreeMap::new(),
            allow_any_price: false,
            stop_on_throttle: true,
            skip_equipment: false,
            min_market_price_usd_cents: 0,
            allowed_profiles: None,
            clash_config: None,
            steamkit_exe: None,
            allow_insecure_tls: false,
            loopback_community_origin: None,
            loopback_steam_api_origin: None,
            fixture_cookies_header: None,
            fixture_session_id: None,
            fixture_identity_secret: None,
            fast_poll_for_test: false,
        }
    }
}

impl MarketRepriceConfig {
    pub fn validate(&self, is_loopback_parent: bool) -> std::result::Result<(), String> {
        let is_loopback = self.loopback_community_origin.is_some();
        let min_age_bound = if is_loopback && self.fast_poll_for_test { 0 } else { 15 };
        if !(min_age_bound..=1_440).contains(&self.min_age_mins) {
            return Err(format!(
                "invalid market_reprice.min_age_mins {} (must be within {min_age_bound}..=1440)",
                self.min_age_mins
            ));
        }
        let min_cd_bound = if is_loopback && self.fast_poll_for_test { 0 } else { 30 };
        if !(min_cd_bound..=1_440).contains(&self.cooldown_mins) {
            return Err(format!(
                "invalid market_reprice.cooldown_mins {} (must be within {min_cd_bound}..=1440)",
                self.cooldown_mins
            ));
        }
        if !(5..=80).contains(&self.min_overprice_percent) {
            return Err(format!(
                "invalid market_reprice.min_overprice_percent {} (must be within 5..=80)",
                self.min_overprice_percent
            ));
        }
        if !(1..=100).contains(&self.min_overprice_steps) {
            return Err(format!(
                "invalid market_reprice.min_overprice_steps {} (must be within 1..=100)",
                self.min_overprice_steps
            ));
        }
        if !(1..=10).contains(&self.max_reprices_per_item) {
            return Err(format!(
                "invalid market_reprice.max_reprices_per_item {} (must be within 1..=10)",
                self.max_reprices_per_item
            ));
        }
        if !(1..=MAX_REPRICE_PER_SWEEP).contains(&self.max_reprices_per_sweep) {
            return Err(format!(
                "invalid market_reprice.max_reprices_per_sweep {} (must be within 1..={MAX_REPRICE_PER_SWEEP})",
                self.max_reprices_per_sweep
            ));
        }
        let min_interval = if is_loopback && self.fast_poll_for_test { 0 } else { 120 };
        if !(min_interval..=86_400).contains(&self.sweep_interval_secs) {
            return Err(format!(
                "invalid market_reprice.sweep_interval_secs {} (must be within {min_interval}..=86400)",
                self.sweep_interval_secs
            ));
        }
        if !(0..=1_000).contains(&self.undercut_minor) {
            return Err(format!(
                "invalid market_reprice.undercut_minor {} (must be within 0..=1000)",
                self.undercut_minor
            ));
        }
        if !(0..=99).contains(&self.buy_mode_threshold_percent) {
            return Err(format!(
                "invalid market_reprice.buy_mode_threshold_percent {} (must be within 0..=99)",
                self.buy_mode_threshold_percent
            ));
        }
        if !(1..=1_000).contains(&self.buy_mode_min_buy_count) {
            return Err(format!(
                "invalid market_reprice.buy_mode_min_buy_count {} (must be within 1..=1000)",
                self.buy_mode_min_buy_count
            ));
        }
        for (&cur, &floor) in &self.currency_min_floors {
            if !(1..=47).contains(&cur) || !(1..=10_000_000).contains(&floor) {
                return Err(format!(
                    "invalid floor entry {cur}={floor} in market_reprice.currency_min_floors"
                ));
            }
        }
        if !self.enabled {
            return Ok(());
        }
        if is_loopback != is_loopback_parent {
            return Err("market_reprice loopback mode must match parent daemon loopback mode".into());
        }
        if !is_loopback && !self.enable_live_session {
            return Err("live market_reprice requires explicit --enable-live-session".into());
        }
        if !(0..=10_000).contains(&self.min_market_price_usd_cents) {
            return Err(format!(
                "invalid market_reprice.min_market_price_usd_cents {} (must be within 0..=10000)",
                self.min_market_price_usd_cents
            ));
        }
        if !self.dry_run && !self.enable_live_market {
            return Err("non-dry-run market_reprice requires explicit --enable-live-market".into());
        }
        if !self.dry_run && self.currency_min_floors.is_empty() && !self.allow_any_price {
            return Err(
                "non-dry-run market_reprice requires explicit currency_min_floors or allow_any_price=true"
                    .into(),
            );
        }
        Ok(())
    }

    pub fn public_view(&self) -> Value {
        let floors: BTreeMap<String, i64> = self
            .currency_min_floors
            .iter()
            .map(|(k, v)| (k.to_string(), *v))
            .collect();
        json!({
            "enabled": self.enabled,
            "dryRun": self.dry_run,
            "autoConfirm2fa": self.auto_confirm_2fa,
            "minAgeMins": self.min_age_mins,
            "cooldownMins": self.cooldown_mins,
            "minOverpricePercent": self.min_overprice_percent,
            "minOverpriceSteps": self.min_overprice_steps,
            "maxRepricesPerItem": self.max_reprices_per_item,
            "maxRepricesPerSweep": self.max_reprices_per_sweep,
            "sweepIntervalSecs": self.sweep_interval_secs,
            "undercutMinor": self.undercut_minor,
            "buyModeEnabled": self.buy_mode_enabled,
            "buyModeThresholdPercent": self.buy_mode_threshold_percent,
            "buyModeMinBuyCount": self.buy_mode_min_buy_count,
            "currencyMinFloors": floors,
            "allowAnyPrice": self.allow_any_price,
            "stopOnThrottle": self.stop_on_throttle,
            "skipEquipment": self.skip_equipment,
            "minMarketPriceUsdCents": self.min_market_price_usd_cents,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketRepriceSnapshot {
    pub enabled: bool,
    pub dry_run: bool,
    pub sweeps_run: u64,
    pub reprices_succeeded: u64,
    pub reprices_reconciled_sold: u64,
    pub reprices_skipped: u64,
    pub reprices_failed: u64,
    pub last_sweep_at_ms: Option<i64>,
    pub last_candidates: usize,
    pub last_halted_by_throttle: bool,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepriceCandidate {
    pub profile: String,
    pub steam_id: String,
    pub request_id: String,
    pub steam_listing_id: String,
    pub steam_item_id: Option<String>,
    pub market_hash_name: String,
    pub currency: i64,
    pub buyer_fen: i64,
    pub seller_fen: Option<i64>,
    pub updated_at_ms: i64,
    pub prior_reprice_count: u32,
    pub est_overprice_pct: i64,
    pub est_value_usd_cents: i64,
    pub has_valid_identity_secret: bool,
    #[serde(skip)]
    recovery: Option<RepriceRecovery>,
    #[serde(skip)]
    pending_sell: Option<WriteIntentRecord>,
    #[serde(skip)]
    pending_cancel: Option<WriteIntentRecord>,
    #[serde(skip)]
    recovery_last_checked_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RepriceRecovery {
    reprice_request_id: String,
    listing_id: String,
    prior_asset_id: String,
    pre_cancel_asset_ids: Option<BTreeSet<String>>,
    verified_returned_asset_id: Option<String>,
}

fn load_reprice_recovery(
    db: &Path,
    profile: &str,
    request: &str,
    listing: &str,
) -> Result<Option<RepriceRecovery>, String> {
    let receipt = read_market_reprice_cancel_readonly(db, profile, listing)
        .map_err(|e| e.to_string())?
        .and_then(|intent| intent.receipt);
    Ok(receipt
        .filter(|r| r.get("removed") == Some(&Value::Bool(true)))
        .and_then(|r| serde_json::from_value::<RepriceRecovery>(r).ok())
        .filter(|r| {
            r.reprice_request_id == request
                && r.listing_id == listing
                && !r.prior_asset_id.is_empty()
                && (r.pre_cancel_asset_ids.is_some() || r.verified_returned_asset_id.is_some())
        }))
}

fn load_pending_reprice_sell(db: &Path, row: &MarketListingLedgerRecord) -> Result<Option<WriteIntentRecord>, String> {
    let eligible = matches!(row.listing_status.as_str(), "sellitem_dispatched" | "sellitem_unknown")
        || (row.steam_listing_id.is_none()
            && matches!(row.listing_status.as_str(), "awaiting_confirmation" | "unverified_on_mylistings"));
    let Some(asset) = row.steam_item_id.as_deref().filter(|_| eligible) else { return Ok(None) };
    Ok(read_market_reprice_sell_readonly(db, &row.profile, asset)
        .map_err(|e| e.to_string())?
        .filter(|intent| intent.receipt.as_ref().is_some_and(|receipt| {
            receipt["repriceRequestId"].as_str() == Some(row.request_id.as_str())
                && receipt["oldListingId"].as_str().is_some_and(|id| !id.is_empty())
        })))
}

fn load_pending_reprice_cancel(db: &Path, row: &MarketListingLedgerRecord) -> Result<Option<WriteIntentRecord>, String> {
    if row.listing_status != "verified_active" {
        return Ok(None);
    }
    let Some(lid) = row.steam_listing_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let intents = list_in_flight_intents(db, &row.profile).map_err(|e| e.to_string())?;
    Ok(intents.into_iter().find(|intent| {
        intent.op_kind == "market_reprice_cancel"
            && intent.subject_id == lid
            && intent.receipt.as_ref().is_none_or(|receipt| {
                receipt
                    .get("repriceRequestId")
                    .and_then(Value::as_str)
                    .is_none_or(|id| id == row.request_id)
            })
    }))
}

fn clear_unresolved_intent_block_if_clean(
    data_dir: &Path,
    ledger_db: &Path,
    profile: &str,
    loopback_mode: bool,
    audit_note: &str,
    ts: i64,
) {
    let Ok(remaining) = list_in_flight_intents(ledger_db, profile) else {
        return;
    };
    if !remaining.is_empty() {
        return;
    }
    if let Ok(Some(block)) = check_existing_account_block(data_dir, profile, loopback_mode) {
        if block.reason_code == "UNRESOLVED_WRITE_INTENT" {
            let _ = a3_ledger::clear_account_block_with_audit(ledger_db, profile, audit_note, ts);
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepriceItemOutcome {
    pub profile: String,
    pub request_id: String,
    pub old_listing_id: String,
    pub new_listing_id: Option<String>,
    pub old_buyer_fen: i64,
    pub new_buyer_fen: Option<i64>,
    pub status: String,
    pub ok: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketRepriceSweepReport {
    pub ok: bool,
    pub dry_run: bool,
    pub scanned_accounts: usize,
    pub candidates_found: usize,
    pub attempted: usize,
    pub succeeded: usize,
    pub reconciled_sold: usize,
    pub skipped: usize,
    pub failed: usize,
    pub halted_by_throttle: bool,
    pub halted_by_shutdown: bool,
    pub items: Vec<RepriceItemOutcome>,
    pub ledger_errors: Vec<String>,
}

/// Discovers stale/overpriced `verified_active` listings eligible for conservative auto-reprice.
pub fn discover_reprice_candidates(
    cfg: &MarketRepriceConfig,
    ts_ms: i64,
    loopback_mode: bool,
) -> std::result::Result<(Vec<RepriceCandidate>, usize, Vec<String>), String> {
    let data_dir = guard_data_dir(&cfg.data_dir)?;
    let mut disabled_profiles = BTreeSet::new();
    let mut active_pool_profiles = BTreeSet::new();
    let mut profiles_with_valid_identity_secret = BTreeSet::new();
    let mut ledger_errors = Vec::new();
    if !loopback_mode {
        let accounts = list_pool_accounts_readonly(&data_dir)
            .map_err(|e| format!("failed to read accounts store for reprice (fail-closed): {e}"))?;
        for a in accounts {
            if a.disabled {
                disabled_profiles.insert(a.profile.clone());
            } else {
                active_pool_profiles.insert(a.profile.clone());
                if a.identity_secret
                    .as_deref()
                    .is_some_and(|s| validate_identity_secret_b64(s).is_ok())
                {
                    profiles_with_valid_identity_secret.insert(a.profile.clone());
                }
            }
        }
    }

    // Load local USD baselines (A3 + BoS + DKO, keyed by (app_id, hash_name)) + cached FX snapshot
    // for zero-Steam-call pre-filtering & priority sorting without cross-game name collisions.
    let fx_snap = load_cached_fx_snapshot(&data_dir);
    let mut baseline_by_hash: BTreeMap<(u32, String), (i64, i64)> = BTreeMap::new(); // (app_id, hash) -> (currency, lowest_minor)
    for (app_id, max_age_ms) in [
        (
            a3_market::A3_STEAM_APP_ID,
            DEFAULT_BASELINE_MAX_AGE_MS,
        ),
        (
            a3_market::BOS_STEAM_APP_ID,
            crate::daemon::NON_A3_EXPORT_BASELINE_MAX_AGE_MS,
        ),
        (
            a3_market::DKO_STEAM_APP_ID,
            crate::daemon::NON_A3_EXPORT_BASELINE_MAX_AGE_MS,
        ),
    ] {
        let prices_db = platform_pool::pool_types::market_prices_db_path_for_app(
            &data_dir,
            app_id,
            loopback_mode,
        );
        if check_regular_db_file(&prices_db).unwrap_or(false) {
            if let Ok(rows) = load_fresh_baselines(&prices_db, 1, ts_ms, max_age_ms) {
                for b in rows {
                    if b.latest_lowest_minor > 0 {
                        baseline_by_hash
                            .insert((app_id, b.hash_name), (b.currency_id, b.latest_lowest_minor));
                    }
                }
            }
        }
    }

    let bucket = if loopback_mode {
        "loopback-accounts"
    } else {
        "accounts"
    };
    let bucket_dir = data_dir.join(bucket);
    match std::fs::symlink_metadata(&bucket_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(format!("ledger bucket {} is not a directory", bucket_dir.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0, ledger_errors)),
        Err(e) => return Err(format!("failed to stat {}: {e}", bucket_dir.display())),
    }

    let min_age_ms = (cfg.min_age_mins as i64).saturating_mul(60_000);
    let cooldown_ms = (cfg.cooldown_mins as i64).saturating_mul(60_000);
    let prefilter_pct = (cfg.min_overprice_percent / 2).max(1);
    let mut scanned_accounts = 0usize;
    let mut candidates = Vec::new();

    let rd = std::fs::read_dir(&bucket_dir)
        .map_err(|e| format!("failed to scan {}: {e}", bucket_dir.display()))?;
    for entry_res in rd {
        let Ok(entry) = entry_res else { continue };
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok((canonical, steam_id)) = canonicalize_account_identity(&name, None) else {
            continue;
        };
        if let Some(ref allowed) = cfg.allowed_profiles {
            if !allowed.contains(&canonical) {
                continue;
            }
        }
        scanned_accounts += 1;
        if disabled_profiles.contains(&canonical) {
            continue;
        }
        if !loopback_mode && !active_pool_profiles.contains(&canonical) {
            continue;
        }
        let Ok(db_path) = account_ledger_path_for_mode(&data_dir, &canonical, loopback_mode) else {
            continue;
        };
        if !check_regular_db_file(&db_path).unwrap_or(false) {
            continue;
        }
        let blocked = match check_existing_account_block(&data_dir, &canonical, loopback_mode) {
            Ok(block) => block.is_some(),
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical} reprice block read: {e}")));
                continue;
            }
        };

        let wallet_cache = get_account_wallet_cache_readonly(&db_path, &canonical)
            .ok()
            .flatten();
        let meta_map: BTreeMap<String, MarketRepriceMetaRecord> =
            list_market_reprice_meta_readonly(&db_path, Some(&canonical))
                .unwrap_or_default()
                .into_iter()
                .map(|m| (m.request_id.clone(), m))
                .collect();

        let rows = match list_market_listings_readonly(&db_path, Some(&canonical)) {
            Ok(r) => r,
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical} reprice read: {e}")));
                continue;
            }
        };

        let recovering_hashes: BTreeSet<String> = rows.iter().filter(|row| row.listing_status == "reprice_relisting")
            .filter_map(|row| row.market_hash_name.clone()).collect();
        for row in rows {
            let resuming = row.listing_status == "reprice_relisting";
            let pending_sell = match load_pending_reprice_sell(&db_path, &row) {
                Ok(pending) => pending,
                Err(e) => {
                    ledger_errors.push(sanitize_public_error(&format!("{canonical} reprice sell readback: {e}")));
                    continue;
                }
            };
            let pending_cancel = match load_pending_reprice_cancel(&db_path, &row) {
                Ok(pending) => pending,
                Err(e) => {
                    ledger_errors.push(sanitize_public_error(&format!("{canonical} reprice cancel readback: {e}")));
                    continue;
                }
            };
            let continuing = resuming || pending_sell.is_some() || pending_cancel.is_some();
            if (blocked && pending_sell.is_none() && pending_cancel.is_none())
                || (!continuing && (row.listing_status != "verified_active" || !row.verified_on_mylistings))
            {
                continue;
            }
            let (Some(lid), Some(hash), Some(cur), Some(buyer_fen)) = (
                pending_sell.as_ref().and_then(|intent| intent.receipt.as_ref())
                    .and_then(|receipt| receipt["oldListingId"].as_str()).or(row.steam_listing_id.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                row.market_hash_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                row.currency,
                row.buyer_fen.filter(|&v| v > 0),
            ) else {
                continue;
            };
            let recovery = if resuming {
                match load_reprice_recovery(&db_path, &canonical, &row.request_id, lid) {
                    Ok(Some(recovery)) => Some(recovery),
                    Ok(None) => continue,
                    Err(e) => {
                        ledger_errors.push(sanitize_public_error(&format!("{canonical} reprice recovery: {e}")));
                        continue;
                    }
                }
            } else {
                None
            };
            if !continuing && cfg.skip_equipment && row.asset_kind.eq_ignore_ascii_case("equipment") {
                continue;
            }
            if !continuing && (recovering_hashes.contains(hash) || ts_ms.saturating_sub(row.updated_at_ms) < min_age_ms) {
                continue;
            }
            let prior_meta = meta_map.get(&row.request_id);
            let prior_count = prior_meta.map(|m| m.reprice_count).unwrap_or(0);
            if !continuing && prior_count >= cfg.max_reprices_per_item {
                continue;
            }
            if let Some(m) = prior_meta {
                if !continuing && ts_ms.saturating_sub(m.last_checked_at_ms) < cooldown_ms {
                    continue;
                }
            }

            // Pre-skip listings already sitting at their wallet's physical Steam minimum (e.g. UYU 300).
            if let Some(ref wc) = wallet_cache {
                if wc.currency == cur {
                    if let (Some(mmin), Some(inc)) = (wc.market_minimum, wc.currency_increment) {
                        let physical_floor = mmin.max(inc).saturating_mul(3);
                        if !continuing && buyer_fen <= physical_floor {
                            continue;
                        }
                    }
                }
            } else if !continuing && cur == 41 && buyer_fen <= 300 {
                continue;
            }

            // Pre-filter using local A3 USD baselines + FX cache ONLY for A3 rows so non-A3
            // games (e.g. BoS) with colliding item names are never skipped by A3 prices.
            let row_app_id = crate::price_refresh::resolve_supported_app_id_for_asset_kind(
                &row.asset_kind,
            )
            .unwrap_or(0);
            if row_app_id == 0 {
                continue;
            }
            let mut est_overprice_pct = 0i64;
            let mut est_value_usd_cents = 0i64;
            if let Some(&(base_cur, base_lowest)) =
                baseline_by_hash.get(&(row_app_id, hash.to_string()))
            {
                est_value_usd_cents = if base_cur == 1 {
                    base_lowest
                } else {
                    convert_minor_between_currencies(base_lowest, base_cur, 1, fx_snap.as_ref())
                        .unwrap_or(0)
                };
                if row_app_id == a3_market::A3_STEAM_APP_ID {
                    if let Some(est_lowest_in_cur) = convert_minor_between_currencies(
                        base_lowest,
                        base_cur,
                        cur,
                        fx_snap.as_ref(),
                    )
                    .filter(|&v| v > 0)
                    {
                        est_overprice_pct = buyer_fen
                            .saturating_sub(est_lowest_in_cur)
                            .saturating_mul(100)
                            / est_lowest_in_cur;
                        if !continuing && est_overprice_pct < prefilter_pct {
                            continue;
                        }
                    }
                }
            }
            if est_value_usd_cents == 0 {
                est_value_usd_cents = if cur == 1 {
                    buyer_fen
                } else {
                    convert_minor_between_currencies(buyer_fen, cur, 1, fx_snap.as_ref())
                        .unwrap_or(0)
                };
            }
            if !continuing
                && cfg.min_market_price_usd_cents > 0
                && est_value_usd_cents > 0
                && est_value_usd_cents < cfg.min_market_price_usd_cents
            {
                continue;
            }

            candidates.push(RepriceCandidate {
                profile: canonical.clone(),
                steam_id: steam_id.clone(),
                request_id: row.request_id,
                steam_listing_id: lid.to_string(),
                steam_item_id: row.steam_item_id,
                market_hash_name: hash.to_string(),
                currency: cur,
                buyer_fen,
                seller_fen: row.seller_fen,
                updated_at_ms: row.updated_at_ms,
                prior_reprice_count: prior_count,
                est_overprice_pct,
                est_value_usd_cents,
                recovery,
                pending_sell,
                pending_cancel,
                recovery_last_checked_at_ms: prior_meta.filter(|m| continuing && m.last_checked_at_ms >= row.updated_at_ms)
                    .map(|m| m.last_checked_at_ms),
                has_valid_identity_secret: if loopback_mode {
                    cfg.fixture_identity_secret
                        .as_deref()
                        .is_some_and(|s| validate_identity_secret_b64(s).is_ok())
                } else {
                    profiles_with_valid_identity_secret.contains(&canonical)
                },
            });
        }
    }

    // Recovery intents first; among regular active listings prioritize highest estimated USD value
    // (e.g. Mythic Egg / rare monsters ahead of low-value items), then highest overprice %, then oldest.
    let priority = |c: &RepriceCandidate| {
        let resuming = c.recovery.is_some() || c.pending_sell.is_some() || c.pending_cancel.is_some();
        if !resuming { 1 } else if c.recovery_last_checked_at_ms.is_some() { 2 } else { 0 }
    };
    candidates.sort_by(|a, b| {
        priority(a).cmp(&priority(b))
            .then_with(|| a.recovery_last_checked_at_ms.cmp(&b.recovery_last_checked_at_ms))
            .then_with(|| b.est_value_usd_cents.cmp(&a.est_value_usd_cents))
            .then_with(|| b.est_overprice_pct.cmp(&a.est_overprice_pct))
            .then_with(|| a.updated_at_ms.cmp(&b.updated_at_ms))
            .then_with(|| a.profile.cmp(&b.profile))
            .then_with(|| a.request_id.cmp(&b.request_id))
    });

    Ok((candidates, scanned_accounts, ledger_errors))
}

fn record_reprice_meta_check(
    ledger_db: &Path,
    cand: &RepriceCandidate,
    increment_count: bool,
    reason: &str,
    ts: i64,
) {
    let existing = list_market_reprice_meta_readonly(ledger_db, Some(&cand.profile))
        .ok()
        .and_then(|rows| rows.into_iter().find(|r| r.request_id == cand.request_id));
    let prev_count = existing
        .as_ref()
        .map(|m| m.reprice_count)
        .unwrap_or(cand.prior_reprice_count);
    let prev_repriced_at = existing.as_ref().map(|m| m.last_repriced_at_ms).unwrap_or(0);
    let _ = upsert_market_reprice_meta(
        ledger_db,
        &MarketRepriceMetaRecord {
            request_id: cand.request_id.clone(),
            profile: cand.profile.clone(),
            reprice_count: if increment_count {
                prev_count.saturating_add(1)
            } else {
                prev_count
            },
            last_repriced_at_ms: if increment_count { ts } else { prev_repriced_at },
            last_checked_at_ms: ts,
            last_reason: Some(reason.to_string()),
            updated_at_ms: ts,
        },
    );
}

async fn reprice_single_candidate(
    cfg: &MarketRepriceConfig,
    cand: &RepriceCandidate,
    loopback_mode: bool,
    gate: &SteamRequestGate,
    stop_rx: &Option<watch::Receiver<bool>>,
) -> RepriceItemOutcome {
    let mut outcome = RepriceItemOutcome {
        profile: cand.profile.clone(),
        request_id: cand.request_id.clone(),
        old_listing_id: cand.steam_listing_id.clone(),
        new_listing_id: None,
        old_buyer_fen: cand.buyer_fen,
        new_buyer_fen: None,
        status: "failed".into(),
        ok: false,
        error: None,
    };

    let data_dir = match guard_data_dir(&cfg.data_dir) {
        Ok(d) => d,
        Err(e) => {
            outcome.error = Some(sanitize_public_error(&e));
            return outcome;
        }
    };
    if !loopback_mode {
        if let Err(e) = ensure_steam_id_not_disabled_in_pool(&data_dir, &cand.steam_id) {
            outcome.status = "skipped".into();
            outcome.ok = true;
            outcome.error = Some(sanitize_public_error(&e));
            return outcome;
        }
    }
    let ledger_db = match account_ledger_path_for_mode(&data_dir, &cand.profile, loopback_mode) {
        Ok(p) => p,
        Err(e) => {
            outcome.error = Some(sanitize_public_error(&e));
            return outcome;
        }
    };
    let Some(acct_dir) = ledger_db.parent() else {
        outcome.error = Some("invalid account ledger dir".into());
        return outcome;
    };
    let _market_lock = match acquire_exclusive_lock_file(acct_dir, "market.lock") {
        Ok(l) => l,
        Err(e) => {
            outcome.status = "skipped".into();
            outcome.ok = true;
            outcome.error = Some(sanitize_public_error(&e));
            return outcome;
        }
    };

    let pending_sell = cand.pending_sell.as_ref();
    let pending_cancel = cand.pending_cancel.as_ref();
    let reconciling_intent = pending_sell.is_some() || pending_cancel.is_some();
    if !reconciling_intent {
        match check_existing_account_block(&data_dir, &cand.profile, loopback_mode) {
            Ok(Some(_)) => {
                outcome.status = "skipped".into();
                outcome.ok = true;
                outcome.error = Some("account is blocked".into());
                return outcome;
            }
            Ok(None) => {}
            Err(e) => {
                outcome.status = "failed".into();
                outcome.ok = false;
                outcome.error = Some(sanitize_public_error(&format!(
                    "failed to re-check account block under market.lock (fail-closed): {e}"
                )));
                return outcome;
            }
        }
    }
    // Per-subject unresolved-intent guard: only block this listing if an unresolved intent targets
    // the same listing/asset/request (except the exact cancel intent currently being resumed), so
    // one stuck asset never bricks repricing on unrelated active listings of the same account.
    if pending_sell.is_none() {
        let intents = match list_unresolved_market_write_intents_readonly(&ledger_db, &cand.profile) {
            Ok(intents) => intents,
            Err(e) => {
                outcome.error = Some(sanitize_public_error(&e.to_string()));
                return outcome;
            }
        };
        if let Some(conflict) = intents.into_iter().find(|r| {
            let is_resumed_cancel = pending_cancel.is_some_and(|pc| pc.request_id == r.request_id);
            if is_resumed_cancel {
                return false;
            }
            let subj = r.subject_id.trim();
            let req = r.request_id.trim();
            subj == cand.steam_listing_id
                || subj == cand.request_id
                || cand
                    .steam_item_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_some_and(|aid| subj == aid)
                || req == cand.request_id
                || req.ends_with(&format!(":{}", cand.steam_listing_id))
        }) {
            outcome.error = Some(format!(
                "UNRESOLVED_WRITE_INTENT: {} on {}",
                conflict.op_kind, conflict.subject_id
            ));
            return outcome;
        }
    }

    // Re-read authoritative ledger row under market.lock before touching network.
    let resuming = cand.recovery.is_some();
    let expected_status = if resuming { "reprice_relisting" } else { "verified_active" };
    let (mut ledger_rec, overlapping_recovery): (MarketListingLedgerRecord, bool) =
        match list_market_listings(&ledger_db, &cand.profile) {
            Ok(rows) => {
              let overlapping = rows.iter().any(|r| r.request_id != cand.request_id
                  && r.listing_status == "reprice_relisting"
                  && r.market_hash_name.as_deref() == Some(cand.market_hash_name.as_str()));
              match rows.into_iter().find(|r| r.request_id == cand.request_id) {
                Some(r)
                    if pending_sell.is_some() || (r.listing_status == expected_status
                        && r.steam_listing_id.as_deref() == Some(cand.steam_listing_id.as_str())) =>
                {
                    (r, overlapping)
                }
                _ => {
                    outcome.status = "skipped".into();
                    outcome.ok = true;
                    return outcome;
                }
              }
            }
            Err(e) => {
                outcome.error = Some(sanitize_public_error(&e.to_string()));
                return outcome;
            }
        };
    if overlapping_recovery && !resuming && pending_sell.is_none() {
        outcome.status = "skipped".into();
        outcome.ok = true;
        return outcome;
    }
    if let Some(intent) = pending_sell {
        match load_pending_reprice_sell(&ledger_db, &ledger_rec) {
            Ok(Some(current)) if current.request_id == intent.request_id => {}
            Ok(_) => {
                outcome.status = "skipped".into();
                outcome.ok = true;
                return outcome;
            }
            Err(e) => {
                outcome.error = Some(sanitize_public_error(&e));
                return outcome;
            }
        }
    }
    if let Some(intent) = pending_cancel {
        match load_pending_reprice_cancel(&ledger_db, &ledger_rec) {
            Ok(Some(current)) if current.request_id == intent.request_id => {}
            Ok(_) => {
                outcome.status = "skipped".into();
                outcome.ok = true;
                return outcome;
            }
            Err(e) => {
                outcome.error = Some(sanitize_public_error(&e));
                return outcome;
            }
        }
    }
    if let Some(expected) = &cand.recovery {
        match load_reprice_recovery(&ledger_db, &cand.profile, &cand.request_id, &cand.steam_listing_id) {
            Ok(Some(actual)) if actual == *expected => {}
            Ok(_) => {
                outcome.status = "skipped".into();
                outcome.ok = true;
                return outcome;
            }
            Err(e) => {
                outcome.error = Some(sanitize_public_error(&e));
                return outcome;
            }
        }
    }

    // Resolve bound proxy / isolated Mihomo
    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut clash_group_id: Option<String> = None;
    let mut _resident_group_lease = None;
    let proxy = if loopback_mode {
        ProxySpec::Direct
    } else {
        match resolve_account_proxy_binding(&data_dir, &cand.steam_id) {
            AccountProxyBindingResolution::Direct => ProxySpec::Direct,
            AccountProxyBindingResolution::ManualProxy(spec) => spec,
            AccountProxyBindingResolution::ClashSelector(sel) => {
                match crate::price_refresh::resolve_market_clash_proxy_or_spawn(
                    &data_dir,
                    &sel,
                    cfg.clash_config.as_deref(),
                    cfg.allow_insecure_tls,
                    &mihomo_pool,
                    "reprice",
                )
                .await
                {
                    Ok((spec, gid, lease)) => {
                        clash_group_id = gid;
                        _resident_group_lease = lease;
                        spec
                    }
                    Err(e) => {
                        outcome.error = Some(sanitize_public_error(&e));
                        return outcome;
                    }
                }
            }
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                outcome.error = Some(sanitize_public_error(&format!("proxy invalid: {reason}")));
                return outcome;
            }
            AccountProxyBindingResolution::Unbound => {
                outcome.error = Some("account has no bound proxy".into());
                return outcome;
            }
        }
    };

    let comm_origin = cfg.loopback_community_origin.as_deref();
    let api_origin = cfg.loopback_steam_api_origin.as_deref();

    let exec_res: std::result::Result<(), String> = async {
        // 1. Obtain fresh Steam Community web cookies + identity_secret (and immediately disconnect CM).
        let (wc, identity_secret_opt) = if loopback_mode {
            let hdr = cfg
                .fixture_cookies_header
                .clone()
                .ok_or_else(|| "loopback reprice requires fixture_cookies_header".to_string())?;
            let sid = cfg
                .fixture_session_id
                .clone()
                .ok_or_else(|| "loopback reprice requires fixture_session_id".to_string())?;
            (
                SteamWebCookies {
                    session_id: sid,
                    steam_login_secure: format!("{}%7C%7Cfixture", cand.steam_id),
                    cookies_header: hdr,
                    session_generation: "loopback-reprice".into(),
                    network_revision: 1,
                },
                cfg.fixture_identity_secret.clone(),
            )
        } else {
            let cred = load_credential_from_pool(&data_dir, &cand.steam_id)?;
            let wc = crate::price_refresh::acquire_market_web_cookies(
                &data_dir,
                &cand.steam_id,
                &cred,
                &proxy,
                cfg.steamkit_exe.as_deref(),
                stop_rx.as_ref(),
                "reprice",
            )
            .await?;
            (wc, cred.identity_secret.clone())
        };

        let cand_app_id = crate::price_refresh::resolve_supported_app_id_for_asset_kind(
            &ledger_rec.asset_kind,
        )?;
        let session_kind = if comm_origin.is_some() {
            a3_market::community::CommunitySessionKind::Fixture
        } else {
            a3_market::community::CommunitySessionKind::Live
        };

        if let Some(intent) = pending_sell {
            use crate::sellitem_readback::{observe_unknown_sell, ReadbackObservation};
            let expected = ExpectedListingOrder {
                app_id: cand_app_id,
                steam_id: cand.steam_id.clone(),
                asset_id: intent.subject_id.clone(),
                hash: cand.market_hash_name.clone(),
                amount: 1,
                seller_fen: ledger_rec.seller_fen.ok_or("missing dispatched seller price")?,
                steam_fee_fen: ledger_rec.fee_fen.ok_or("missing dispatched fee total")?,
                publisher_fee_fen: 0,
                currency: cand.currency,
                listing_id: ledger_rec.steam_listing_id.clone(),
            };
            let observed = observe_unknown_sell(
                &expected,
                intent.created_at_ms,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
            .await;
            let ts = now_ms();
            let (id, status, sale_rec) = match observed {
                ReadbackObservation::Active { listing_id } => {
                    ledger_rec.steam_listing_id = Some(listing_id.clone());
                    ledger_rec.listing_status = "verified_active".into();
                    ledger_rec.confirmation_state = Some("approved".into());
                    ledger_rec.verified_on_mylistings = true;
                    ledger_rec.last_error = None;
                    ledger_rec.updated_at_ms = ts;
                    (listing_id, "repriced_active", None)
                }
                ReadbackObservation::Sold { listing_id, sale } => {
                    let srec = market_sale_record(&ledger_rec.profile, &sale, ts);
                    if let (Some(buyer), Some(fee)) = (sale.buyer_fen, sale.fee_fen) {
                        ledger_rec.buyer_fen = Some(buyer);
                        ledger_rec.fee_fen = Some(fee);
                    }
                    ledger_rec.seller_fen = Some(sale.seller_fen);
                    ledger_rec.steam_listing_id = Some(listing_id.clone());
                    ledger_rec.listing_status = "verified_sold".into();
                    ledger_rec.confirmation_state = Some("approved".into());
                    ledger_rec.verified_on_mylistings = false;
                    ledger_rec.last_error = None;
                    ledger_rec.updated_at_ms = ts;
                    (listing_id, "repriced_sold", Some(srec))
                }
                ReadbackObservation::AwaitingConfirmation { listing_id } => {
                    ledger_rec.steam_listing_id = Some(listing_id.clone());
                    ledger_rec.listing_status = "awaiting_confirmation".into();
                    ledger_rec.confirmation_state = Some("pending".into());
                    ledger_rec.verified_on_mylistings = false;
                    ledger_rec.last_error = None;
                    ledger_rec.updated_at_ms = ts;
                    (listing_id, "awaiting_confirmation", None)
                }
                ReadbackObservation::Unknown => {
                    return Err("dispatched reprice sellitem still has no Steam evidence".into());
                }
            };
            commit_market_reprice_sell_with_sale(
                &ledger_db,
                &intent.request_id,
                &ledger_rec,
                sale_rec.as_ref(),
                &json!({"observedStatus": ledger_rec.listing_status, "listingId": id}),
                ts,
            )
            .map_err(|e| e.to_string())?;
            outcome.new_listing_id = Some(id);
            outcome.new_buyer_fen = ledger_rec.buyer_fen;
            outcome.status = status.into();
            outcome.ok = true;
            record_reprice_meta_check(&ledger_db, cand, true, status, now_ms());
            return Ok(());
        }

        if let Some(intent) = pending_cancel {
            // Strictly read-only Steam verification for an unknown in-flight `market_reprice_cancel`
            // (never re-fires `removelisting`): settles via authoritative `mylistings` / `myhistory`
            // / `inventory` evidence and lifts `UNRESOLVED_WRITE_INTENT` only when zero intents remain.
            let ls = read_listings(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
                .await
                .map_err(|e| format!("reprice cancel readback read_listings failed: {e}"))?;
            if ls
                .listings
                .iter()
                .any(|r| r.listing_id == cand.steam_listing_id && r.state == "listed")
            {
                let ts = now_ms();
                abort_write_intent(
                    &ledger_db,
                    &intent.request_id,
                    None,
                    &json!({
                        "reconciled": "still_listed_on_mylistings",
                        "listingId": cand.steam_listing_id,
                    }),
                    ts,
                )
                .map_err(|e| format!("abort reprice cancel intent failed: {e}"))?;
                ledger_rec.last_error = None;
                ledger_rec.updated_at_ms = ts;
                let _ = upsert_market_listing(&ledger_db, &ledger_rec);
                clear_unresolved_intent_block_if_clean(
                    &data_dir,
                    &ledger_db,
                    &cand.profile,
                    loopback_mode,
                    &format!(
                        "auto-reconciled market_reprice_cancel {}: Steam mylistings confirms listing {} still active",
                        intent.request_id, cand.steam_listing_id
                    ),
                    ts,
                );
                outcome.status = "reconciled_cancel_still_active".into();
                outcome.ok = true;
                record_reprice_meta_check(&ledger_db, cand, false, "reconciled_cancel_still_active", ts);
                return Ok(());
            }
            if !ls.complete || ls.listings.iter().any(|r| r.listing_id == cand.steam_listing_id) {
                return Err(
                    "in-flight market_reprice_cancel could not verify listing absence (mylistings incomplete or non-listed)"
                        .into(),
                );
            }
            let sales =
                read_recent_market_sales(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
                    .await
                    .map_err(|e| format!("reprice cancel readback history failed: {e}"))?;
            if sales.iter().any(|s| s.listing_id == cand.steam_listing_id) {
                let ts = now_ms();
                let _ = persist_myhistory_sales_to_ledger(
                    &ledger_db,
                    &cand.profile,
                    &cand.steam_id,
                    &sales,
                    ts,
                );
                abort_write_intent(
                    &ledger_db,
                    &intent.request_id,
                    None,
                    &json!({
                        "reconciled": "sold_on_myhistory",
                        "listingId": cand.steam_listing_id,
                    }),
                    ts,
                )
                .map_err(|e| format!("abort sold reprice cancel intent failed: {e}"))?;
                clear_unresolved_intent_block_if_clean(
                    &data_dir,
                    &ledger_db,
                    &cand.profile,
                    loopback_mode,
                    &format!(
                        "auto-reconciled market_reprice_cancel {}: Steam myhistory confirms listing {} sold",
                        intent.request_id, cand.steam_listing_id
                    ),
                    ts,
                );
                outcome.status = "reconciled_sold".into();
                outcome.ok = true;
                record_reprice_meta_check(&ledger_db, cand, false, "reconciled_sold", ts);
                return Ok(());
            }
            let inv = a3_market::read_inventory_for_app_with_session(
                session_kind,
                cand_app_id,
                &cand.steam_id,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
                .await
                .map_err(|e| format!("reprice cancel readback inventory failed: {e}"))?;
            if !inv.complete {
                return Err("reprice cancel readback inventory incomplete (fail-closed)".into());
            }
            let prior_id = intent
                .receipt
                .as_ref()
                .and_then(|r| r.get("priorAssetId"))
                .and_then(Value::as_str)
                .or(cand.steam_item_id.as_deref())
                .unwrap_or_default();
            let pre_ids: BTreeSet<String> = intent
                .receipt
                .as_ref()
                .and_then(|r| r.get("preCancelAssetIds"))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let exact_match = !prior_id.is_empty()
                && inv
                    .assets
                    .iter()
                    .any(|a| a.assetid == prior_id && a.marketable && a.hash == cand.market_hash_name);
            let new_matches = inv
                .assets
                .iter()
                .filter(|a| {
                    a.marketable
                        && a.hash == cand.market_hash_name
                        && !pre_ids.contains(&a.assetid)
                })
                .count();
            if exact_match || new_matches == 1 {
                let ts = now_ms();
                commit_market_reprice_cancel(&ledger_db, &intent.request_id, &cand.request_id, ts)
                    .map_err(|e| format!("commit reconciled cancel intent failed: {e}"))?;
                clear_unresolved_intent_block_if_clean(
                    &data_dir,
                    &ledger_db,
                    &cand.profile,
                    loopback_mode,
                    &format!(
                        "auto-reconciled market_reprice_cancel {}: asset returned to Steam inventory; queued for relist",
                        intent.request_id
                    ),
                    ts,
                );
                outcome.status = "reconciled_cancel_removed".into();
                outcome.ok = true;
                record_reprice_meta_check(&ledger_db, cand, false, "reconciled_cancel_removed", ts);
                return Ok(());
            }
            return Err(
                "in-flight market_reprice_cancel still lacks authoritative Steam evidence (fail-closed)"
                    .into(),
            );
        }

        // 2. Read & preflight-verify wallet profile, persisting account_wallet_cache.
        // Note: before cancelling an active listing, the account's AppID 5045040 inventory may
        // temporarily hold 0 items (so Steam omits `g_rgAppContextData["5045040"]`). We run
        // `verify_wallet_for_preflight` here, and re-verify strictly with `verify_wallet_for_listing`
        // right after the cancelled item returns to inventory (Step 7b) before calling `sellitem`.
        let wp = a3_market::read_wallet_profile_for_app_with_session(
            session_kind,
            cand_app_id,
            &cand.steam_id,
            &wc.cookies_header,
            &proxy,
            gate,
            comm_origin,
        )
            .await
            .map_err(|e| format!("read_wallet_profile failed: {e}"))?;
        let vw = verify_wallet_for_preflight(&wp)
            .map_err(|e| format!("wallet preflight verify failed: {e}"))?;
        let _ = upsert_account_wallet_cache(
            &ledger_db,
            &AccountWalletCacheRecord {
                profile: cand.profile.clone(),
                steam_id: cand.steam_id.clone(),
                currency: vw.currency,
                market_minimum: Some(vw.market_minimum),
                currency_increment: Some(vw.currency_increment),
                balance_minor: wp.balance_minor,
                delayed_balance_minor: wp.delayed_balance_minor,
                updated_at_ms: now_ms(),
            },
        );
        if vw.currency != cand.currency {
            record_reprice_meta_check(&ledger_db, cand, false, "wallet_currency_mismatch", now_ms());
            outcome.status = "skipped".into();
            outcome.ok = true;
            return Ok(());
        }

        // 3. Verify the listing is STILL active on `/market/mylistings/`; if gone, reconcile sold via `/market/myhistory/`.
        let ls = read_listings(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
            .await
            .map_err(|e| format!("read_listings failed: {e}"))?;
        let active_rec = ls
            .listings
            .iter()
            .find(|r| {
                r.listing_id == cand.steam_listing_id
                    && r.appid == i64::from(cand_app_id)
                    && r.state == "listed"
            })
            .cloned();
        let mut recovery_sales = Vec::new();
        if resuming {
            if !ls.complete || ls.listings.iter().any(|r| r.listing_id == cand.steam_listing_id) {
                return Err("reprice recovery could not verify that the original listing is absent".into());
            }
            recovery_sales = read_recent_market_sales(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
                .await.map_err(|e| format!("reprice recovery history read failed: {e}"))?;
            if recovery_sales.iter().any(|sale| sale.listing_id == cand.steam_listing_id) {
                persist_myhistory_sales_to_ledger(&ledger_db, &cand.profile, &cand.steam_id, &recovery_sales, now_ms())?;
                outcome.status = "reconciled_sold".into();
                outcome.ok = true;
                return Ok(());
            }
        } else if active_rec.is_none() {
            if let Ok(sales) =
                read_recent_market_sales(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
                    .await
            {
                let ts = now_ms();
                let _ = persist_myhistory_sales_to_ledger(
                    &ledger_db,
                    &cand.profile,
                    &cand.steam_id,
                    &sales,
                    ts,
                );
                if sales.iter().any(|s| s.listing_id == cand.steam_listing_id) {
                    outcome.status = "reconciled_sold".into();
                    outcome.ok = true;
                    return Ok(());
                }
            }
            record_reprice_meta_check(&ledger_db, cand, false, "not_active_on_mylistings", now_ms());
            outcome.status = "skipped".into();
            outcome.ok = true;
            return Ok(());
        }

        let current_buyer_fen = active_rec.as_ref().map(|r| r.seller_fen.saturating_add(r.fee_fen))
            .filter(|&value| value > 0).unwrap_or(cand.buyer_fen);
        let prior_asset_id = cand.recovery.as_ref().map(|r| r.prior_asset_id.clone())
            .or_else(|| active_rec.as_ref().map(|r| r.assetid.clone()).filter(|id| !id.is_empty()))
            .or_else(|| cand.steam_item_id.clone()).ok_or("missing original Steam asset ID")?;

        // 4. Single-shot orderbook quote & target price BEFORE canceling anything!
        let book = a3_market::read_order_book_for_app_with_session(
            session_kind,
            cand_app_id,
            &cand.steam_id,
            &cand.market_hash_name,
            vw.currency,
            &wc.cookies_header,
            &proxy,
            gate,
            comm_origin,
        )
        .await
        .map_err(|e| format!("read_order_book failed: {e}"))?;
        let Some(lowest) = book.sell_fen else {
            record_reprice_meta_check(&ledger_db, cand, false, "orderbook_no_sell_orders", now_ms());
            outcome.status = "skipped".into();
            outcome.ok = true;
            return Ok(());
        };

        let min_valid_buyer = wallet_min_valid_buyer_minor(&vw);
        let effective_min_buyer = if let Some(&explicit) = cfg.currency_min_floors.get(&vw.currency) {
            explicit.max(min_valid_buyer)
        } else if cfg.allow_any_price {
            min_valid_buyer
        } else {
            return Err(format!(
                "UNCONFIGURED_CURRENCY_FLOOR: currency={} not configured for reprice",
                vw.currency
            ));
        };

        let build_rule = |buy_mode_enabled: bool| ListingPricingRule {
            underprice_price: format_minor_units(cfg.undercut_minor),
            buy_mode_enabled,
            buy_mode_threshold_percent: cfg.buy_mode_threshold_percent,
            buy_mode_min_buy_count: cfg.buy_mode_min_buy_count,
            min_buyer_price: if vw.currency == 23 {
                format_minor_units(effective_min_buyer)
            } else {
                "0".into()
            },
            ..ListingPricingRule::default()
        };
        let rule = build_rule(cfg.buy_mode_enabled);
        let decision = match compute_target_buyer_fen(&book, &rule, &vw, None, now_ms()) {
            Ok(dec)
                if dec.method == "buyOrder"
                    && dec.buyer_fen < effective_min_buyer
                    && lowest >= effective_min_buyer =>
            {
                compute_target_buyer_fen(&book, &build_rule(false), &vw, None, now_ms())
                    .map_err(|e| format!("reprice pricing rejected: {e}"))?
            }
            Err(a3_market::ListingError::BelowFloor { .. })
                if cfg.buy_mode_enabled && lowest >= effective_min_buyer =>
            {
                compute_target_buyer_fen(&book, &build_rule(false), &vw, None, now_ms())
                    .map_err(|e| format!("reprice pricing rejected: {e}"))?
            }
            Ok(dec) => dec,
            Err(e) => {
                record_reprice_meta_check(&ledger_db, cand, false, &format!("pricing_skip:{e}"), now_ms());
                outcome.status = "skipped".into();
                outcome.ok = true;
                return Ok(());
            }
        };
        let initial_quote = fee_quote(decision.buyer_fen, &vw)
            .map_err(|e| format!("reprice fee_quote failed: {e}"))?;
        let (quote, pricing_method) = if decision.method == "buyOrder"
            && initial_quote.buyer_fen < effective_min_buyer
            && lowest >= effective_min_buyer
        {
            let fb_dec = compute_target_buyer_fen(&book, &build_rule(false), &vw, None, now_ms())
                .map_err(|e| format!("reprice fallback pricing rejected: {e}"))?;
            let fb_quote = fee_quote(fb_dec.buyer_fen, &vw)
                .map_err(|e| format!("reprice fallback fee_quote failed: {e}"))?;
            (fb_quote, fb_dec.method)
        } else {
            (initial_quote, decision.method)
        };

        if quote.buyer_fen < effective_min_buyer || (!resuming && quote.buyer_fen >= current_buyer_fen) {
            record_reprice_meta_check(
                &ledger_db,
                cand,
                false,
                "at_floor_or_not_lower",
                now_ms(),
            );
            outcome.status = "skipped".into();
            outcome.ok = true;
            return Ok(());
        }

        let diff_minor = current_buyer_fen.saturating_sub(quote.buyer_fen);
        let overprice_pct = diff_minor.saturating_mul(100) / quote.buyer_fen.max(1);
        let min_step_diff = cfg
            .min_overprice_steps
            .saturating_mul(vw.currency_increment.max(1));
        if !resuming && (overprice_pct < cfg.min_overprice_percent
            || (pricing_method != "buyOrder" && diff_minor < min_step_diff))
        {
            record_reprice_meta_check(
                &ledger_db,
                cand,
                false,
                &format!("below_threshold:diff={diff_minor}:pct={overprice_pct}"),
                now_ms(),
            );
            outcome.status = "skipped".into();
            outcome.ok = true;
            return Ok(());
        }

        outcome.new_buyer_fen = Some(quote.buyer_fen);
        if cfg.dry_run {
            outcome.status = "dry_run_would_reprice".into();
            outcome.ok = true;
            return Ok(());
        }
        let pre_cancel_asset_ids = if let Some(recovery) = &cand.recovery {
            recovery.pre_cancel_asset_ids.clone().unwrap_or_default()
        } else {
            if is_cancelled(stop_rx) {
                return Err("CANCELLED_BY_SHUTDOWN: halted before removelisting".into());
            }
            // Persist the complete pre-cancel comparison set with the write intent.
            let pre_inv = a3_market::read_inventory_for_app_with_session(
                session_kind,
                cand_app_id,
                &cand.steam_id,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
                .await
                .map_err(|e| format!("pre-cancel read_inventory failed: {e}"))?;
            if !pre_inv.complete {
                return Err("pre-cancel inventory snapshot incomplete".into());
            }
            let pre_cancel_asset_ids: BTreeSet<String> = pre_inv
                .assets
                .into_iter()
                .filter(|a| a.hash == cand.market_hash_name)
                .map(|a| a.assetid)
                .collect();

            // 6. Two-phase write intent before `POST /market/removelisting/{listing_id}` (NEVER retries Unknown).
            let cancel_req_id = format!("reprice-cancel-{}-{}", cand.steam_listing_id, Uuid::new_v4());
            let cancel_payload = json!({
                "repriceRequestId": cand.request_id,
                "listingId": cand.steam_listing_id,
                "priorAssetId": prior_asset_id,
                "preCancelAssetIds": pre_cancel_asset_ids,
                "oldBuyerFen": current_buyer_fen,
                "newBuyerFen": quote.buyer_fen,
            });
            match begin_market_reprice_cancel(
                &ledger_db,
                &cand.profile,
                &cand.steam_listing_id,
                &cancel_req_id,
                &payload_hash(&cancel_payload),
                &cancel_payload,
                now_ms(),
            )
            .map_err(|e| format!("begin cancel write_intent failed: {e}"))?
            {
                WriteIntentDecision::New => {}
                WriteIntentDecision::InFlightUnknown(prev) => {
                    return Err(format!(
                        "REPRICE_CANCEL_IN_FLIGHT: prior cancel intent {} is still in_flight",
                        prev.request_id
                    ));
                }
                WriteIntentDecision::AlreadyCommitted(_) => {
                    outcome.status = "skipped".into();
                    outcome.ok = true;
                    return Ok(());
                }
            }

            let cancel_out = submit_cancel_listing(
                &cand.steam_id,
                &wc.session_id,
                &cand.steam_listing_id,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
            .await;
            match cancel_out {
                Ok(CancelListingOutcome::Removed) => {
                    let ts = now_ms();
                    commit_market_reprice_cancel(&ledger_db, &cancel_req_id, &cand.request_id, ts)
                    .map_err(|e| format!("commit cancel write_intent failed: {e}"))?;
                    ledger_rec.listing_status = "reprice_relisting".into();
                    ledger_rec.verified_on_mylistings = false;
                    ledger_rec.confirmation_state = None;
                    ledger_rec.last_error = None;
                    ledger_rec.updated_at_ms = ts;
                }
                Ok(CancelListingOutcome::Rejected { message }) => {
                    let ts = now_ms();
                    let _ = abort_write_intent(
                        &ledger_db,
                        &cancel_req_id,
                        Some(400),
                        &json!({"rejected": message}),
                        ts,
                    );
                    record_reprice_meta_check(&ledger_db, cand, false, &format!("cancel_rejected:{message}"), ts);
                    return Err(format!("removelisting rejected: {message}"));
                }
                Ok(CancelListingOutcome::Unknown { reason }) => {
                    // Leave write_intent `in_flight` fail-closed!
                    ledger_rec.last_error = Some(reason.clone());
                    ledger_rec.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, &ledger_rec);
                    return Err(format!("removelisting unknown (not retried): {reason}"));
                }
                Err(
                    err @ a3_market::listing::ListingError::Community(
                        a3_market::community::CommunityError::Cancelled(_)
                            | a3_market::community::CommunityError::GateThrottled { .. }
                            | a3_market::community::CommunityError::GateTimeout { .. },
                    ),
                ) => {
                    // Aborted before hitting wire -> safe to abort cancel write_intent.
                    let _ = abort_write_intent(
                        &ledger_db,
                        &cancel_req_id,
                        None,
                        &json!({"abortedBeforeSend": err.to_string()}),
                        now_ms(),
                    );
                    return Err(format!("removelisting aborted before dispatch: {err}"));
                }
                Err(e) => {
                    return Err(format!("removelisting failed: {e}"));
                }
            }
            pre_cancel_asset_ids
        };

        // 7. Poll Steam inventory for the returned marketable asset (matching exact prior assetid OR unique new assetid).
        let mut returned_asset: Option<SteamCommunityAsset> = None;
        let verified_returned_id = cand.recovery.as_ref().and_then(|r| r.verified_returned_asset_id.as_deref());
        for attempt in 0..6 {
            if attempt > 0 {
                let wait = if cfg.fast_poll_for_test { 20 } else { 4_000 };
                if sleep_or_cancel(stop_rx, Duration::from_millis(wait)).await {
                    return Err("CANCELLED_BY_SHUTDOWN: halted waiting for returned asset".into());
                }
            }
            let inv = a3_market::read_inventory_for_app_with_session(
                session_kind,
                cand_app_id,
                &cand.steam_id,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
                .await
                .map_err(|e| format!("post-cancel read_inventory failed: {e}"))?;
            if !inv.complete {
                return Err("post-cancel inventory snapshot incomplete".into());
            }
            let matching_hash: Vec<SteamCommunityAsset> = inv
                .assets
                .into_iter()
                .filter(|a| a.marketable && a.amount == "1" && a.hash == cand.market_hash_name)
                .collect();
            let preferred_id = verified_returned_id.unwrap_or(&prior_asset_id);
            if let Some(exact) = matching_hash.iter().find(|a| a.assetid == preferred_id) {
                returned_asset = Some(exact.clone());
                break;
            }
            if verified_returned_id.is_some() || overlapping_recovery {
                continue;
            }
            let newly_returned: Vec<SteamCommunityAsset> = matching_hash
                .into_iter()
                .filter(|a| !pre_cancel_asset_ids.contains(&a.assetid))
                .collect();
            if newly_returned.len() == 1 {
                returned_asset = newly_returned.into_iter().next();
                break;
            } else if newly_returned.len() > 1 {
                return Err(format!(
                    "REPRICE_AMBIGUOUS_RETURNED_ASSET: {} newly returned marketable assets for {}",
                    newly_returned.len(),
                    cand.market_hash_name
                ));
            }
        }
        if returned_asset.is_none() && resuming {
            // Reconcile missing post-cancel asset BEFORE returning REPRICE_RETURN_TIMEOUT:
            // if the item sold right before cancel (or is already active on mylistings), it
            // will never reappear in inventory and would otherwise fail forever on every sweep.
            if let Some(found) = ls.listings.iter().find(|r| {
                r.appid == i64::from(cand_app_id)
                    && r.contextid == "2"
                    && (r.listing_id == cand.steam_listing_id || r.assetid == prior_asset_id)
            }) {
                if found.state == "listed" {
                    let ts = now_ms();
                    ledger_rec.steam_listing_id = Some(found.listing_id.clone());
                    if !found.assetid.trim().is_empty() {
                        ledger_rec.steam_item_id = Some(found.assetid.clone());
                    }
                    ledger_rec.listing_status = "verified_active".into();
                    ledger_rec.confirmation_state = Some("approved".into());
                    ledger_rec.verified_on_mylistings = true;
                    ledger_rec.last_error = None;
                    ledger_rec.updated_at_ms = ts;
                    upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;
                    outcome.status = "reconciled_active".into();
                    outcome.new_listing_id = Some(found.listing_id.clone());
                    outcome.ok = true;
                    return Ok(());
                }
            }
            let sale_floor_ms = ledger_rec
                .created_at_ms
                .min(ledger_rec.updated_at_ms)
                .saturating_sub(120_000);
            let matching_sales: Vec<_> = recovery_sales
                .iter()
                .filter(|sale| {
                    sale.appid == i64::from(cand_app_id)
                        && sale.sold_at_ms >= sale_floor_ms
                        && (sale.listing_id == cand.steam_listing_id
                            || sale.asset_id == prior_asset_id)
                })
                .collect();
            if let [sale] = matching_sales.as_slice() {
                persist_myhistory_sales_to_ledger(
                    &ledger_db,
                    &cand.profile,
                    &cand.steam_id,
                    &recovery_sales,
                    now_ms(),
                )?;
                ledger_rec.steam_listing_id = Some(sale.listing_id.clone());
                ledger_rec.steam_item_id = Some(sale.asset_id.clone());
                ledger_rec.seller_fen = Some(sale.seller_fen);
                if let (Some(buyer), Some(fee)) = (sale.buyer_fen, sale.fee_fen) {
                    ledger_rec.buyer_fen = Some(buyer);
                    ledger_rec.fee_fen = Some(fee);
                }
                ledger_rec.listing_status = "verified_sold".into();
                ledger_rec.verified_on_mylistings = false;
                ledger_rec.last_error = None;
                ledger_rec.updated_at_ms = now_ms();
                upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;
                outcome.status = "reconciled_sold".into();
                outcome.ok = true;
                return Ok(());
            }
            const REPRICE_ABSENT_EXPIRE_MS: i64 = 2 * 3600 * 1000;
            let ts = now_ms();
            if ls.complete
                && ledger_rec.updated_at_ms > 0
                && ts.saturating_sub(ledger_rec.updated_at_ms) >= REPRICE_ABSENT_EXPIRE_MS
            {
                ledger_rec.listing_status = "unresolved_expired".into();
                ledger_rec.verified_on_mylistings = false;
                ledger_rec.last_error = Some(
                    "reprice_relisting absent from complete inventory, mylistings, and recent myhistory for >=2h after cancel; archived as unresolved_expired"
                        .into(),
                );
                ledger_rec.updated_at_ms = ts;
                upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;
                outcome.status = "unresolved_expired".into();
                outcome.ok = true;
                return Ok(());
            }
        }

        let target_asset = returned_asset.ok_or_else(|| {
            format!(
                "REPRICE_RETURN_TIMEOUT: cancelled listing {} did not return marketable {} to inventory",
                cand.steam_listing_id, cand.market_hash_name
            )
        })?;

        if resuming {
            if ls.listings.iter().any(|r| r.appid == i64::from(cand_app_id) && r.contextid == "2"
                && (r.assetid == target_asset.assetid || r.assetid == prior_asset_id)) {
                return Err("reprice recovery found an existing listing for the asset".into());
            }
            let matching_sales: Vec<_> = recovery_sales.iter().filter(|sale|
                sale.appid == i64::from(cand_app_id)
                    && sale.sold_at_ms >= ledger_rec.updated_at_ms.saturating_sub(120_000)
                    && (sale.asset_id == prior_asset_id || sale.asset_id == target_asset.assetid)).collect();
            if let [sale] = matching_sales.as_slice() {
                persist_myhistory_sales_to_ledger(&ledger_db, &cand.profile, &cand.steam_id, &recovery_sales, now_ms())?;
                ledger_rec.steam_listing_id = Some(sale.listing_id.clone());
                ledger_rec.steam_item_id = Some(sale.asset_id.clone());
                ledger_rec.seller_fen = Some(sale.seller_fen);
                if let (Some(buyer), Some(fee)) = (sale.buyer_fen, sale.fee_fen) {
                    ledger_rec.buyer_fen = Some(buyer);
                    ledger_rec.fee_fen = Some(fee);
                }
                ledger_rec.listing_status = "verified_sold".into();
                ledger_rec.last_error = None;
                ledger_rec.updated_at_ms = now_ms();
                upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;
                outcome.status = "reconciled_sold".into();
                outcome.ok = true;
                return Ok(());
            }
            if !matching_sales.is_empty() {
                return Err("reprice recovery found multiple sales for the asset".into());
            }
        }
        if list_market_listings_readonly(&ledger_db, Some(&cand.profile)).map_err(|e| e.to_string())?
            .iter().any(|r| {
                r.request_id != cand.request_id
                    && crate::price_refresh::resolve_supported_app_id_for_asset_kind(&r.asset_kind)
                        .ok()
                        == Some(cand_app_id)
                    && r.steam_item_id.as_deref() == Some(&target_asset.assetid)
            }) {
            return Err("returned Steam asset belongs to another ledger request".into());
        }

        // 7b. Strictly verify AppID 5045040 publisher fee rate now that the returned asset is in
        // inventory (if preflight lacked `g_rgAppContextData["5045040"]`) and recompute fee_quote.
        let strict_vw = if vw.app_publisher_rate_verified {
            vw.clone()
        } else {
            let fresh_wp = a3_market::read_wallet_profile_for_app_with_session(
                session_kind,
                cand_app_id,
                &cand.steam_id,
                &wc.cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
                    .await
                    .map_err(|e| format!("post-cancel read_wallet_profile failed: {e}"))?;
            let verified = verify_wallet_for_listing(&fresh_wp)
                .map_err(|e| format!("post-cancel wallet verify failed: {e}"))?;
            let _ = upsert_account_wallet_cache(
                &ledger_db,
                &AccountWalletCacheRecord {
                    profile: cand.profile.clone(),
                    steam_id: cand.steam_id.clone(),
                    currency: verified.currency,
                    market_minimum: Some(verified.market_minimum),
                    currency_increment: Some(verified.currency_increment),
                    balance_minor: fresh_wp.balance_minor,
                    delayed_balance_minor: fresh_wp.delayed_balance_minor,
                    updated_at_ms: now_ms(),
                },
            );
            verified
        };
        let quote = fee_quote(quote.buyer_fen, &strict_vw)
            .map_err(|e| format!("post-cancel fee_quote failed: {e}"))?;
        if quote.buyer_fen < effective_min_buyer {
            return Err(format!(
                "POST_CANCEL_FEE_ROUNDING_BELOW_FLOOR: buyer_fen {} < effective_min_buyer {}",
                quote.buyer_fen, effective_min_buyer
            ));
        }

        if is_cancelled(stop_rx) {
            return Err("CANCELLED_BY_SHUTDOWN: halted before reprice sellitem".into());
        }
        // Claim the recovered listing and its exact new sellitem before the request can leave.
        let recovery_row = ledger_rec.clone();
        let sell_dispatched_at_ms = now_ms();
        let total_fee = quote.steam_fee_fen.saturating_add(quote.publisher_fee_fen);
        ledger_rec.steam_item_id = Some(target_asset.assetid.clone());
        ledger_rec.buyer_fen = Some(quote.buyer_fen);
        ledger_rec.seller_fen = Some(quote.seller_fen);
        ledger_rec.fee_fen = Some(total_fee);
        ledger_rec.steam_listing_id = None;
        ledger_rec.confirmation_state = None;
        ledger_rec.last_error = None;
        ledger_rec.listing_status = "sellitem_dispatched".into();
        ledger_rec.updated_at_ms = sell_dispatched_at_ms;
        let sell_request = format!("reprice-sell-{}", Uuid::new_v4());
        let sell_payload = json!({"assetId":target_asset.assetid,"amount":1,"currency":vw.currency,
            "sellerFen":quote.seller_fen});
        begin_market_reprice_sell(&ledger_db, &recovery_row, &ledger_rec, &sell_request, &payload_hash(&sell_payload))
            .map_err(|e| e.to_string())?;

        let mut expected_order = ExpectedListingOrder {
            app_id: cand_app_id,
            steam_id: cand.steam_id.clone(),
            asset_id: target_asset.assetid.clone(),
            hash: target_asset.hash.clone(),
            amount: 1,
            seller_fen: quote.seller_fen,
            steam_fee_fen: quote.steam_fee_fen,
            publisher_fee_fen: quote.publisher_fee_fen,
            currency: vw.currency,
            listing_id: None,
        };
        let sell_out = match a3_market::listing::submit_sell_item_for_app_with_session(
            session_kind,
            cand_app_id,
            "2",
            &cand.steam_id,
            &wc.session_id,
            &target_asset.assetid,
            quote.seller_fen,
            &wc.cookies_header,
            &proxy,
            gate,
            comm_origin,
        )
        .await {
            Ok(outcome) => outcome,
            Err(err @ a3_market::ListingError::Community(
                a3_market::CommunityError::GateTimeout { .. }
                | a3_market::CommunityError::GateThrottled { .. }
                | a3_market::CommunityError::Cancelled(_),
            )) => {
                let msg = format!("reprice sellitem halted before dispatch: {err}");
                let aborted_at = now_ms();
                abort_market_reprice_sell_before_dispatch(&ledger_db, &recovery_row, &sell_request,
                    &json!({"abortedBeforeSend":msg}), aborted_at).map_err(|e| e.to_string())?;
                ledger_rec = recovery_row;
                ledger_rec.updated_at_ms = aborted_at;
                return Err(msg);
            }
            Err(err) => SellItemOutcome::Unknown { reason: format!("reprice sellitem result unknown: {err}") },
        };

        let (mut new_listing_id_opt, requires_conf) = match sell_out {
            SellItemOutcome::Accepted {
                listing_id,
                requires_confirmation,
                ..
            } => {
                ledger_rec.steam_listing_id = listing_id.clone();
                ledger_rec.listing_status = if requires_confirmation { "awaiting_confirmation" }
                    else { "unverified_on_mylistings" }.into();
                ledger_rec.updated_at_ms = now_ms();
                commit_market_reprice_sell(&ledger_db, &sell_request, &ledger_rec,
                    &json!({"listingId":listing_id,"requiresConfirmation":requires_confirmation}), ledger_rec.updated_at_ms)
                    .map_err(|e| e.to_string())?;
                (listing_id, requires_confirmation)
            }
            SellItemOutcome::Rejected { message } => {
                abort_write_intent(&ledger_db, &sell_request, None, &json!({"rejected":message}), now_ms())
                    .map_err(|e| e.to_string())?;
                // Preserve `reprice_relisting` on transient Steam maintenance/rate-limit rejections
                // so the cancelled item retries relisting instead of stranding in `sellitem_rejected`.
                ledger_rec.listing_status = if crate::price_refresh::is_transient_sellitem_rejection(&message) {
                    "reprice_relisting".into()
                } else {
                    "sellitem_rejected".into()
                };
                ledger_rec.last_error = Some(message.clone());
                ledger_rec.updated_at_ms = now_ms();
                let _ = upsert_market_listing(&ledger_db, &ledger_rec);
                return Err(format!("reprice sellitem rejected: {message}"));
            }
            SellItemOutcome::Unknown { reason } => {
                ledger_rec.listing_status = "sellitem_unknown".into();
                ledger_rec.last_error = Some(reason.clone());
                ledger_rec.updated_at_ms = now_ms();
                upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;
                use crate::sellitem_readback::{observe_unknown_sell, ReadbackObservation};
                let readback = observe_unknown_sell(
                    &expected_order,
                    sell_dispatched_at_ms,
                    &wc.cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await;
                let ts = now_ms();
                match readback {
                    ReadbackObservation::Active { listing_id: id } => {
                        ledger_rec.steam_listing_id = Some(id.clone());
                        ledger_rec.listing_status = "verified_active".into();
                        ledger_rec.confirmation_state = Some("approved".into());
                        ledger_rec.verified_on_mylistings = true;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts;
                        commit_market_reprice_sell_with_sale(
                            &ledger_db,
                            &sell_request,
                            &ledger_rec,
                            None,
                            &json!({"observedStatus": "verified_active", "listingId": id}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcome.new_listing_id = Some(id);
                        outcome.status = "repriced_active".into();
                        outcome.ok = true;
                        record_reprice_meta_check(&ledger_db, cand, true, "repriced_active", ts);
                        return Ok(());
                    }
                    ReadbackObservation::Sold {
                        listing_id: id,
                        sale,
                    } => {
                        let srec = market_sale_record(&ledger_rec.profile, &sale, ts);
                        if let (Some(buyer), Some(fee)) = (sale.buyer_fen, sale.fee_fen) {
                            ledger_rec.buyer_fen = Some(buyer);
                            ledger_rec.fee_fen = Some(fee);
                        }
                        ledger_rec.seller_fen = Some(sale.seller_fen);
                        ledger_rec.steam_listing_id = Some(id.clone());
                        ledger_rec.listing_status = "verified_sold".into();
                        ledger_rec.confirmation_state = Some("approved".into());
                        ledger_rec.verified_on_mylistings = false;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts;
                        commit_market_reprice_sell_with_sale(
                            &ledger_db,
                            &sell_request,
                            &ledger_rec,
                            Some(&srec),
                            &json!({"observedStatus": "verified_sold", "listingId": id, "purchaseId": sale.purchase_id}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcome.new_listing_id = Some(id);
                        outcome.status = "repriced_sold".into();
                        outcome.ok = true;
                        record_reprice_meta_check(&ledger_db, cand, true, "repriced_sold", ts);
                        return Ok(());
                    }
                    ReadbackObservation::AwaitingConfirmation { listing_id: id } => {
                        ledger_rec.steam_listing_id = Some(id.clone());
                        ledger_rec.listing_status = "awaiting_confirmation".into();
                        ledger_rec.confirmation_state = Some("pending".into());
                        ledger_rec.verified_on_mylistings = false;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts;
                        commit_market_reprice_sell_with_sale(
                            &ledger_db,
                            &sell_request,
                            &ledger_rec,
                            None,
                            &json!({"observedStatus": "awaiting_confirmation", "listingId": id}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        (Some(id), true)
                    }
                    ReadbackObservation::Unknown => {
                        return Err(format!("reprice sellitem unknown (not retried): {reason}"));
                    }
                }
            }
        };

        expected_order.listing_id = new_listing_id_opt.clone();

        if requires_conf && new_listing_id_opt.is_none() {
            let after = sell_dispatched_at_ms.saturating_sub(60_000);
            for attempt in 0..4 {
                if attempt > 0 {
                    let wait = if cfg.fast_poll_for_test { 20 } else { 3_000 };
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                }
                let ls_conf =
                    read_listings(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin)
                        .await
                        .map_err(|e| format!("reprice read_listings for conf failed: {e}"))?;
                match crate::sellitem_readback::adopt_unique_listing_from_snapshot(
                    &ls_conf,
                    &expected_order,
                    after,
                    false,
                ) {
                    crate::sellitem_readback::ListingAdoptionDecision::Matched(rec)
                        if rec.state == "confirmation" =>
                    {
                        new_listing_id_opt = Some(rec.listing_id.clone());
                        expected_order.listing_id = new_listing_id_opt.clone();
                        break;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Ambiguous(_) => {
                        // Never adopt an ambiguous ID-less listing or enter 2FA on it.
                        break;
                    }
                    // Incomplete snapshot or not yet visible: never adopt; retry or leave open.
                    _ => {}
                }
            }
        }

        ledger_rec.steam_listing_id = new_listing_id_opt.clone();
        ledger_rec.listing_status = if requires_conf {
            "awaiting_confirmation".into()
        } else {
            "unverified_on_mylistings".into()
        };
        ledger_rec.updated_at_ms = now_ms();
        upsert_market_listing(&ledger_db, &ledger_rec).map_err(|e| e.to_string())?;

        if requires_conf && cfg.auto_confirm_2fa && cand.has_valid_identity_secret {
            if let (Some(id_secret), Some(lid)) = (
                identity_secret_opt.as_deref(),
                new_listing_id_opt.as_deref(),
            ) {
                let already_attempted = matches!(
                    ledger_rec.confirmation_state.as_deref(),
                    Some("unknown" | "attempting" | "approved")
                ) || has_attempted_or_committed_market_confirmation_readonly(
                    &ledger_db,
                    &cand.profile,
                    lid,
                )
                .map_err(|e| format!("reprice inspect 2FA confirmation state failed: {e}"))?;
                if !already_attempted {
                    let offset_secs =
                        query_steam_time_offset(&cand.steam_id, &proxy, gate, api_origin)
                            .await
                            .map_err(|e| format!("reprice QueryTime failed: {e}"))?;
                    for attempt in 0..4 {
                        if attempt > 0 {
                            let wait = if cfg.fast_poll_for_test { 20 } else { 3_000 };
                            tokio::time::sleep(Duration::from_millis(wait)).await;
                        }
                        let t_now = chrono::Utc::now().timestamp() + offset_secs;
                        let confs = fetch_mobile_confirmations(
                            &cand.steam_id,
                            id_secret,
                            t_now,
                            &wc.cookies_header,
                            &proxy,
                            gate,
                            comm_origin,
                        )
                        .await
                        .map_err(|e| format!("reprice fetch_mobile_confirmations failed: {e}"))?;

                        let conf_ts = now_ms();
                        let conf_attempt_id = format!(
                            "reprice_confirm_attempt:{}:{}:{}",
                            ledger_rec.request_id,
                            lid,
                            Uuid::new_v4().simple()
                        );
                        let conf_hash = payload_hash(&json!({
                            "profile": cand.profile,
                            "listingRequestId": ledger_rec.request_id,
                            "steamListingId": lid,
                        }));
                        match begin_market_confirmation_attempt(
                            &ledger_db,
                            &cand.profile,
                            &ledger_rec.request_id,
                            lid,
                            &conf_attempt_id,
                            &conf_hash,
                            conf_ts,
                        )
                        .map_err(|e| {
                            format!("reprice begin_market_confirmation_attempt failed: {e}")
                        })? {
                            WriteIntentDecision::New => {}
                            WriteIntentDecision::InFlightUnknown(_)
                            | WriteIntentDecision::AlreadyCommitted(_) => {
                                break;
                            }
                        }

                        match approve_mobile_confirmation(
                            &cand.steam_id,
                            id_secret,
                            t_now,
                            &confs,
                            lid,
                            &wc.cookies_header,
                            &proxy,
                            gate,
                            comm_origin,
                        )
                        .await
                        {
                            Ok(ApproveConfirmationOutcome::Accepted) => {
                                let ts_done = now_ms();
                                ledger_rec.confirmation_state = Some("approved".into());
                                ledger_rec.last_error = None;
                                ledger_rec.updated_at_ms = ts_done;
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &cand.profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::Accepted,
                                    &json!({"outcome": "accepted", "source": "reprice"}),
                                    ts_done,
                                )
                                .map_err(|e| {
                                    format!("reprice finish_market_confirmation_attempt (accepted) failed: {e}")
                                })?;
                                break;
                            }
                            Ok(ApproveConfirmationOutcome::Unknown { reason }) => {
                                let ts_done = now_ms();
                                let clean_reason = sanitize_public_error(&reason);
                                ledger_rec.confirmation_state = Some("unknown".into());
                                ledger_rec.last_error = Some(sanitize_public_error(&format!(
                                    "reprice 2fa confirmation unknown (read-only verification required): {clean_reason}"
                                )));
                                ledger_rec.updated_at_ms = ts_done;
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &cand.profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::Unknown,
                                    &json!({"outcome": "unknown", "source": "reprice", "reason": clean_reason}),
                                    ts_done,
                                )
                                .map_err(|e| {
                                    format!("reprice finish_market_confirmation_attempt (unknown) failed: {e}")
                                })?;
                                break;
                            }
                            Err(e) => {
                                let ts_done = now_ms();
                                let clean = sanitize_public_error(&e.to_string());
                                ledger_rec.confirmation_state = Some("pending".into());
                                ledger_rec.last_error = Some(clean.clone());
                                ledger_rec.updated_at_ms = ts_done;
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &cand.profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::RejectedBeforeDispatch,
                                    &json!({"outcome": "pre_dispatch_error", "source": "reprice", "error": clean}),
                                    ts_done,
                                )
                                .map_err(|fe| {
                                    format!("reprice finish_market_confirmation_attempt (abort) failed: {fe}")
                                })?;
                                if attempt == 3 {
                                    return Err(format!("reprice 2FA confirmation failed: {e}"));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Authoritative verification on mylistings or instant-fill myhistory
        let mut verified = false;
        for attempt in 0..4 {
            if attempt > 0 {
                let wait = if cfg.fast_poll_for_test { 20 } else { 3_000 };
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            let has_exact_listing_id = expected_order
                .listing_id
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            let mut allow_history_check = has_exact_listing_id;
            let mut listing_ambiguous = false;
            if let Ok(ls_after) =
                read_listings(&cand.steam_id, &wc.cookies_header, &proxy, gate, comm_origin).await
            {
                let after = sell_dispatched_at_ms.saturating_sub(60_000);
                match crate::sellitem_readback::adopt_unique_listing_from_snapshot(
                    &ls_after,
                    &expected_order,
                    after,
                    true,
                ) {
                    crate::sellitem_readback::ListingAdoptionDecision::Matched(rec)
                        if rec.state == "listed" =>
                    {
                        let ts = now_ms();
                        ledger_rec.steam_listing_id = Some(rec.listing_id.clone());
                        ledger_rec.listing_status = "verified_active".into();
                        ledger_rec.confirmation_state = Some("approved".into());
                        ledger_rec.verified_on_mylistings = true;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts;
                        settle_market_confirmation_readback(
                            &ledger_db,
                            &cand.profile,
                            &ledger_rec,
                            &rec.listing_id,
                            true,
                            &json!({"reconciledVia": "reprice_mylistings_listed"}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        record_reprice_meta_check(
                            &ledger_db,
                            cand,
                            true,
                            &format!("repriced_active:{pricing_method}:{}->{}", current_buyer_fen, quote.buyer_fen),
                            ts,
                        );
                        outcome.new_listing_id = Some(rec.listing_id.clone());
                        outcome.status = "repriced_active".into();
                        outcome.ok = true;
                        verified = true;
                        break;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Matched(rec)
                        if rec.state == "held" =>
                    {
                        ledger_rec.steam_listing_id = Some(rec.listing_id.clone());
                        new_listing_id_opt = Some(rec.listing_id.clone());
                        expected_order.listing_id = Some(rec.listing_id.clone());
                        allow_history_check = false;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Matched(_) => {
                        allow_history_check = false;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Ambiguous(_) => {
                        listing_ambiguous = true;
                        allow_history_check = false;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Absent => {
                        allow_history_check = true;
                    }
                    crate::sellitem_readback::ListingAdoptionDecision::Incomplete => {
                        allow_history_check = has_exact_listing_id;
                    }
                }
            }
            if listing_ambiguous {
                break;
            }
            if allow_history_check {
                if let Ok(sales_page) = read_recent_market_sales_page(
                    &cand.steam_id,
                    &wc.cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await
                {
                    let ts = now_ms();
                    let _ = persist_myhistory_sales_to_ledger(
                        &ledger_db,
                        &cand.profile,
                        &cand.steam_id,
                        &sales_page.sales,
                        ts,
                    );
                    match crate::sellitem_readback::decide_sale_from_page(
                        &sales_page,
                        &expected_order,
                        (sell_dispatched_at_ms > 0).then_some(sell_dispatched_at_ms),
                    ) {
                        crate::sellitem_readback::IdlessSaleDecision::UniqueMatch(sale) => {
                            let sale_lid = sale.listing_id.clone();
                            ledger_rec.steam_listing_id = Some(sale_lid.clone());
                            ledger_rec.seller_fen = Some(sale.seller_fen);
                            if let (Some(bf), Some(ff)) = (sale.buyer_fen, sale.fee_fen) {
                                ledger_rec.buyer_fen = Some(bf);
                                ledger_rec.fee_fen = Some(ff);
                            }
                            ledger_rec.listing_status = "verified_sold".into();
                            ledger_rec.confirmation_state = Some("approved".into());
                            ledger_rec.verified_on_mylistings = false;
                            ledger_rec.last_error = None;
                            ledger_rec.updated_at_ms = ts;
                            settle_market_confirmation_readback(
                                &ledger_db,
                                &cand.profile,
                                &ledger_rec,
                                &sale_lid,
                                true,
                                &json!({"reconciledVia": "reprice_myhistory_sold", "purchaseId": sale.purchase_id}),
                                ts,
                            )
                            .map_err(|e| e.to_string())?;
                            record_reprice_meta_check(
                                &ledger_db,
                                cand,
                                true,
                                &format!("repriced_sold:{pricing_method}:{}->{}", current_buyer_fen, quote.buyer_fen),
                                ts,
                            );
                            outcome.new_listing_id = Some(sale_lid);
                            outcome.status = "repriced_sold".into();
                            outcome.ok = true;
                            verified = true;
                            break;
                        }
                        crate::sellitem_readback::IdlessSaleDecision::Ambiguous(_) => {
                            break;
                        }
                        crate::sellitem_readback::IdlessSaleDecision::AbsentCovered
                        | crate::sellitem_readback::IdlessSaleDecision::InsufficientEvidence {
                            ..
                        } => {}
                    }
                }
            }
        }
        if !verified {
            if requires_conf && (!cfg.auto_confirm_2fa || !cand.has_valid_identity_secret) {
                record_reprice_meta_check(&ledger_db, cand, true, "repriced_awaiting_2fa", now_ms());
                outcome.new_listing_id = new_listing_id_opt;
                outcome.status = "awaiting_confirmation".into();
                outcome.ok = true;
            } else {
                ledger_rec.listing_status = "unverified_on_mylistings".into();
                ledger_rec.last_error = Some("reprice relist not observed on mylistings/myhistory".into());
                ledger_rec.updated_at_ms = now_ms();
                let _ = upsert_market_listing(&ledger_db, &ledger_rec);
                return Err("reprice relist not observed on mylistings/myhistory".into());
            }
        }
        Ok(())
    }
    .await;

    if let Some(gid) = clash_group_id {
        mihomo_pool.stop_group(&gid);
    }

    if let Err(err) = exec_res {
        outcome.ok = false;
        let clean = sanitize_public_error(&err);
        if ledger_rec.listing_status == "reprice_relisting" {
            // Keep the original cancel timestamp and evidence available for the next sweep.
            ledger_rec.last_error = Some(clean.clone());
            let _ = upsert_market_listing(&ledger_db, &ledger_rec);
        }
        if ledger_rec.listing_status == "reprice_relisting" || pending_sell.is_some() {
            record_reprice_meta_check(&ledger_db, cand, false, &clean, now_ms());
        }
        outcome.error = Some(clean);
    }
    outcome
}

/// Continues one verified cancellation. Used by the operator to recover a single ledger request.
pub async fn resume_market_reprice(
    cfg: &MarketRepriceConfig,
    request_id: &str,
    gate: &SteamRequestGate,
) -> Result<RepriceItemOutcome, String> {
    if !cfg.enabled || cfg.allowed_profiles.as_ref().map(BTreeSet::len) != Some(1) {
        return Err("targeted reprice recovery requires one enabled account".into());
    }
    let loopback_mode = cfg.loopback_community_origin.is_some();
    cfg.validate(loopback_mode)?;
    let ts_ms = now_ms();
    let discovery_cfg = cfg.clone();
    let (candidates, _, _) = tokio::task::spawn_blocking(move || {
        discover_reprice_candidates(&discovery_cfg, ts_ms, loopback_mode)
    })
    .await
    .map_err(|e| format!("reprice resume discovery task join failed: {e}"))??;
    let cand = candidates.iter().find(|cand| (cand.recovery.is_some() || cand.pending_sell.is_some() || cand.pending_cancel.is_some()) && cand.request_id == request_id)
        .ok_or("no committed cancellation to recover for this request")?;
    Ok(reprice_single_candidate(cfg, cand, loopback_mode, gate, &None).await)
}

/// Runs one bounded conservative auto-reprice sweep sequentially across stale overpriced listings
/// using the shared cross-account `SteamRequestGate`.
pub async fn run_market_reprice_sweep(
    cfg: &MarketRepriceConfig,
    shared_gate: Option<SteamRequestGate>,
    stop_rx: Option<watch::Receiver<bool>>,
) -> std::result::Result<MarketRepriceSweepReport, String> {
    if !cfg.enabled {
        return Err("market_reprice is disabled (enabled=false)".into());
    }
    let loopback_mode = cfg.loopback_community_origin.is_some();
    cfg.validate(loopback_mode)?;
    let ts_ms = now_ms();
    let discovery_cfg = cfg.clone();
    let (mut candidates, scanned_accounts, ledger_errors) =
        tokio::task::spawn_blocking(move || {
            discover_reprice_candidates(&discovery_cfg, ts_ms, loopback_mode)
        })
        .await
        .map_err(|e| format!("reprice sweep discovery task join failed: {e}"))??;
    let candidates_found = candidates.len();
    let limit = cfg.max_reprices_per_sweep;
    // Leave room for new work when returns fail repeatedly, and still revisit one older recovery.
    if limit > 1 && !candidates.iter().take(limit).any(|c| c.recovery_last_checked_at_ms.is_some()) {
        if let Some(index) = candidates.iter().position(|c| c.recovery_last_checked_at_ms.is_some()) {
            let recovery = candidates.remove(index);
            candidates.insert(limit - 1, recovery);
        }
    }

    let mut gate = shared_gate.unwrap_or_else(|| {
        if cfg.fast_poll_for_test && loopback_mode {
            SteamRequestGate::new(0, 0, 0, 10_000)
        } else {
            SteamRequestGate::default()
        }
    });
    if let Some(ref rx) = stop_rx {
        gate = gate.with_stop_rx(rx.clone());
    }

    let mut items = Vec::new();
    let mut attempted = 0usize;
    let mut succeeded = 0usize;
    let mut reconciled_sold = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;
    let mut halted_by_throttle = false;
    let mut halted_by_shutdown = false;
    let mut live_429_hits = 0usize;

    for cand in candidates {
        if attempted >= cfg.max_reprices_per_sweep {
            break;
        }
        if is_cancelled(&stop_rx) {
            halted_by_shutdown = true;
            break;
        }
        let before_snap = gate.snapshot();
        let before_cooldowns = before_snap.cooldowns;
        let before_requests = before_snap.requests;
        let item = reprice_single_candidate(cfg, &cand, loopback_mode, &gate, &stop_rx).await;
        let after_snap = gate.snapshot();
        let is_local_gate_skip = after_snap.requests == before_requests
            && after_snap.cooldowns == before_cooldowns
            && item
                .error
                .as_deref()
                .is_some_and(is_local_exit_gate_throttled);
        let should_halt = should_halt_reprice_for_throttle(
            cfg.stop_on_throttle,
            &after_snap,
            before_cooldowns,
            item.error.as_deref(),
            &mut live_429_hits,
        );
        if !is_local_gate_skip {
            attempted += 1;
        }
        match item.status.as_str() {
            "repriced_active"
            | "repriced_sold"
            | "dry_run_would_reprice"
            | "awaiting_confirmation"
            | "reconciled_cancel_still_active"
            | "reconciled_cancel_removed" => {
                succeeded += 1;
            }
            "reconciled_sold" => {
                reconciled_sold += 1;
            }
            "skipped" => {
                skipped += 1;
            }
            _ => {
                if is_local_gate_skip {
                    skipped += 1;
                } else {
                    failed += 1;
                }
            }
        }
        items.push(item);
        if should_halt {
            halted_by_throttle = true;
            break;
        }
    }

    Ok(MarketRepriceSweepReport {
        ok: failed == 0 && ledger_errors.is_empty() && !halted_by_throttle,
        dry_run: cfg.dry_run,
        scanned_accounts,
        candidates_found,
        attempted,
        succeeded,
        reconciled_sold,
        skipped,
        failed,
        halted_by_throttle,
        halted_by_shutdown,
        items,
        ledger_errors,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_http_mock<F>(handler: F) -> String
    where
        F: Fn(&str, &str, &str) -> (u16, &'static str, &'static str, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let handler = handler.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 32768];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let raw = String::from_utf8_lossy(&buf[..n]);
                    let first = raw.split("\r\n").next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("GET");
                    let path = parts.next().unwrap_or("/");
                    let (status, reason, ctype, body) = handler(method, path, &raw);
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn reprice_config_defaults_fail_closed_and_validate_bounds() {
        let def = MarketRepriceConfig::default();
        assert!(!def.enabled);
        assert!(def.dry_run);
        assert_eq!(def.min_age_mins, 90);
        assert_eq!(def.cooldown_mins, 120);
        assert_eq!(def.min_overprice_percent, 12);
        assert_eq!(def.undercut_minor, 0);
        assert_eq!(def.buy_mode_threshold_percent, 20);
        assert!(def.validate(false).is_ok());

        let mut bad = def.clone();
        bad.min_overprice_percent = 3;
        assert!(bad.validate(false).is_err());

        let mut live = def.clone();
        live.enabled = true;
        live.dry_run = false;
        live.enable_live_session = true;
        live.enable_live_market = true;
        assert!(live.validate(false).is_err());
        live.allow_any_price = true;
        assert!(live.validate(false).is_ok());
    }

    #[tokio::test]
    async fn reprice_resumes_after_cancel_and_relists_the_returned_asset_once() {
        let steam_id = "76561190000007777";
        let profile = format!("m-{steam_id}");
        let cancelled = Arc::new(AtomicBool::new(false));
        let relisted = Arc::new(AtomicBool::new(false));
        let cancel_count = Arc::new(AtomicUsize::new(0));
        let sell_count = Arc::new(AtomicUsize::new(0));
        let inventory_unavailable = Arc::new(AtomicBool::new(true));
        let show_sale = Arc::new(AtomicBool::new(false));

        let c1 = cancelled.clone();
        let r1 = relisted.clone();
        let cc = cancel_count.clone();
        let sc = sell_count.clone();
        let inventory_fault = inventory_unavailable.clone();
        let visible_sale = show_sale.clone();
        let now_secs = now_ms() / 1000;
        let sid_owned = steam_id.to_string();

        let comm_origin = spawn_http_mock(move |method, path, body| {
            let sid = sid_owned.as_str();
            if path == format!("/profiles/{sid}/inventory/") {
                // Mirror real Steam behavior: before cancelling, AppID 5045040 may be absent from
                // g_rgAppContextData when all items are listed; after cancel it appears!
                let app_ctx = if c1.load(Ordering::SeqCst) {
                    r#"{"5045040":{"market_pubfee_rate":"0.10"}}"#
                } else {
                    r#"{}"#
                };
                (
                    200,
                    "OK",
                    "text/html",
                    format!(
                        r#"<script>var g_steamID = "{sid}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_balance":1000,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":200000}}; var g_rgAppContextData = {app_ctx};</script>"#
                    ),
                )
            } else if path.starts_with("/market/mylistings/") {
                if !c1.load(Ordering::SeqCst) {
                    (
                        200,
                        "OK",
                        "application/json",
                        json!({
                            "success": true,
                            "total_count": 1,
                            "pagesize": 100,
                            "listings": [{
                                "listingid": "5550001",
                                "steamid_lister": sid,
                                "price": 26,
                                "fee": 14,
                                "currencyid": 2023,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "1110001", "amount": "1", "market_hash_name": "Experience Bread (King)", "name": "Experience Bread (King)" }
                            }],
                            "listings_to_confirm": []
                        })
                        .to_string(),
                    )
                } else {
                    (
                        200,
                        "OK",
                        "application/json",
                        json!({ "success": true, "total_count": 0, "pagesize": 100, "listings": [], "listings_to_confirm": [] }).to_string(),
                    )
                }
            } else if path.starts_with("/market/orderbook") {
                // Current lowest sell = 34, highest buy = 29 (~14.7% spread <= 20% threshold -> buyOrder @ 29, seller=15!)
                (
                    200,
                    "OK",
                    "application/json",
                    json!({
                        "data": { "success": true, "data": { "eCurrency": 23, "amtMinSellOrder": 34, "amtMaxBuyOrder": 29, "cBuyOrders": 5 } }
                    })
                    .to_string(),
                )
            } else if path.starts_with("/inventory/") {
                if c1.load(Ordering::SeqCst) && inventory_fault.load(Ordering::SeqCst) {
                    return (503, "Service Unavailable", "application/json", "{}".into());
                }
                // Before cancel: an unrelated Bread King (assetid 1110000) is already in inventory.
                // After cancel: Steam returns the cancelled Bread King with a BRAND NEW assetid 2220002!
                let assets = if c1.load(Ordering::SeqCst) {
                    json!([
                        { "appid": 5045040, "contextid": "2", "assetid": "1110000", "classid": "10", "instanceid": "0", "amount": "1" },
                        { "appid": 5045040, "contextid": "2", "assetid": "2220002", "classid": "10", "instanceid": "0", "amount": "1" }
                    ])
                } else {
                    json!([
                        { "appid": 5045040, "contextid": "2", "assetid": "1110000", "classid": "10", "instanceid": "0", "amount": "1" }
                    ])
                };
                (
                    200,
                    "OK",
                    "application/json",
                    json!({
                        "success": 1,
                        "total_inventory_count": if c1.load(Ordering::SeqCst) { 2 } else { 1 },
                        "assets": assets,
                        "descriptions": [{ "appid": 5045040, "classid": "10", "instanceid": "0", "name": "Experience Bread (King)", "market_hash_name": "Experience Bread (King)", "marketable": 1, "tradable": 1 }]
                    })
                    .to_string(),
                )
            } else if method == "POST" && path == "/market/removelisting/5550001" {
                cc.fetch_add(1, Ordering::SeqCst);
                c1.store(true, Ordering::SeqCst);
                (200, "OK", "application/json", "[]".into())
            } else if method == "POST" && path == "/market/sellitem/" {
                assert!(body.contains("assetid=2220002"), "must relist newly returned assetid 2220002, body={body}");
                sc.fetch_add(1, Ordering::SeqCst);
                r1.store(true, Ordering::SeqCst);
                (503, "Service Unavailable", "application/json", "{}".into())
            } else if path.starts_with("/market/myhistory/") && r1.load(Ordering::SeqCst) && visible_sale.load(Ordering::SeqCst) {
                // Instant-sold on buyOrder!
                (
                    200,
                    "OK",
                    "application/json",
                    json!({
                        "success": true,
                        "total_count": 1,
                        "pagesize": 100,
                        "events": [{ "listingid": "6660002", "purchaseid": "9990002", "event_type": 3, "time_event": now_secs }],
                        "listings": {
                            "6660002": {
                                "listingid": "6660002",
                                "steamid_lister": sid,
                                "currencyid": 2023,
                                "price": 26,
                                "fee": 3,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "2220002", "amount": "1", "market_hash_name": "Experience Bread (King)" }
                            }
                        },
                        "purchases": {
                            "6660002_9990002": {
                                "listingid": "6660002",
                                "purchaseid": "9990002",
                                "steamid_purchaser": "76561198000000001",
                                "time_sold": now_secs,
                                "received_amount": 26,
                                "received_currencyid": 2023,
                                "currencyid": 2023,
                                "paid_amount": 26,
                                "paid_fee": 3
                            }
                        },
                        "assets": { "5045040": { "2": { "2220002": { "market_hash_name": "Experience Bread (King)", "name": "Experience Bread (King)" } } } }
                    })
                    .to_string(),
                )
            } else {
                (200, "OK", "application/json", json!({ "success": true, "total_count": 0, "events": [] }).to_string())
            }
        })
        .await;

        let dir = std::env::temp_dir().join(format!("a3-reprice-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();
        let old_ts = now_ms() - 3 * 3600 * 1000;
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-reprice-1".into(),
                profile: profile.clone(),
                asset_kind: "bread".into(),
                instance_id: "inst-b1".into(),
                export_status: "granted".into(),
                grant_id: Some("grant-b1".into()),
                steam_item_id: Some("1110001".into()),
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: None,
                steam_listing_id: Some("5550001".into()),
                currency: Some(23),
                buyer_fen: Some(40),
                seller_fen: Some(26),
                fee_fen: Some(14),
                listing_status: "verified_active".into(),
                confirmation_state: None,
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: old_ts,
                updated_at_ms: old_ts,
            },
        )
        .unwrap();

        let mut cfg = MarketRepriceConfig {
            enabled: true,
            data_dir: dir.clone(),
            dry_run: false,
            enable_live_market: true,
            allow_any_price: true,
            min_age_mins: 0,
            cooldown_mins: 0,
            min_overprice_percent: 12,
            buy_mode_enabled: true,
            buy_mode_threshold_percent: 20,
            loopback_community_origin: Some(comm_origin),
            fixture_cookies_header: Some(format!("steamLoginSecure={steam_id}%7C%7Ctok; sessionid=sidrp1")),
            fixture_session_id: Some("sidrp1".into()),
            fast_poll_for_test: true,
            ..MarketRepriceConfig::default()
        };
        let interrupted = run_market_reprice_sweep(&cfg, None, None).await.unwrap();
        assert_eq!(interrupted.failed, 1, "{:?}", interrupted.items);
        assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
        assert_eq!(sell_count.load(Ordering::SeqCst), 0);
        let paused = &list_market_listings(&ledger_db, &profile).unwrap()[0];
        assert_eq!(paused.listing_status, "reprice_relisting");
        assert!(paused.last_error.as_deref().unwrap().contains("post-cancel read_inventory"));
        let checkpoint = load_reprice_recovery(&ledger_db, &profile, &paused.request_id, "5550001").unwrap().unwrap();
        assert_eq!(checkpoint.pre_cancel_asset_ids.unwrap(), BTreeSet::from(["1110000".into()]));

        inventory_unavailable.store(false, Ordering::SeqCst);
        // Recovery is due even when an ordinary active listing would be too young to reprice.
        cfg.min_age_mins = 90;
        let unknown = run_market_reprice_sweep(&cfg, None, None).await.unwrap();
        assert_eq!(unknown.failed, 1);
        assert_eq!(list_market_listings(&ledger_db, &profile).unwrap()[0].listing_status, "sellitem_unknown");
        assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
        assert_eq!(sell_count.load(Ordering::SeqCst), 1);

        show_sale.store(true, Ordering::SeqCst);
        let rep = run_market_reprice_sweep(&cfg, None, None).await.unwrap();
        assert!(rep.ok, "reprice sweep failed: {:?}", rep.items);
        assert_eq!(rep.succeeded, 1);
        assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
        assert_eq!(sell_count.load(Ordering::SeqCst), 1);
        assert_eq!(rep.items[0].status, "repriced_sold");
        assert_eq!(rep.items[0].new_listing_id.as_deref(), Some("6660002"));

        let rows = list_market_listings(&ledger_db, &profile).unwrap();
        assert_eq!(rows[0].listing_status, "verified_sold");
        assert_eq!(rows[0].steam_item_id.as_deref(), Some("2220002"));
        assert!(list_in_flight_intents(&ledger_db, &profile).unwrap().is_empty());
        let meta = list_market_reprice_meta_readonly(&ledger_db, Some(&profile)).unwrap();
        assert_eq!(meta.len(), 1);
        assert_eq!(meta[0].reprice_count, 1);

        // Wallet cache was persisted as CNY (23)
        let wc = get_account_wallet_cache_readonly(&ledger_db, &profile).unwrap().unwrap();
        assert_eq!(wc.currency, 23);

        // Re-running sweep finds 0 candidates now
        cfg.cooldown_mins = 0;
        let rep2 = run_market_reprice_sweep(&cfg, None, None).await.unwrap();
        assert_eq!(rep2.candidates_found, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reprice_reconciles_in_flight_cancel_still_active_and_clears_block() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-reprice-cancel-rb-{}", Uuid::new_v4()));
        let steam_id = "76561198000099111";
        let profile = format!("m-{steam_id}");
        let ledger_db = dir.join("loopback-accounts").join(&profile).join("ledger.sqlite");
        a3_ledger::initialize(&ledger_db).unwrap();
        let ts = now_ms() - 3 * 3600 * 1000;

        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-rc-1".into(),
                profile: profile.clone(),
                asset_kind: "egg".into(),
                instance_id: "egg-rc-1".into(),
                export_status: "granted".into(),
                grant_id: Some("grant-rc-1".into()),
                steam_item_id: Some("501001".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("9990001".into()),
                currency: Some(23),
                buyer_fen: Some(200),
                seller_fen: Some(174),
                fee_fen: Some(26),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: Some("removelisting http_connect_error".into()),
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();

        let cp = json!({
            "repriceRequestId": "req-rc-1",
            "listingId": "9990001",
            "priorAssetId": "501001",
            "preCancelAssetIds": [],
            "oldBuyerFen": 200,
            "newBuyerFen": 150
        });
        begin_market_reprice_cancel(
            &ledger_db,
            &profile,
            "9990001",
            "reprice-cancel-9990001-test",
            "hash-rc-1",
            &cp,
            ts + 1000,
        )
        .unwrap();
        a3_ledger::set_account_block(
            &ledger_db,
            &a3_ledger::AccountBlock {
                profile: profile.clone(),
                reason_code: "UNRESOLVED_WRITE_INTENT".into(),
                message: "found 1 in-flight write intent(s) without bootstrap evidence (first: market_reprice_cancel on 9990001)".into(),
                diagnostic: json!({}),
                blocked_at_ms: ts + 2000,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 1,
                            "listings": [{
                                "listingid": "9990001",
                                "currencyid": 2023,
                                "price": 174,
                                "fee": 26,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "501001", "amount": "1", "market_hash_name": "Mythic Egg" }
                            }],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        }).to_string()
                    } else {
                        r#"{"success":false}"#.to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let cfg = MarketRepriceConfig {
            enabled: true,
            dry_run: false,
            enable_live_market: true,
            allow_any_price: true,
            data_dir: dir.clone(),
            loopback_community_origin: Some(origin),
            fixture_cookies_header: Some(format!("steamLoginSecure={steam_id}%7C%7Ctok; sessionid=sidrc")),
            fixture_session_id: Some("sidrc".into()),
            fast_poll_for_test: true,
            ..MarketRepriceConfig::default()
        };
        let rep = run_market_reprice_sweep(&cfg, None, None).await.unwrap();
        srv.abort();

        assert!(rep.ok, "expected clean cancel reconciliation: {:?}", rep.items);
        assert_eq!(rep.items[0].status, "reconciled_cancel_still_active");
        assert!(list_in_flight_intents(&ledger_db, &profile).unwrap().is_empty());
        assert!(check_existing_account_block(&dir, &profile, true).unwrap().is_none());
        let rows = list_market_listings(&ledger_db, &profile).unwrap();
        assert_eq!(rows[0].listing_status, "verified_active");
        assert!(rows[0].last_error.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reprice_discovery_skips_equipment_and_prioritizes_highest_usd_value_first() {
        let dir = std::env::temp_dir().join(format!("a3-reprice-prio-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let now = 2_000_000_000_000i64;
        let old = now - 3 * 3_600_000;
        let profile = "m-76561198900000123".to_string();
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();

        let make_row = |req_id: &str, kind: &str, hash: &str, lid: &str, buyer_fen: i64| {
            MarketListingLedgerRecord {
                request_id: req_id.into(),
                profile: profile.clone(),
                asset_kind: kind.into(),
                instance_id: format!("inst-{req_id}"),
                export_status: "granted".into(),
                grant_id: Some(format!("g-{req_id}")),
                steam_item_id: Some(format!("asset-{req_id}")),
                market_hash_name: Some(hash.into()),
                available_at_ms: None,
                steam_listing_id: Some(lid.into()),
                currency: Some(1),
                buyer_fen: Some(buyer_fen),
                seller_fen: Some(buyer_fen - 2),
                fee_fen: Some(2),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: old,
                updated_at_ms: old,
            }
        };
        upsert_market_listing(&ledger_db, &make_row("r-eq", "equipment", "Soul Shield Charm (★★★★)", "L-1", 6)).unwrap();
        upsert_market_listing(&ledger_db, &make_row("r-leg", "egg", "Legendary Egg", "L-2", 6)).unwrap();
        upsert_market_listing(&ledger_db, &make_row("r-myth", "egg", "Mythic Egg", "L-3", 20)).unwrap();
        upsert_market_listing(&ledger_db, &make_row("r-mon", "monster", "Superior Noxrea", "L-4", 1200)).unwrap();

        let cfg = MarketRepriceConfig {
            enabled: true,
            dry_run: true,
            data_dir: dir.clone(),
            skip_equipment: true,
            min_market_price_usd_cents: 0,
            ..MarketRepriceConfig::default()
        };
        let (cands, _, errs) = discover_reprice_candidates(&cfg, now, true).unwrap();
        assert!(errs.is_empty());
        let ids: Vec<&str> = cands.iter().map(|c| c.request_id.as_str()).collect();
        // Equipment skipped; remaining sorted strictly by USD value desc: Superior Noxrea > Mythic Egg > Legendary Egg.
        assert_eq!(ids, vec!["r-mon", "r-myth", "r-leg"]);

        // With min_market_price_usd_cents = 7, Legendary Egg (6c) is also filtered out.
        let mut cfg_floor = cfg;
        cfg_floor.min_market_price_usd_cents = 7;
        let (cands_floor, _, _) = discover_reprice_candidates(&cfg_floor, now, true).unwrap();
        let ids_floor: Vec<&str> = cands_floor.iter().map(|c| c.request_id.as_str()).collect();
        assert_eq!(ids_floor, vec!["r-mon", "r-myth"]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reprice_fails_closed_when_account_block_check_under_lock_errors() {
        let dir = std::env::temp_dir().join(format!("a3-reprice-blkerr-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steam_id = "76561198900000456";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        // Corrupt the SQLite file so `check_existing_account_block` returns Err(_) under market.lock!
        std::fs::write(&ledger_db, b"corrupted sqlite bytes").unwrap();

        let cand = RepriceCandidate {
            profile: profile.clone(),
            steam_id: steam_id.into(),
            request_id: "req-blk-err".into(),
            steam_listing_id: "555111".into(),
            steam_item_id: Some("asset-blk-err".into()),
            market_hash_name: "Mythic Egg".into(),
            currency: 23,
            buyer_fen: 200,
            seller_fen: Some(174),
            updated_at_ms: 1_000,
            prior_reprice_count: 0,
            est_overprice_pct: 25,
            est_value_usd_cents: 20,
            has_valid_identity_secret: false,
            recovery: None,
            pending_sell: None,
            pending_cancel: None,
            recovery_last_checked_at_ms: None,
        };
        let cfg = MarketRepriceConfig {
            enabled: true,
            dry_run: false,
            enable_live_market: true,
            allow_any_price: true,
            data_dir: dir.clone(),
            loopback_community_origin: Some("http://127.0.0.1:18081".into()),
            fixture_cookies_header: Some(format!("sessionid=sid; steamLoginSecure={steam_id}%7C%7Ctok")),
            fixture_session_id: Some("sid".into()),
            fast_poll_for_test: true,
            ..MarketRepriceConfig::default()
        };
        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let outcome = reprice_single_candidate(&cfg, &cand, true, &gate, &None).await;
        assert!(!outcome.ok, "block-read Err under lock MUST fail closed: {outcome:?}");
        assert_eq!(outcome.status, "failed");
        assert!(
            outcome
                .error
                .as_deref()
                .unwrap_or("")
                .contains("failed to re-check account block under market.lock"),
            "unexpected error: {:?}",
            outcome.error
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reprice_routes_2fa_through_durable_ledger_and_never_reapproves_unknown() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-reprice-2fa-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steam_id = "76561198900000457";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let now = now_ms();
        let old_lid = "555200";
        let new_lid = "555299";
        let returned_asset = "700299";
        // Seed a committed cancellation + `reprice_relisting` row so reprice goes straight into
        // relist + 2FA confirmation path.
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-rp-2fa".into(),
                profile: profile.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-rp-2fa".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("700200".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(now - 3_600_000),
                steam_listing_id: Some(old_lid.into()),
                currency: Some(23),
                buyer_fen: Some(200),
                seller_fen: Some(174),
                fee_fen: Some(26),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: now - 7_200_000,
                updated_at_ms: now - 7_200_000,
            },
        )
        .unwrap();
        let checkpoint = json!({
            "repriceRequestId": "req-rp-2fa",
            "priorAssetId": "700200",
            "preCancelAssetIds": ["700199"]
        });
        begin_market_reprice_cancel(
            &ledger_db,
            &profile,
            old_lid,
            "cancel-rp-2fa",
            "h-cancel",
            &checkpoint,
            now - 10_000,
        )
        .unwrap();
        commit_market_reprice_cancel(&ledger_db, "cancel-rp-2fa", "req-rp-2fa", now - 9_000).unwrap();

        let ajaxop_hits = Arc::new(AtomicUsize::new(0));
        let ajaxop_srv = Arc::clone(&ajaxop_hits);
        let sell_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sell_called_srv = Arc::clone(&sell_called);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = steam_id.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid = sid_owned.clone();
                let ajaxop_req = Arc::clone(&ajaxop_srv);
                let sell_req = Arc::clone(&sell_called_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("");
                    let (status, ct, body) = if path.contains(&format!("/profiles/{sid}/inventory/")) {
                        let html = format!(
                            r#"<html><script>var g_steamID = "{sid}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                        );
                        ("200 OK", "text/html", html)
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        (
                            "200 OK",
                            "application/json",
                            format!(
                                r#"{{"success":1,"total_inventory_count":1,"assets":[{{"appid":5045040,"contextid":"2","assetid":"{returned_asset}","classid":"10","instanceid":"0","amount":"1"}}],"descriptions":[{{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}}]}}"#
                            ),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":140,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.store(true, Ordering::SeqCst);
                        (
                            "200 OK",
                            "application/json",
                            json!({
                                "success": true,
                                "requires_confirmation": 1,
                                "needs_mobile_confirmation": true,
                                "listingid": new_lid
                            })
                            .to_string(),
                        )
                    } else if path.contains("QueryTime") {
                        (
                            "200 OK",
                            "application/json",
                            json!({ "response": { "server_time": chrono::Utc::now().timestamp().to_string() } }).to_string(),
                        )
                    } else if path.contains("/mobileconf/getlist") {
                        (
                            "200 OK",
                            "application/json",
                            json!({
                                "success": true,
                                "conf": [{
                                    "id": "660299",
                                    "nonce": "990299",
                                    "type": 3,
                                    "creator_id": new_lid,
                                    "headline": "Sell Mythic Egg",
                                    "summary": []
                                }]
                            })
                            .to_string(),
                        )
                    } else if path.contains("/mobileconf/ajaxop") {
                        ajaxop_req.fetch_add(1, Ordering::SeqCst);
                        // HTTP 500 -> Unknown 2FA outcome!
                        ("500 Internal Server Error", "text/plain", "confirm timeout".into())
                    } else if path.contains("/market/mylistings") {
                        let confs = if sell_req.load(Ordering::SeqCst) {
                            json!([{
                                "listingid": new_lid,
                                "price": 131,
                                "fee": 19,
                                "currencyid": 2023,
                                "asset": { "appid": 5045040, "contextid": "2", "id": returned_asset, "amount": "1", "market_hash_name": "Mythic Egg" }
                            }])
                        } else {
                            json!([])
                        };
                        let total = confs.as_array().map(|a| a.len()).unwrap_or(0);
                        (
                            "200 OK",
                            "application/json",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": total,
                                "listings": [],
                                "listings_to_confirm": confs,
                                "listings_on_hold": []
                            })
                            .to_string(),
                        )
                    } else if path.contains("/market/myhistory") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"start":0,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into(),
                        )
                    } else {
                        ("200 OK", "application/json", r#"{"success":true}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let cfg = MarketRepriceConfig {
            enabled: true,
            dry_run: false,
            enable_live_session: true,
            enable_live_market: true,
            auto_confirm_2fa: true,
            allow_any_price: true,
            data_dir: dir.clone(),
            loopback_community_origin: Some(origin.clone()),
            loopback_steam_api_origin: Some(origin),
            fixture_cookies_header: Some(format!("sessionid=sid; steamLoginSecure={steam_id}%7C%7Ctok")),
            fixture_session_id: Some("sid".into()),
            fixture_identity_secret: Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into()),
            fast_poll_for_test: true,
            ..MarketRepriceConfig::default()
        };

        let (cands, _, errs) = discover_reprice_candidates(&cfg, now, true).unwrap();
        assert!(errs.is_empty());
        assert_eq!(cands.len(), 1);

        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let _outcome = reprice_single_candidate(&cfg, &cands[0], true, &gate, &None).await;
        srv.abort();

        // Reprice MUST have persisted the durable `market_confirm_2fa` in_flight intent + `unknown` state,
        // and MUST have dispatched `ajaxop` exactly ONCE (never retried after Unknown!).
        assert_eq!(ajaxop_hits.load(Ordering::SeqCst), 1);
        assert!(
            a3_ledger::has_in_flight_market_confirmation_readonly(&ledger_db, &profile, new_lid)
                .unwrap(),
            "reprice unknown 2FA must persist durable in-flight market_confirm_2fa intent"
        );
        let row = list_market_listings_readonly(&ledger_db, Some(&profile))
            .unwrap()
            .into_iter()
            .find(|r| r.request_id == "req-rp-2fa")
            .unwrap();
        assert_eq!(row.confirmation_state.as_deref(), Some("unknown"));
        assert!(
            a3_ledger::get_market_sales_sync_readonly(&ledger_db, &profile)
                .unwrap()
                .is_none(),
            "reprice incidental history readback must not create/modify market_sales_sync"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reprice_post_sell_history_readback_refuses_idless_settlement_on_truncated_page() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-reprice-trunc-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let steam_id = "76561198900000458";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&dir, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let now = now_ms();
        let old_lid = "555300";
        let returned_asset = "700399";
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-rp-trunc".into(),
                profile: profile.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-rp-trunc".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("700300".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(now - 3_600_000),
                steam_listing_id: Some(old_lid.into()),
                currency: Some(23),
                buyer_fen: Some(200),
                seller_fen: Some(174),
                fee_fen: Some(26),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: now - 7_200_000,
                updated_at_ms: now - 7_200_000,
            },
        )
        .unwrap();
        let checkpoint = json!({
            "repriceRequestId": "req-rp-trunc",
            "priorAssetId": "700300",
            "preCancelAssetIds": ["700299"]
        });
        begin_market_reprice_cancel(
            &ledger_db,
            &profile,
            old_lid,
            "cancel-rp-trunc",
            "h-cancel-trunc",
            &checkpoint,
            now - 10_000,
        )
        .unwrap();
        commit_market_reprice_cancel(&ledger_db, "cancel-rp-trunc", "req-rp-trunc", now - 9_000)
            .unwrap();

        let sell_called = Arc::new(AtomicBool::new(false));
        let sell_called_srv = Arc::clone(&sell_called);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = steam_id.to_string();
        let sold_sec = chrono::Utc::now().timestamp();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid = sid_owned.clone();
                let sell_req = Arc::clone(&sell_called_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("");
                    let (status, ct, body) = if path.contains(&format!("/profiles/{sid}/inventory/")) {
                        let html = format!(
                            r#"<html><script>var g_steamID = "{sid}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                        );
                        ("200 OK", "text/html", html)
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        (
                            "200 OK",
                            "application/json",
                            format!(
                                r#"{{"success":1,"total_inventory_count":1,"assets":[{{"appid":5045040,"contextid":"2","assetid":"{returned_asset}","classid":"10","instanceid":"0","amount":"1"}}],"descriptions":[{{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}}]}}"#
                            ),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":140,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.store(true, Ordering::SeqCst);
                        // ID-less sellitem ACK (omits `listingid`, no 2FA required)
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"requires_confirmation":0,"needs_mobile_confirmation":false}"#.into(),
                        )
                    } else if path.contains("/market/mylistings") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"listings":[],"listings_to_confirm":[],"listings_on_hold":[]}"#.into(),
                        )
                    } else if path.contains("/market/myhistory") {
                        // Truncated history page (`total_count: 50`, only 1 event returned)
                        // containing an otherwise exact quote-matching sale.
                        let body = if sell_req.load(Ordering::SeqCst) {
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 50,
                                "events": [{
                                    "event_type": 3,
                                    "listingid": "555399",
                                    "purchaseid": "995399",
                                    "time_event": sold_sec + 2
                                }],
                                "listings": {
                                    "555399": {
                                        "listingid": "555399",
                                        "steamid_lister": sid,
                                        "currencyid": 2023,
                                        "price": 131,
                                        "fee": 19,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": returned_asset, "amount": "1" }
                                    }
                                },
                                "purchases": {
                                    "555399_995399": {
                                        "listingid": "555399",
                                        "purchaseid": "995399",
                                        "time_sold": sold_sec + 2,
                                        "steamid_purchaser": "76561198999999999",
                                        "currencyid": 2023,
                                        "received_currencyid": 2023,
                                        "received_amount": 131,
                                        "paid_amount": 131,
                                        "paid_fee": 19,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": returned_asset, "amount": "1" }
                                    }
                                },
                                "assets": {
                                    "5045040": { "2": { returned_asset: { "id": returned_asset, "market_hash_name": "Mythic Egg" } } }
                                }
                            })
                            .to_string()
                        } else {
                            r#"{"success":true,"start":0,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into()
                        };
                        ("200 OK", "application/json", body)
                    } else {
                        ("200 OK", "application/json", r#"{"success":true}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let cfg = MarketRepriceConfig {
            enabled: true,
            dry_run: false,
            enable_live_session: true,
            enable_live_market: true,
            auto_confirm_2fa: false,
            allow_any_price: true,
            data_dir: dir.clone(),
            loopback_community_origin: Some(origin.clone()),
            loopback_steam_api_origin: Some(origin),
            fixture_cookies_header: Some(format!("sessionid=sid; steamLoginSecure={steam_id}%7C%7Ctok")),
            fixture_session_id: Some("sid".into()),
            fast_poll_for_test: true,
            ..MarketRepriceConfig::default()
        };

        let (cands, _, errs) = discover_reprice_candidates(&cfg, now, true).unwrap();
        assert!(errs.is_empty());
        assert_eq!(cands.len(), 1);

        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let outcome = reprice_single_candidate(&cfg, &cands[0], true, &gate, &None).await;
        srv.abort();

        assert!(sell_called.load(Ordering::SeqCst), "reprice must have dispatched sellitem");
        assert!(
            !outcome.ok && outcome.status != "repriced_sold",
            "reprice post-sell history readback MUST refuse ID-less settlement on truncated page: {outcome:?}"
        );
        assert!(outcome.new_listing_id.is_none());
        let row = list_market_listings_readonly(&ledger_db, Some(&profile))
            .unwrap()
            .into_iter()
            .find(|r| r.request_id == "req-rp-trunc")
            .unwrap();
        assert_eq!(
            row.listing_status, "unverified_on_mylistings",
            "truncated history must keep row unverified_on_mylistings (not verified_sold)"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
