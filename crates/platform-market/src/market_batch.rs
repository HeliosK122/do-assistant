//! Controlled multi-account Stage 2 Steam Market batch resume & listing scheduler (`P0-1b`).
//!
//! Safety & fail-closed invariants:
//! - Default disabled (`enabled = false`, `dry_run = true`, `enable_live_session = false`,
//!   `enable_live_market = false`, `auto_confirm_2fa = false`).
//! - Scans ONLY primary per-account ledgers (`<data_dir>/accounts/m-*/ledger.sqlite` or
//!   `loopback-accounts/m-*/ledger.sqlite` in loopback mode) using `check_regular_db_file`
//!   and native read-only SQLite; skips blocked accounts and disabled/quarantined accounts.
//! - Only picks resumable rows whose mandatory hold window has elapsed
//!   (`available_at_ms.is_none_or(|ms| ms <= now_ms)`), avoiding wasted Steam CM logins.
//! - Serializes ALL Steam Community requests across accounts through ONE shared `SteamRequestGate`
//!   bound to `stop_rx` (1200ms global / 1000ms per-account / 6000ms inventory / 429 cooldown).
//! - Multi-account batch mode ALWAYS sets `require_explicit_currency_floor = true`, refusing
//!   any wallet currency not explicitly present in `currency_min_floors` (`UNCONFIGURED_CURRENCY_FLOOR`).
//! - Immediately halts remaining accounts in the current sweep on shutdown signal OR Steam 429 throttle.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use a3_ledger::{
    begin_market_confirmation_attempt, find_in_flight_market_sell_intent_readonly,
    find_latest_market_sell_dispatch_ms_readonly,
    find_listing_ids_with_in_flight_confirmations_readonly,
    find_listing_ids_with_stranded_market_sell_intents_readonly,
    finish_market_confirmation_attempt, has_attempted_or_committed_market_confirmation_readonly,
    has_in_flight_market_confirmation_for_listing_readonly, list_market_listings_readonly,
    requeue_stale_market_confirmation_for_retry, settle_market_confirmation_readback,
    settle_market_sell_recovery, settle_market_sell_recovery_with_sale, upsert_market_listing,
    MarketConfirmAttemptOutcome, MarketListingLedgerRecord, WriteIntentDecision,
};
use a3_market::community::{read_recent_market_sales_page, SteamMarketSalesPage};
use a3_market::{
    approve_mobile_confirmation, fetch_mobile_confirmations, load_fresh_baselines,
    query_steam_time_offset, read_listings, validate_identity_secret_b64,
    ApproveConfirmationOutcome, ExpectedListingOrder, SteamRequestGate, A3_STEAM_APP_ID,
    DEFAULT_BASELINE_MAX_AGE_MS,
};
use a3_proxy::clash::ManagedMihomoPool;
use a3_proxy::ProxySpec;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::daemon::sanitize_public_error;
use crate::price_refresh::{
    market_sale_record, persist_myhistory_sales_to_ledger, resolve_supported_app_id_for_asset_kind,
    run_market_sell, MarketSellArgs,
};
use crate::sellitem_readback::{
    adopt_unique_listing_from_snapshot, decide_idless_sale_from_page, decide_sale_from_page,
    has_compatible_incomplete_seller_sale_for_listing, sales_page_covers_through_dispatch,
    IdlessSaleDecision, ListingAdoptionDecision,
};
use platform_pool::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, check_existing_account_block,
    guard_data_dir, list_pool_accounts_readonly, load_credential_from_pool,
    resolve_account_proxy_binding, AccountProxyBindingResolution,
};
use platform_pool::pool_types::{acquire_exclusive_lock_file, check_regular_db_file};
use crate::web_panel::is_resumable_listing_status;

pub const DEFAULT_BATCH_MAX_LISTINGS_PER_SWEEP: usize = 5;
pub const MAX_BATCH_LISTINGS_PER_SWEEP: usize = 50;
pub const DEFAULT_BATCH_SWEEP_INTERVAL_SECS: u64 = 300;
/// Read-only cooldown before re-polling a listing previously observed in `state=held` on
/// `/market/mylistings/` so persistent Steam market holds do not thrash sessions across sweeps.
pub const HELD_POLL_INTERVAL_SECS: u64 = 300;
const HELD_POLL_COOLDOWN_MS: i64 = (HELD_POLL_INTERVAL_SECS as i64) * 1_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Debug, Clone)]
pub struct MarketBatchConfig {
    pub enabled: bool,
    pub data_dir: PathBuf,
    pub dry_run: bool,
    pub enable_live_session: bool,
    pub enable_live_market: bool,
    pub auto_confirm_2fa: bool,
    pub max_listings_per_sweep: usize,
    pub sweep_interval_secs: u64,
    pub undercut_minor: i64,
    pub buy_mode_enabled: bool,
    pub buy_mode_threshold_percent: i64,
    pub buy_mode_min_buy_count: i64,
    pub currency_min_floors: BTreeMap<i64, i64>,
    /// When true (explicit operator opt-in: "sell any already-exported inventory item regardless of price"),
    /// unconfigured wallet currencies fall back to each currency's Steam minimum valid buyer price
    /// (aligned to `currency_increment`) instead of failing closed with `UNCONFIGURED_CURRENCY_FLOOR`.
    pub allow_any_price: bool,
    pub stop_on_throttle: bool,
    /// Optional explicit allowlist of canonical `m-<steamId>` profiles (used by scoped `run-daemon`
    /// `--profiles` / `--limit` runs so Stage 2 sweeps NEVER act outside the operator's canary scope).
    pub allowed_profiles: Option<BTreeSet<String>>,
    pub proxy: Option<String>,
    pub clash_node: Option<String>,
    pub clash_config: Option<PathBuf>,
    pub steamkit_exe: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    // Loopback-only test overrides
    pub loopback_api_base: Option<String>,
    pub loopback_community_origin: Option<String>,
    pub loopback_steam_api_origin: Option<String>,
    pub fixture_ticket_hex: Option<String>,
    pub fixture_cookies_header: Option<String>,
    pub fixture_session_id: Option<String>,
    pub fixture_identity_secret: Option<String>,
    pub fast_poll_for_test: bool,
}

impl Default for MarketBatchConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            data_dir: PathBuf::new(),
            dry_run: true,
            enable_live_session: false,
            enable_live_market: false,
            auto_confirm_2fa: false,
            max_listings_per_sweep: DEFAULT_BATCH_MAX_LISTINGS_PER_SWEEP,
            sweep_interval_secs: DEFAULT_BATCH_SWEEP_INTERVAL_SECS,
            undercut_minor: 0,
            buy_mode_enabled: true,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            currency_min_floors: BTreeMap::new(),
            allow_any_price: false,
            stop_on_throttle: true,
            allowed_profiles: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            steamkit_exe: None,
            allow_insecure_tls: false,
            loopback_api_base: None,
            loopback_community_origin: None,
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: None,
            fixture_session_id: None,
            fixture_identity_secret: None,
            fast_poll_for_test: false,
        }
    }
}

impl MarketBatchConfig {
    pub fn validate(&self, is_loopback_parent: bool) -> std::result::Result<(), String> {
        if !(1..=MAX_BATCH_LISTINGS_PER_SWEEP).contains(&self.max_listings_per_sweep) {
            return Err(format!(
                "invalid market_batch.max_listings_per_sweep {} (must be within 1..={MAX_BATCH_LISTINGS_PER_SWEEP})",
                self.max_listings_per_sweep
            ));
        }
        let is_loopback = self.loopback_api_base.is_some();
        let min_interval = if is_loopback && self.fast_poll_for_test {
            0
        } else {
            60
        };
        if !(min_interval..=86_400).contains(&self.sweep_interval_secs) {
            return Err(format!(
                "invalid market_batch.sweep_interval_secs {} (must be within {}..=86400)",
                self.sweep_interval_secs, min_interval
            ));
        }
        if !(0..=1_000).contains(&self.undercut_minor) {
            return Err(format!(
                "invalid market_batch.undercut_minor {} (must be within 0..=1000)",
                self.undercut_minor
            ));
        }
        if !(0..=99).contains(&self.buy_mode_threshold_percent) {
            return Err(format!(
                "invalid market_batch.buy_mode_threshold_percent {} (must be within 0..=99)",
                self.buy_mode_threshold_percent
            ));
        }
        if !(1..=1_000).contains(&self.buy_mode_min_buy_count) {
            return Err(format!(
                "invalid market_batch.buy_mode_min_buy_count {} (must be within 1..=1000)",
                self.buy_mode_min_buy_count
            ));
        }
        for (&cur, &floor) in &self.currency_min_floors {
            if !(1..=47).contains(&cur) {
                return Err(format!(
                    "invalid currency_id {cur} in market_batch.currency_min_floors (expected 1..=47)"
                ));
            }
            if !(1..=10_000_000).contains(&floor) {
                return Err(format!(
                    "invalid floor {floor} for currency {cur} in market_batch.currency_min_floors (expected 1..=10000000)"
                ));
            }
        }
        if !self.enabled {
            return Ok(());
        }
        if is_loopback != is_loopback_parent {
            return Err(
                "market_batch loopback mode must match parent daemon loopback mode".to_string(),
            );
        }
        if is_loopback && self.loopback_community_origin.is_none() {
            return Err(
                "loopback market_batch requires explicit loopback_community_origin".to_string(),
            );
        }
        if !is_loopback && !self.enable_live_session {
            return Err(
                "live market_batch requires explicit --enable-live-session".to_string(),
            );
        }
        if !self.dry_run && !self.enable_live_market {
            return Err(
                "non-dry-run market_batch requires explicit --enable-live-market (default: false)"
                    .to_string(),
            );
        }
        if !self.dry_run && self.currency_min_floors.is_empty() && !self.allow_any_price {
            return Err(
                "non-dry-run market_batch requires at least one explicit --currency-min-floor <currency_id>=<minor> (e.g. 1=5,8=300,23=35)"
                    .to_string(),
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
            "enableLiveSession": self.enable_live_session,
            "enableLiveMarket": self.enable_live_market,
            "autoConfirm2fa": self.auto_confirm_2fa,
            "maxListingsPerSweep": self.max_listings_per_sweep,
            "sweepIntervalSecs": self.sweep_interval_secs,
            "undercutMinor": self.undercut_minor,
            "buyModeEnabled": self.buy_mode_enabled,
            "buyModeThresholdPercent": self.buy_mode_threshold_percent,
            "buyModeMinBuyCount": self.buy_mode_min_buy_count,
            "currencyMinFloors": floors,
            "allowAnyPrice": self.allow_any_price,
            "stopOnThrottle": self.stop_on_throttle,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadyResumeCandidate {
    pub profile: String,
    pub request_id: String,
    pub asset_kind: String,
    pub instance_id: String,
    pub grant_id: Option<String>,
    pub market_hash_name: Option<String>,
    pub est_value_usd_cents: i64,
    pub available_at_ms: Option<i64>,
    pub listing_status: String,
    pub updated_at_ms: i64,
    pub has_prior_error: bool,
    pub has_valid_identity_secret: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketBatchItemOutcome {
    pub profile: String,
    pub request_id: String,
    pub ok: bool,
    pub status: String,
    pub currency: Option<i64>,
    pub buyer_fen: Option<i64>,
    pub steam_listing_id: Option<String>,
    pub verified_on_mylistings: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketBatchSweepReport {
    pub ok: bool,
    pub dry_run: bool,
    pub scanned_accounts: usize,
    pub skipped_disabled: usize,
    pub skipped_blocked: usize,
    pub skipped_in_hold: usize,
    pub ready_candidates: usize,
    pub attempted: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub still_in_hold: usize,
    pub halted_by_throttle: bool,
    pub halted_by_shutdown: bool,
    pub items: Vec<MarketBatchItemOutcome>,
    pub ledger_errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketBatchSnapshot {
    pub enabled: bool,
    pub dry_run: bool,
    pub sweeps_run: u64,
    pub listings_succeeded: u64,
    pub listings_failed: u64,
    pub last_sweep_at_ms: Option<i64>,
    pub last_ready_candidates: usize,
    pub last_halted_by_throttle: bool,
    pub last_error: Option<String>,
}

/// Discovers primary `market_listings` rows that are eligible for Stage 2 resume right now:
/// - Fails closed in live mode if `accounts.dpapi.json` cannot be read (never fails open with empty disabled set).
/// - Skips disabled/quarantined accounts, accounts outside the active pool (or `allowed_profiles`),
///   accounts blocked in either primary or legacy `session-ledger.sqlite`, non-resumable `asset_kind`
///   (e.g. `steam_direct`), and rows still inside their mandatory 4h hold window (`available_at_ms > ts_ms`).
/// - Sorted fresh-first (`!has_prior_error`), elapsed-hold-first (`available_at_ms.is_some()`),
///   then oldest `updated_at_ms` so repeated failures rotate to the back without starving healthy accounts.
pub fn discover_ready_resumable_listings(
    data_dir: &Path,
    ts_ms: i64,
    loopback_mode: bool,
    allowed_profiles: Option<&BTreeSet<String>>,
) -> std::result::Result<(Vec<ReadyResumeCandidate>, usize, usize, usize, usize, Vec<String>), String>
{
    let data_dir = guard_data_dir(data_dir)?;
    let mut disabled_profiles = BTreeSet::new();
    let mut active_pool_profiles = BTreeSet::new();
    let mut profiles_with_valid_identity_secret = BTreeSet::new();
    let mut ledger_errors = Vec::new();
    // Optional read-only USD price baselines (A3 + BoS + DKO, keyed by (app_id, hash_name))
    // so high-value listings are prioritized ahead of lower-priced items with zero cross-game collisions.
    let mut baseline_usd_by_hash: BTreeMap<(u32, String), i64> = BTreeMap::new();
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
                        baseline_usd_by_hash.insert((app_id, b.hash_name), b.latest_lowest_minor);
                    }
                }
            }
        }
    }
    if !loopback_mode {
        // Fail-closed: never proceed with an empty disabled set when the accounts store is unreadable.
        let accounts = list_pool_accounts_readonly(&data_dir)
            .map_err(|e| format!("failed to read accounts store (fail-closed): {e}"))?;
        for a in accounts {
            if a.disabled {
                disabled_profiles.insert(a.profile.clone());
            } else {
                active_pool_profiles.insert(a.profile.clone());
                if a.identity_secret
                    .as_deref()
                    .is_some_and(|s| a3_market::validate_identity_secret_b64(s).is_ok())
                {
                    profiles_with_valid_identity_secret.insert(a.profile.clone());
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
        Ok(_) => {
            return Err(format!(
                "account ledger bucket {} is not a directory",
                bucket_dir.display()
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), 0, 0, 0, 0, ledger_errors));
        }
        Err(e) => {
            return Err(format!(
                "failed to stat account ledger bucket {}: {e}",
                bucket_dir.display()
            ));
        }
    }

    let mut scanned_accounts = 0usize;
    let mut skipped_disabled = 0usize;
    let mut skipped_blocked = 0usize;
    let mut skipped_in_hold = 0usize;
    let mut candidates = Vec::new();

    let rd = std::fs::read_dir(&bucket_dir)
        .map_err(|e| format!("failed to scan {}: {e}", bucket_dir.display()))?;
    for entry_res in rd {
        let entry = match entry_res {
            Ok(e) => e,
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!(
                    "scan {bucket}: {e}"
                )));
                continue;
            }
        };
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok((canonical, _)) = canonicalize_account_identity(&name, None) else {
            continue;
        };
        if let Some(allowed) = allowed_profiles {
            if !allowed.contains(&canonical) {
                continue;
            }
        }
        scanned_accounts += 1;
        if disabled_profiles.contains(&canonical) {
            skipped_disabled += 1;
            continue;
        }
        if !loopback_mode && !active_pool_profiles.contains(&canonical) {
            continue;
        }
        let db_path = match account_ledger_path_for_mode(&data_dir, &canonical, loopback_mode) {
            Ok(p) => p,
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical}: {e}")));
                continue;
            }
        };
        match check_regular_db_file(&db_path) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical}: {e}")));
                continue;
            }
        }
        // Check BOTH primary per-account ledger AND legacy session-ledger.sqlite (live mode)
        // before spending sweep budget.
        match check_existing_account_block(&data_dir, &canonical, loopback_mode) {
            Ok(Some(_)) => {
                skipped_blocked += 1;
                continue;
            }
            Ok(None) => {}
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical} block: {e}")));
                continue;
            }
        }
        match list_market_listings_readonly(&db_path, Some(&canonical)) {
            Ok(rows) => {
                for row in rows {
                    if row.verified_on_mylistings || !is_resumable_listing_status(&row.listing_status)
                    {
                        continue;
                    }
                    // Only supported SteamHub market asset kinds (`app:<supported>` or legacy A3 kinds)
                    // are dispatchable for ordinary listing; reject unsupported `app:<other>` and `steam_direct`.
                    let Ok(row_app_id) = resolve_supported_app_id_for_asset_kind(&row.asset_kind)
                    else {
                        continue;
                    };
                    if row.asset_kind == "steam_direct" {
                        continue;
                    }
                    if row.listing_status != "inventory_ready"
                        && row.available_at_ms.is_some_and(|avail| avail > ts_ms)
                    {
                        skipped_in_hold += 1;
                        continue;
                    }
                    // Ordinary listing requires exact verified `steam_item_id` (64-bit Steam assetid);
                    // `market_hash_name` is optional at enqueue time (Traymon backend omits it) and
                    // is resolved authoritatively from Steam inventory by `run_market_sell`.
                    let has_exact_asset_id = row
                        .steam_item_id
                        .as_deref()
                        .map(str::trim)
                        .is_some_and(|s| !s.is_empty());
                    if !has_exact_asset_id {
                        const ACTIVE_HOLD_COUNT_WINDOW_MS: i64 = 24 * 3600 * 1000;
                        let is_active_hold = row.available_at_ms.is_some_and(|avail| avail > ts_ms)
                            || (row.created_at_ms > 0
                                && ts_ms.saturating_sub(row.created_at_ms)
                                    < ACTIVE_HOLD_COUNT_WINDOW_MS);
                        if is_active_hold
                            && matches!(
                                row.listing_status.as_str(),
                                "export_pending" | "awaiting_hold_release"
                            )
                        {
                            skipped_in_hold += 1;
                        }
                        continue;
                    }
                    // In live mode, fresh A3 `export_pending` rows without an explicit `available_at_ms`
                    // from the backend are still inside Traymon's mandatory 3h export hold; skip until
                    // 2h50m (10m pre-unlock cushion) so sweep budget goes to actually ready items.
                    // Non-A3 games (e.g. BoS) only enqueue after their in-game vault unlock finishes.
                    const LIVE_EXPORT_PRE_CHECK_MS: i64 = 2 * 3600 * 1000 + 50 * 60 * 1000;
                    if !loopback_mode
                        && row_app_id == A3_STEAM_APP_ID
                        && row.listing_status == "export_pending"
                        && row.available_at_ms.is_none()
                        && row.created_at_ms > 0
                        && ts_ms.saturating_sub(row.created_at_ms) < LIVE_EXPORT_PRE_CHECK_MS
                    {
                        skipped_in_hold += 1;
                        continue;
                    }
                    let has_prior_error = row
                        .last_error
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty());
                    let est_value_usd_cents = row
                        .market_hash_name
                        .as_deref()
                        .map(str::trim)
                        .and_then(|h| {
                            baseline_usd_by_hash
                                .get(&(row_app_id, h.to_string()))
                                .copied()
                        })
                        .unwrap_or(0);
                    candidates.push(ReadyResumeCandidate {
                        profile: canonical.clone(),
                        request_id: row.request_id,
                        asset_kind: row.asset_kind,
                        instance_id: row.instance_id,
                        grant_id: row.grant_id,
                        market_hash_name: row.market_hash_name,
                        est_value_usd_cents,
                        available_at_ms: row.available_at_ms,
                        listing_status: row.listing_status,
                        updated_at_ms: row.updated_at_ms,
                        has_prior_error,
                        has_valid_identity_secret: if loopback_mode {
                            true
                        } else {
                            profiles_with_valid_identity_secret.contains(&canonical)
                        },
                    });
                }
            }
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!("{canonical} listings: {e}")));
            }
        }
    }

    let status_priority = |status: &str| -> u8 {
        match status {
            "inventory_ready" => 0,
            "awaiting_hold_release" => 1,
            _ => 2,
        }
    };
    candidates.sort_by(|a, b| {
        a.has_prior_error
            .cmp(&b.has_prior_error)
            .then_with(|| status_priority(&a.listing_status).cmp(&status_priority(&b.listing_status)))
            .then_with(|| b.est_value_usd_cents.cmp(&a.est_value_usd_cents))
            .then_with(|| a.available_at_ms.is_none().cmp(&b.available_at_ms.is_none()))
            .then_with(|| {
                a.available_at_ms
                    .unwrap_or(i64::MAX)
                    .cmp(&b.available_at_ms.unwrap_or(i64::MAX))
            })
            .then_with(|| a.updated_at_ms.cmp(&b.updated_at_ms))
            .then_with(|| a.profile.cmp(&b.profile))
            .then_with(|| a.request_id.cmp(&b.request_id))
    });

    Ok((
        candidates,
        scanned_accounts,
        skipped_disabled,
        skipped_blocked,
        skipped_in_hold,
        ledger_errors,
    ))
}

fn resolve_effective_batch_auto_confirm_2fa(
    cfg_auto_confirm_2fa: bool,
    loopback_mode: bool,
    fixture_identity_secret: Option<&str>,
    cand_has_valid_identity_secret: bool,
) -> bool {
    if !cfg_auto_confirm_2fa {
        return false;
    }
    if loopback_mode {
        fixture_identity_secret
            .is_some_and(|s| a3_market::validate_identity_secret_b64(s).is_ok())
    } else {
        cand_has_valid_identity_secret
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

/// Evaluates whether a throttled item should abort the remaining sweep across ALL proxy exits.
/// - Global pause or full global cooldown (`> SOFT_GLOBAL_429_DAMPER_MS`, e.g. `Direct` mode) halts immediately.
/// - Isolated per-exit HTTP 429s cool down only that exit in `SteamRequestGate`; only `>= 3` live 429 hits in
///   a single sweep trip the global wave breaker so one rate-limited exit cannot head-of-line starve 200+ accounts.
/// - Local pre-dispatch `GateThrottled` (0 packets sent) skips only the cooling-down exit.
fn should_halt_sweep_for_throttle(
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

fn is_account_lock_conflict_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("account.lock")
        || lower.contains("exclusive lock")
        || lower.contains("already locked")
}

/// Atomically updates ONLY `last_error` & `updated_at_ms` on a still-resumable primary ledger row
/// via a single conditional SQLite UPDATE (never clobbering `sellitem_dispatched`/`sellitem_unknown`
/// /`verified_active` written by any concurrent worker).
fn touch_resumable_row_failure(
    data_dir: &Path,
    profile: &str,
    request_id: &str,
    loopback_mode: bool,
    err_msg: Option<&str>,
) -> std::result::Result<(), String> {
    if err_msg.is_some_and(is_account_lock_conflict_error) {
        return Ok(());
    }
    let db_path = account_ledger_path_for_mode(data_dir, profile, loopback_mode)?;
    let sanitized = err_msg.map(sanitize_public_error);
    a3_ledger::record_resumable_listing_error_if_still_resumable(
        &db_path,
        profile,
        request_id,
        sanitized.as_deref(),
        now_ms(),
    )
    .map(|_| ())
    .map_err(|e| {
        sanitize_public_error(&format!(
            "failed to record failure timestamp for {profile}/{request_id}: {e}"
        ))
    })
}

fn is_pending_confirmation_status(status: &str) -> bool {
    matches!(
        status,
        "awaiting_confirmation" | "unverified_on_mylistings" | "listed_pending_verify"
    )
}

fn is_unknown_or_dispatched_sell_status(status: &str) -> bool {
    matches!(status, "sellitem_unknown" | "sellitem_dispatched")
}

fn confirmation_payload_hash(profile: &str, listing_request_id: &str, listing_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(profile.as_bytes());
    hasher.update(b":");
    hasher.update(listing_request_id.as_bytes());
    hasher.update(b":");
    hasher.update(listing_id.as_bytes());
    hex::encode(hasher.finalize())
}

fn has_durable_order_fingerprint(row: &MarketListingLedgerRecord) -> bool {
    row.steam_item_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
        && row
            .market_hash_name
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
        && row.currency.is_some_and(|c| c > 0)
        && row.seller_fen.is_some_and(|v| v > 0)
        && row.fee_fen.is_some_and(|v| v >= 0)
}

fn expected_order_from_row(
    steam_id: &str,
    row: &MarketListingLedgerRecord,
    amount: i64,
) -> Option<ExpectedListingOrder> {
    if amount < 1 {
        return None;
    }
    let asset_id = row.steam_item_id.as_deref()?.trim();
    let hash = row.market_hash_name.as_deref()?.trim();
    let currency = row.currency.filter(|&c| c > 0)?;
    let seller_fen = row.seller_fen.filter(|&v| v > 0)?;
    let fee_fen = row.fee_fen.filter(|&v| v >= 0)?;
    if asset_id.is_empty() || hash.is_empty() {
        return None;
    }
    let app_id = resolve_supported_app_id_for_asset_kind(&row.asset_kind).ok()?;
    Some(ExpectedListingOrder {
        app_id,
        steam_id: steam_id.to_string(),
        asset_id: asset_id.to_string(),
        hash: hash.to_string(),
        amount,
        seller_fen,
        steam_fee_fen: fee_fen,
        publisher_fee_fen: 0,
        currency,
        listing_id: row
            .steam_listing_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from),
    })
}

fn has_listing_id_or_order_fingerprint(row: &MarketListingLedgerRecord) -> bool {
    row.steam_listing_id
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || has_durable_order_fingerprint(row)
}

/// Read-only verification work (`listed_pending_verify`, `unverified_on_mylistings`, and already
/// attempted `awaiting_confirmation`) must run independently of `auto_confirm_2fa` and
/// `identity_secret`.
fn is_readonly_verification_eligible(row: &MarketListingLedgerRecord) -> bool {
    if row.verified_on_mylistings || !has_listing_id_or_order_fingerprint(row) {
        return false;
    }
    matches!(
        row.listing_status.as_str(),
        "listed_pending_verify" | "unverified_on_mylistings"
    ) || (row.listing_status == "awaiting_confirmation"
        && matches!(
            row.confirmation_state.as_deref(),
            Some("approved" | "unknown" | "attempting")
        ))
}

fn is_2fa_approval_eligible(row: &MarketListingLedgerRecord, can_approve_2fa: bool) -> bool {
    can_approve_2fa
        && !row.verified_on_mylistings
        && row.listing_status == "awaiting_confirmation"
        && has_listing_id_or_order_fingerprint(row)
}

fn is_known_held_listing_row(row: &MarketListingLedgerRecord) -> bool {
    !row.verified_on_mylistings
        && row.listing_status == "unverified_on_mylistings"
        && row
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("state=held"))
}

fn preserve_known_held_on_inconclusive(was_known_held: bool, msg: String) -> String {
    if was_known_held && !msg.contains("state=held") {
        format!("state=held (inconclusive poll: {msg})")
    } else {
        msg
    }
}

fn is_held_outcome_status(status: &str) -> bool {
    matches!(
        status,
        "held_on_mylistings_readonly" | "unknown_reconciled_held"
    )
}

static HELD_POLL_LAST_ATTEMPT_MS: std::sync::OnceLock<
    std::sync::Mutex<BTreeMap<(PathBuf, String, String), i64>>,
> = std::sync::OnceLock::new();

fn held_poll_last_attempt_map(
) -> &'static std::sync::Mutex<BTreeMap<(PathBuf, String, String), i64>> {
    HELD_POLL_LAST_ATTEMPT_MS.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

fn effective_held_poll_timestamp_ms(
    db_path: &Path,
    canonical_profile: &str,
    request_id: &str,
    updated_at_ms: i64,
) -> i64 {
    let last_attempt = held_poll_last_attempt_map()
        .lock()
        .ok()
        .and_then(|m| {
            m.get(&(
                db_path.to_path_buf(),
                canonical_profile.to_string(),
                request_id.to_string(),
            ))
            .copied()
        })
        .unwrap_or(0);
    updated_at_ms.max(last_attempt)
}

fn record_held_poll_attempts_for_db(
    db_path: &Path,
    canonical_profile: &str,
    request_ids: &[String],
    attempt_ms: i64,
) {
    if request_ids.is_empty() || attempt_ms <= 0 {
        return;
    }
    if let Ok(mut map) = held_poll_last_attempt_map().lock() {
        for req_id in request_ids {
            let key = (
                db_path.to_path_buf(),
                canonical_profile.to_string(),
                req_id.clone(),
            );
            let entry = map.entry(key).or_insert(0);
            if attempt_ms > *entry {
                *entry = attempt_ms;
            }
        }
        if map.len() > 8192 {
            let cutoff = attempt_ms.saturating_sub(24 * 60 * 60 * 1_000);
            map.retain(|_, ts| *ts >= cutoff);
        }
    }
}

fn record_held_poll_attempts(
    data_dir: &Path,
    profile: &str,
    request_ids: &[String],
    loopback_mode: bool,
    attempt_ms: i64,
) {
    let Ok(guarded) = guard_data_dir(data_dir) else {
        return;
    };
    let Ok((canonical, _)) = canonicalize_account_identity(profile, None) else {
        return;
    };
    let Ok(db_path) = account_ledger_path_for_mode(&guarded, &canonical, loopback_mode) else {
        return;
    };
    record_held_poll_attempts_for_db(&db_path, &canonical, request_ids, attempt_ms);
}

/// Discovers accounts holding unverified `listed_pending_verify`, `unverified_on_mylistings`, or
/// `awaiting_confirmation` ledger rows grouped per account, partitioning active pending rows from
/// read-only `held` polling rows (which obey `HELD_POLL_INTERVAL_SECS` cooldown and use a separate
/// per-sweep budget so persistent holds never starve fresh listings).
#[allow(clippy::type_complexity)]
fn discover_pending_confirmation_accounts(
    cfg: &MarketBatchConfig,
    loopback_mode: bool,
    ts_ms: i64,
) -> std::result::Result<(Vec<(String, Vec<String>)>, Vec<(String, Vec<String>)>, Vec<String>), String>
{
    if cfg.dry_run {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    if loopback_mode {
        if cfg.fixture_cookies_header.is_none() {
            return Ok((Vec::new(), Vec::new(), Vec::new()));
        }
    } else if !cfg.enable_live_session || !cfg.enable_live_market {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let fixture_has_valid_secret = cfg
        .fixture_identity_secret
        .as_deref()
        .is_some_and(|s| validate_identity_secret_b64(s).is_ok());

    let data_dir = guard_data_dir(&cfg.data_dir)?;
    let mut disabled_profiles = BTreeSet::new();
    let mut active_pool_profiles = BTreeSet::new();
    let mut profiles_with_valid_identity_secret = BTreeSet::new();
    let mut ledger_errors = Vec::new();
    if !loopback_mode {
        let accounts = list_pool_accounts_readonly(&data_dir)
            .map_err(|e| format!("failed to read accounts store (fail-closed): {e}"))?;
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

    let bucket = if loopback_mode {
        "loopback-accounts"
    } else {
        "accounts"
    };
    let bucket_dir = data_dir.join(bucket);
    if !bucket_dir.is_dir() {
        return Ok((Vec::new(), Vec::new(), ledger_errors));
    }

    let held_cooldown_ms = if cfg.fast_poll_for_test && loopback_mode {
        0
    } else {
        HELD_POLL_COOLDOWN_MS
    };

    // (has_prior_error, oldest_updated_at_ms, profile, request_ids)
    let mut grouped: Vec<(bool, i64, String, Vec<String>)> = Vec::new();
    // (oldest_updated_at_ms, profile, request_ids)
    let mut grouped_held: Vec<(i64, String, Vec<String>)> = Vec::new();
    let rd = std::fs::read_dir(&bucket_dir)
        .map_err(|e| format!("failed to scan {}: {e}", bucket_dir.display()))?;
    for entry_res in rd {
        let Ok(entry) = entry_res else { continue };
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok((canonical, _)) = canonicalize_account_identity(&name, None) else {
            continue;
        };
        if let Some(allowed) = cfg.allowed_profiles.as_ref() {
            if !allowed.contains(&canonical) {
                continue;
            }
        }
        if disabled_profiles.contains(&canonical) {
            continue;
        }
        if !loopback_mode && !active_pool_profiles.contains(&canonical) {
            continue;
        }
        let can_approve_2fa = cfg.auto_confirm_2fa
            && if loopback_mode {
                fixture_has_valid_secret
            } else {
                profiles_with_valid_identity_secret.contains(&canonical)
            };
        let Ok(db_path) = account_ledger_path_for_mode(&data_dir, &canonical, loopback_mode) else {
            continue;
        };
        if !matches!(check_regular_db_file(&db_path), Ok(true)) {
            continue;
        }
        if !matches!(
            check_existing_account_block(&data_dir, &canonical, loopback_mode),
            Ok(None)
        ) {
            continue;
        }
        match list_market_listings_readonly(&db_path, Some(&canonical)) {
            Ok(rows) => {
                let stranded_confirm_ids: BTreeSet<String> =
                    match find_listing_ids_with_in_flight_confirmations_readonly(
                        &db_path, &canonical, &rows,
                    ) {
                        Ok(ids) => ids.into_iter().collect(),
                        Err(e) => {
                            ledger_errors.push(sanitize_public_error(&format!(
                                "{canonical} confirmation-intent scan: {e}"
                            )));
                            BTreeSet::new()
                        }
                    };
                let mut pending: Vec<MarketListingLedgerRecord> = Vec::new();
                let mut held_due: Vec<(i64, MarketListingLedgerRecord)> = Vec::new();
                for r in rows {
                    let is_stranded = stranded_confirm_ids.contains(&r.request_id)
                        && has_listing_id_or_order_fingerprint(&r);
                    let is_eligible = (is_pending_confirmation_status(&r.listing_status)
                        && (is_readonly_verification_eligible(&r)
                            || is_2fa_approval_eligible(&r, can_approve_2fa)))
                        || is_stranded;
                    if !is_eligible {
                        continue;
                    }
                    if !is_stranded && is_known_held_listing_row(&r) {
                        let effective_ts = effective_held_poll_timestamp_ms(
                            &db_path,
                            &canonical,
                            &r.request_id,
                            r.updated_at_ms,
                        );
                        if held_cooldown_ms > 0
                            && effective_ts > 0
                            && ts_ms.saturating_sub(effective_ts) < held_cooldown_ms
                        {
                            continue;
                        }
                        held_due.push((effective_ts, r));
                        } else {
                            pending.push(r);
                        }
                    }
                    if !pending.is_empty() {
                        // Throttle repeatedly failing non-held rows (10m cooldown) so stuck
                        // confirmations do not hammer Steam every 60s sweep.
                        const FAILED_CONFIRM_COOLDOWN_MS: i64 = 10 * 60 * 1_000;
                        if !loopback_mode {
                            pending.retain(|r| {
                                let has_err = r
                                    .last_error
                                    .as_deref()
                                    .map(str::trim)
                                    .is_some_and(|e| !e.is_empty());
                                !has_err
                                    || stranded_confirm_ids.contains(&r.request_id)
                                    || r.updated_at_ms <= 0
                                    || ts_ms.saturating_sub(r.updated_at_ms)
                                        >= FAILED_CONFIRM_COOLDOWN_MS
                            });
                        }
                    }
                    if !pending.is_empty() {
                    pending.sort_by_key(|r| r.updated_at_ms);
                    let any_fresh = pending.iter().any(|r| {
                        r.last_error
                            .as_deref()
                            .map(str::trim)
                            .is_none_or(str::is_empty)
                    });
                    let oldest = pending.first().map(|r| r.updated_at_ms).unwrap_or(0);
                    let req_ids = pending.into_iter().map(|r| r.request_id).collect();
                    grouped.push((!any_fresh, oldest, canonical.clone(), req_ids));
                }
                if !held_due.is_empty() {
                    held_due.sort_by_key(|(eff_ts, _)| *eff_ts);
                    let oldest = held_due.first().map(|(eff_ts, _)| *eff_ts).unwrap_or(0);
                    let req_ids = held_due.into_iter().map(|(_, r)| r.request_id).collect();
                    grouped_held.push((oldest, canonical, req_ids));
                }
            }
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!(
                    "{canonical} pending-confirm scan: {e}"
                )));
            }
        }
    }

    grouped.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
    grouped_held.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok((
        grouped
            .into_iter()
            .map(|(_, _, p, ids)| (p, ids))
            .collect(),
        grouped_held
            .into_iter()
            .map(|(_, p, ids)| (p, ids))
            .collect(),
        ledger_errors,
    ))
}

async fn sleep_or_stop(stop_rx: &Option<watch::Receiver<bool>>, dur: Duration) -> bool {
    if let Some(rx) = stop_rx {
        if *rx.borrow() {
            return true;
        }
        let mut rx_clone = rx.clone();
        tokio::select! {
            biased;
            _ = async {
                while !*rx_clone.borrow() {
                    if rx_clone.changed().await.is_err() {
                        break;
                    }
                }
            } => *rx_clone.borrow(),
            _ = tokio::time::sleep(dur) => *rx.borrow(),
        }
    } else {
        tokio::time::sleep(dur).await;
        false
    }
}

/// Authoritatively recovers `awaiting_confirmation` / `unverified_on_mylistings` rows for ONE
/// account using a single Steam web cookie session:
/// 1. Reads `/market/mylistings/` first: already-`listed` rows immediately settle to `verified_active`.
/// 2. For rows still in `state == "confirmation"`, approves ONLY the exact `creator_id == listing_id`
///    mobile confirmation (zero double-sell risk), then re-verifies `/market/mylistings/`.
/// 3. For rows absent from `mylistings` (e.g. instant buy-order fill or expired confirmation),
///    checks `/market/myhistory/` (`verified_sold`) and `/inventory/5045040/2` (resets expired
///    unconfirmed items back to `inventory_ready` so the next batch sweep re-lists cleanly).
async fn recover_account_pending_confirmations(
    cfg: &MarketBatchConfig,
    profile: &str,
    request_ids: &[String],
    loopback_mode: bool,
    gate: &SteamRequestGate,
    stop_rx: &Option<watch::Receiver<bool>>,
) -> std::result::Result<Vec<MarketBatchItemOutcome>, String> {
    if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
        return Err("CANCELLED_BY_SHUTDOWN: halted before pending confirmation recovery".into());
    }
    let data_dir = guard_data_dir(&cfg.data_dir)?;
    let (canonical_profile, canonical_steam_id) = canonicalize_account_identity(profile, None)?;
    if !loopback_mode {
        platform_pool::pool_import::ensure_steam_id_not_disabled_in_pool(&data_dir, &canonical_steam_id)?;
    }

    let ledger_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, loopback_mode)?;
    let acct_dir = ledger_db
        .parent()
        .ok_or_else(|| "invalid account ledger parent directory".to_string())?;
    let _lock = acquire_exclusive_lock_file(acct_dir, "market.lock")?;
    if let Some(block) = check_existing_account_block(&data_dir, &canonical_profile, loopback_mode)
        .map_err(|e| format!("failed to inspect account block: {e}"))?
    {
        return Err(format!(
            "pending confirmation skipped (account blocked: {}): {}",
            block.reason_code, block.message
        ));
    }

    let target_set: BTreeSet<&str> = request_ids.iter().map(String::as_str).collect();
    let all_rows = list_market_listings_readonly(&ledger_db, Some(&canonical_profile))
        .map_err(|e| format!("failed to read ledger listings: {e}"))?;
    let stranded_confirm_ids: BTreeSet<String> =
        find_listing_ids_with_in_flight_confirmations_readonly(
            &ledger_db,
            &canonical_profile,
            &all_rows,
        )
        .map_err(|e| format!("failed to inspect in-flight confirmation intents: {e}"))?
        .into_iter()
        .collect();
    let mut pending_rows: Vec<MarketListingLedgerRecord> = all_rows
        .into_iter()
        .filter(|r| {
            target_set.contains(r.request_id.as_str())
                && has_listing_id_or_order_fingerprint(r)
                && ((!r.verified_on_mylistings
                    && is_pending_confirmation_status(&r.listing_status))
                    || stranded_confirm_ids.contains(&r.request_id))
        })
        .collect();
    if pending_rows.is_empty() {
        return Ok(Vec::new());
    }

    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut clash_group_id: Option<String> = None;
    let mut _resident_group_lease = None;
    let proxy = if loopback_mode {
        ProxySpec::Direct
    } else {
        match resolve_account_proxy_binding(&data_dir, &canonical_steam_id) {
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                return Err(format!("pending confirmation skipped (proxy blocked/invalid): {reason}"));
            }
            AccountProxyBindingResolution::Direct => ProxySpec::Direct,
            AccountProxyBindingResolution::ManualProxy(spec) => spec,
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let (spec, gid, lease) = crate::price_refresh::resolve_market_clash_proxy_or_spawn(
                    &data_dir,
                    &sel,
                    cfg.clash_config.as_deref(),
                    cfg.allow_insecure_tls,
                    &mihomo_pool,
                    "pending confirmation recovery",
                )
                .await?;
                clash_group_id = gid;
                _resident_group_lease = lease;
                spec
            }
            AccountProxyBindingResolution::Unbound => {
                return Err("pending confirmation skipped: account has no bound proxy".into());
            }
        }
    };

    let comm_origin = cfg.loopback_community_origin.as_deref();
    let api_origin = cfg.loopback_steam_api_origin.as_deref();

    let work_res = async {
        // Require `identity_secret` ONLY at the 2FA approval branch so read-only verification of
        // `listed_pending_verify` / `unverified_on_mylistings` / already-attempted confirmations
        // works even when `auto_confirm_2fa = false` or `identity_secret` is absent.
        let (cookies_header, id_secret_opt) = if loopback_mode {
            let cookies = cfg
                .fixture_cookies_header
                .clone()
                .ok_or_else(|| "loopback pending confirmation requires fixture_cookies_header".to_string())?;
            let sec = cfg
                .fixture_identity_secret
                .as_deref()
                .filter(|s| validate_identity_secret_b64(s).is_ok())
                .map(String::from);
            (cookies, sec)
        } else {
            let cred = load_credential_from_pool(&data_dir, &canonical_steam_id)?;
            let sec = cred
                .identity_secret
                .as_deref()
                .filter(|s| validate_identity_secret_b64(s).is_ok())
                .map(String::from);
            let wc = crate::price_refresh::acquire_market_web_cookies(
                &data_dir,
                &canonical_steam_id,
                &cred,
                &proxy,
                cfg.steamkit_exe.as_deref(),
                stop_rx.as_ref(),
                &format!("confirmation recovery ({canonical_profile})"),
            )
            .await?;
            (wc.cookies_header.clone(), sec)
        };
        let can_approve_2fa = cfg.auto_confirm_2fa && id_secret_opt.is_some();

        let initial_listings = match read_listings(
            &canonical_steam_id,
            &cookies_header,
            &proxy,
            gate,
            comm_origin,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                if !matches!(
                    e,
                    a3_market::community::CommunityError::Cancelled(_)
                        | a3_market::community::CommunityError::GateThrottled { .. }
                ) {
                    let held_req_ids: Vec<String> = pending_rows
                        .iter()
                        .filter(|r| is_known_held_listing_row(r))
                        .map(|r| r.request_id.clone())
                        .collect();
                    record_held_poll_attempts_for_db(
                        &ledger_db,
                        &canonical_profile,
                        &held_req_ids,
                        now_ms(),
                    );
                }
                return Err(format!("confirmation recovery read_listings failed: {e}"));
            }
        };

        enum Phase0aListingMatch {
            Listed(String),
            Confirmation(String),
            Held(String),
        }

        let mut outcomes: BTreeMap<String, MarketBatchItemOutcome> = BTreeMap::new();
        let mut need_confirm_indices: Vec<usize> = Vec::new();
        let mut held_on_mylistings_indices: Vec<usize> = Vec::new();
        let mut absent_from_mylistings_indices: Vec<usize> = Vec::new();
        let mut sell_dispatch_ms: Vec<Option<i64>> = vec![None; pending_rows.len()];
        let was_already_terminal: Vec<bool> = pending_rows
            .iter()
            .map(|r| matches!(r.listing_status.as_str(), "verified_active" | "verified_sold"))
            .collect();
        let was_known_held: Vec<bool> = pending_rows
            .iter()
            .map(is_known_held_listing_row)
            .collect();

        for (idx, row) in pending_rows.iter_mut().enumerate() {
            let asset_id = row.steam_item_id.as_deref().unwrap_or("");
            sell_dispatch_ms[idx] = find_latest_market_sell_dispatch_ms_readonly(
                &ledger_db,
                &canonical_profile,
                &row.request_id,
                asset_id,
            )
            .map_err(|e| format!("failed to inspect sell dispatch timestamp: {e}"))?;

            let existing_lid = row
                .steam_listing_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);

            let matched_listing = if let Some(ref lid) = existing_lid {
                initial_listings.listings.iter().find_map(|r| {
                    if r.listing_id != *lid {
                        return None;
                    }
                    match r.state.as_str() {
                        "listed" => Some(Phase0aListingMatch::Listed(r.listing_id.clone())),
                        "confirmation" => {
                            Some(Phase0aListingMatch::Confirmation(r.listing_id.clone()))
                        }
                        "held" => Some(Phase0aListingMatch::Held(r.listing_id.clone())),
                        _ => None,
                    }
                })
            } else {
                // Missing `steam_listing_id` (e.g. `listed_pending_verify` when Steam omitted
                // listingid on sellitem ACK): adopt ONLY from a complete snapshot with a unique
                // exact order match covering the dispatch window (including `held` listings as
                // positive live evidence).
                let Some(expected) = expected_order_from_row(&canonical_steam_id, row, 1) else {
                    let clean = preserve_known_held_on_inconclusive(
                        was_known_held[idx],
                        "pending listing missing steam_listing_id and incomplete order fingerprint (fail-closed)".to_string(),
                    );
                    row.last_error = Some(clean.clone());
                    row.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, row);
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: false,
                            status: "failed".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: None,
                            verified_on_mylistings: false,
                            error: Some(clean),
                        },
                    );
                    continue;
                };
                let Some(dispatch_ms) = sell_dispatch_ms[idx].filter(|&ms| ms > 0) else {
                    let clean = preserve_known_held_on_inconclusive(
                        was_known_held[idx],
                        "pending listing missing steam_listing_id and durable sell dispatch timestamp (fail-closed; no adoption/requeue/expiry)".to_string(),
                    );
                    row.last_error = Some(clean.clone());
                    row.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, row);
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: false,
                            status: "failed".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: None,
                            verified_on_mylistings: false,
                            error: Some(clean),
                        },
                    );
                    continue;
                };
                let after = dispatch_ms.saturating_sub(60_000);
                match adopt_unique_listing_from_snapshot(&initial_listings, &expected, after, true)
                {
                    ListingAdoptionDecision::Matched(r) => match r.state.as_str() {
                        "listed" => Some(Phase0aListingMatch::Listed(r.listing_id.clone())),
                        "confirmation" => {
                            Some(Phase0aListingMatch::Confirmation(r.listing_id.clone()))
                        }
                        "held" => Some(Phase0aListingMatch::Held(r.listing_id.clone())),
                        _ => None,
                    },
                    ListingAdoptionDecision::Absent => None,
                    ListingAdoptionDecision::Incomplete => {
                        let clean = preserve_known_held_on_inconclusive(
                            was_known_held[idx],
                            "pending listing missing steam_listing_id and read_listings incomplete or missing listing timestamp (fail-closed)".to_string(),
                        );
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: None,
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                        continue;
                    }
                    ListingAdoptionDecision::Ambiguous(n) => {
                        let clean = preserve_known_held_on_inconclusive(
                            was_known_held[idx],
                            format!(
                                "pending listing missing steam_listing_id matched {n} ambiguous mylistings entries (fail-closed)"
                            ),
                        );
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: None,
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                        continue;
                    }
                }
            };

            match matched_listing {
                Some(Phase0aListingMatch::Listed(lid)) => {
                    let ts = now_ms();
                    row.steam_listing_id = Some(lid.clone());
                    row.listing_status = "verified_active".into();
                    row.confirmation_state = Some("approved".into());
                    row.verified_on_mylistings = true;
                    row.last_error = None;
                    row.updated_at_ms = ts;
                    settle_market_confirmation_readback(
                        &ledger_db,
                        &canonical_profile,
                        row,
                        &lid,
                        true,
                        &json!({"reconciledVia": "mylistings_listed"}),
                        ts,
                    )
                    .map_err(|e| e.to_string())?;
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: true,
                            status: "confirmation_verified_active".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: row.steam_listing_id.clone(),
                            verified_on_mylistings: true,
                            error: None,
                        },
                    );
                }
                Some(Phase0aListingMatch::Held(lid)) => {
                    // Positive live evidence: Steam placed this listing in `listings_on_hold`.
                    // Retain its `steam_listing_id`, stay in read-only polling, and NEVER
                    // trigger fresh 2FA approval, absence-based requeue, or 24h expiry.
                    held_on_mylistings_indices.push(idx);
                    let ts = now_ms();
                    let clean = format!(
                        "listing observed on mylistings in state=held (listingId={lid}); read-only polling only"
                    );
                    row.steam_listing_id = Some(lid.clone());
                    row.listing_status = "unverified_on_mylistings".into();
                    row.verified_on_mylistings = false;
                    row.last_error = Some(clean);
                    row.updated_at_ms = ts;
                    settle_market_confirmation_readback(
                        &ledger_db,
                        &canonical_profile,
                        row,
                        &lid,
                        true,
                        &json!({"reconciledVia": "mylistings_held", "listingId": lid, "state": "held"}),
                        ts,
                    )
                    .map_err(|e| e.to_string())?;
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: true,
                            status: "held_on_mylistings_readonly".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: row.steam_listing_id.clone(),
                            verified_on_mylistings: false,
                            error: None,
                        },
                    );
                }
                Some(Phase0aListingMatch::Confirmation(lid)) => {
                    // `state == "confirmation"`: adopt recovered unique listing_id if it was missing.
                    row.steam_listing_id = Some(lid.clone());
                    // Treat `unknown` / `attempting` / `approved` AND any in-flight or committed
                    // `market_confirm_2fa` intent for `(profile, lid)` as read-only verification
                    // initially; however, if fresh Steam `mylistings` proves this exact `lid` is
                    // STILL sitting in `state == "confirmation"` after a 2-minute cooldown and no
                    // `committed` attempt exists, allow bounded idempotent re-approval (max 3 total
                    // attempts) so a lost `ajaxop` response never deadlocks the account forever.
                    const CONFIRM_UNKNOWN_RETRY_COOLDOWN_MS: i64 = 120_000;
                    const MAX_CONFIRM_DISPATCH_ATTEMPTS: usize = 3;
                    let mut already_attempted = matches!(
                        row.confirmation_state.as_deref(),
                        Some("unknown" | "attempting" | "approved")
                    ) || has_attempted_or_committed_market_confirmation_readonly(
                        &ledger_db,
                        &canonical_profile,
                        &lid,
                    )
                    .map_err(|e| format!("failed to inspect 2FA confirmation attempt state: {e}"))?;
                    if already_attempted
                        && can_approve_2fa
                        && row.confirmation_state.as_deref() != Some("approved")
                        && requeue_stale_market_confirmation_for_retry(
                            &ledger_db,
                            &canonical_profile,
                            &row.request_id,
                            &lid,
                            CONFIRM_UNKNOWN_RETRY_COOLDOWN_MS,
                            MAX_CONFIRM_DISPATCH_ATTEMPTS,
                            now_ms(),
                        )
                        .map_err(|e| format!("failed to requeue stale 2FA confirmation: {e}"))?
                    {
                        row.confirmation_state = Some("pending".into());
                        row.last_error = None;
                        row.updated_at_ms = now_ms();
                        already_attempted = false;
                    }
                    if already_attempted {
                        let clean = "2fa confirmation previously attempted/approved/in-flight; read-only verification only (skipping re-approve)".to_string();
                        if row.confirmation_state.as_deref() != Some("approved") {
                            row.confirmation_state = Some("unknown".into());
                        }
                        row.listing_status = "awaiting_confirmation".into();
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        upsert_market_listing(&ledger_db, row).map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "confirmation_unknown_readonly".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    } else if can_approve_2fa {
                        if existing_lid.is_none() {
                            row.listing_status = "awaiting_confirmation".into();
                            row.confirmation_state = Some("pending".into());
                            row.updated_at_ms = now_ms();
                            upsert_market_listing(&ledger_db, row).map_err(|e| e.to_string())?;
                        }
                        need_confirm_indices.push(idx);
                    } else {
                        let clean = "listing requires 2FA confirmation but auto_confirm_2fa/identity_secret unavailable (read-only verification only)".to_string();
                        row.listing_status = "awaiting_confirmation".into();
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        upsert_market_listing(&ledger_db, row).map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "awaiting_confirmation_readonly".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
                None => {
                    absent_from_mylistings_indices.push(idx);
                }
            }
        }

        let mut approved_or_unknown_indices: Vec<usize> = Vec::new();
        if !need_confirm_indices.is_empty() {
            let Some(id_secret) = id_secret_opt.as_deref() else {
                return Err("2FA confirmation approval branch requires valid identitySecret".into());
            };
            if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Err("CANCELLED_BY_SHUTDOWN: halted before mobile confirmation fetch".into());
            }
            let offset_secs =
                query_steam_time_offset(&canonical_steam_id, &proxy, gate, api_origin)
                    .await
                    .map_err(|e| format!("confirmation recovery QueryTime failed: {e}"))?;
            let t_now = chrono::Utc::now().timestamp() + offset_secs;
            let confs = fetch_mobile_confirmations(
                &canonical_steam_id,
                id_secret,
                t_now,
                &cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
            .await
            .map_err(|e| format!("confirmation recovery fetch_mobile_confirmations failed: {e}"))?;

            for &idx in &need_confirm_indices {
                if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    break;
                }
                let row = &mut pending_rows[idx];
                let lid = row.steam_listing_id.as_deref().unwrap_or_default().to_string();
                let attempt_ts = now_ms();
                let attempt_id = format!(
                    "confirm_attempt:{}:{}:{}",
                    row.request_id,
                    lid,
                    uuid::Uuid::new_v4().simple()
                );
                let conf_hash = confirmation_payload_hash(&canonical_profile, &row.request_id, &lid);
                match begin_market_confirmation_attempt(
                    &ledger_db,
                    &canonical_profile,
                    &row.request_id,
                    &lid,
                    &attempt_id,
                    &conf_hash,
                    attempt_ts,
                ) {
                    Ok(WriteIntentDecision::New) => {}
                    Ok(WriteIntentDecision::InFlightUnknown(_))
                    | Ok(WriteIntentDecision::AlreadyCommitted(_)) => {
                        if row.confirmation_state.as_deref() != Some("approved") {
                            row.confirmation_state = Some("unknown".into());
                        }
                        row.last_error = Some(
                            "2fa confirmation already attempted/committed; switching to read-only verification"
                                .into(),
                        );
                        row.updated_at_ms = now_ms();
                        upsert_market_listing(&ledger_db, row).map_err(|e| e.to_string())?;
                        approved_or_unknown_indices.push(idx);
                        continue;
                    }
                    Err(e) => {
                        let clean = sanitize_public_error(&format!(
                            "begin_market_confirmation_attempt blocked (fail-closed): {e}"
                        ));
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                        continue;
                    }
                }
                match approve_mobile_confirmation(
                    &canonical_steam_id,
                    id_secret,
                    t_now,
                    &confs,
                    &lid,
                    &cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await
                {
                    Ok(ApproveConfirmationOutcome::Accepted) => {
                        let ts = now_ms();
                        row.confirmation_state = Some("approved".into());
                        row.last_error = None;
                        row.updated_at_ms = ts;
                        finish_market_confirmation_attempt(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_id,
                            row,
                            MarketConfirmAttemptOutcome::Accepted,
                            &json!({"outcome": "accepted"}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        approved_or_unknown_indices.push(idx);
                    }
                    Ok(ApproveConfirmationOutcome::Unknown { reason }) => {
                        let ts = now_ms();
                        let clean_reason = sanitize_public_error(&reason);
                        row.confirmation_state = Some("unknown".into());
                        row.last_error = Some(sanitize_public_error(&format!(
                            "2fa confirmation unknown (verifying via mylistings): {clean_reason}"
                        )));
                        row.updated_at_ms = ts;
                        finish_market_confirmation_attempt(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_id,
                            row,
                            MarketConfirmAttemptOutcome::Unknown,
                            &json!({"outcome": "unknown", "reason": clean_reason}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        approved_or_unknown_indices.push(idx);
                    }
                    Err(a3_market::listing::ListingError::Community(
                        a3_market::community::CommunityError::Cancelled(msg),
                    )) => {
                        let ts = now_ms();
                        row.confirmation_state = Some("pending".into());
                        row.updated_at_ms = ts;
                        let _ = finish_market_confirmation_attempt(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_id,
                            row,
                            MarketConfirmAttemptOutcome::RejectedBeforeDispatch,
                            &json!({"outcome": "cancelled"}),
                            ts,
                        );
                        return Err(msg);
                    }
                    Err(e) => {
                        let ts = now_ms();
                        let clean = sanitize_public_error(&format!(
                            "2fa confirmation retry failed for listingId={lid}: {e}"
                        ));
                        row.confirmation_state = Some("pending".into());
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = ts;
                        finish_market_confirmation_attempt(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_id,
                            row,
                            MarketConfirmAttemptOutcome::RejectedBeforeDispatch,
                            &json!({"outcome": "pre_dispatch_error", "error": clean}),
                            ts,
                        )
                        .map_err(|fe| fe.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
            }
        }

        // Re-verify any newly confirmed rows on /market/mylistings/.
        let mut still_unresolved_indices: Vec<usize> = absent_from_mylistings_indices.clone();
        if !approved_or_unknown_indices.is_empty() {
            let wait = if cfg.fast_poll_for_test {
                Duration::from_millis(20)
            } else {
                Duration::from_millis(2_500)
            };
            if !sleep_or_stop(stop_rx, wait).await {
                if let Ok(re_listings) = read_listings(
                    &canonical_steam_id,
                    &cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await
                {
                    for &idx in &approved_or_unknown_indices {
                        let row = &mut pending_rows[idx];
                        let lid = row.steam_listing_id.as_deref().unwrap_or_default().to_string();
                        if re_listings
                            .listings
                            .iter()
                            .any(|r| r.listing_id == lid && r.state == "listed")
                        {
                            let ts = now_ms();
                            row.listing_status = "verified_active".into();
                            row.confirmation_state = Some("approved".into());
                            row.verified_on_mylistings = true;
                            row.last_error = None;
                            row.updated_at_ms = ts;
                            settle_market_confirmation_readback(
                                &ledger_db,
                                &canonical_profile,
                                row,
                                &lid,
                                true,
                                &json!({"reconciledVia": "post_confirm_mylistings_listed"}),
                                ts,
                            )
                            .map_err(|e| e.to_string())?;
                            outcomes.insert(
                                row.request_id.clone(),
                                MarketBatchItemOutcome {
                                    profile: canonical_profile.clone(),
                                    request_id: row.request_id.clone(),
                                    ok: true,
                                    status: "confirmation_verified_active".into(),
                                    currency: row.currency,
                                    buyer_fen: row.buyer_fen,
                                    steam_listing_id: row.steam_listing_id.clone(),
                                    verified_on_mylistings: true,
                                    error: None,
                                },
                            );
                        } else if re_listings
                            .listings
                            .iter()
                            .any(|r| r.listing_id == lid && r.state == "held")
                        {
                            held_on_mylistings_indices.push(idx);
                            let ts = now_ms();
                            let clean = format!(
                                "post-confirmation listing observed on mylistings in state=held (listingId={lid}); read-only polling only"
                            );
                            row.listing_status = "unverified_on_mylistings".into();
                            row.verified_on_mylistings = false;
                            row.last_error = Some(clean);
                            row.updated_at_ms = ts;
                            settle_market_confirmation_readback(
                                &ledger_db,
                                &canonical_profile,
                                row,
                                &lid,
                                true,
                                &json!({"reconciledVia": "post_confirm_mylistings_held", "listingId": lid, "state": "held"}),
                                ts,
                            )
                            .map_err(|e| e.to_string())?;
                            outcomes.insert(
                                row.request_id.clone(),
                                MarketBatchItemOutcome {
                                    profile: canonical_profile.clone(),
                                    request_id: row.request_id.clone(),
                                    ok: true,
                                    status: "held_on_mylistings_readonly".into(),
                                    currency: row.currency,
                                    buyer_fen: row.buyer_fen,
                                    steam_listing_id: row.steam_listing_id.clone(),
                                    verified_on_mylistings: false,
                                    error: None,
                                },
                            );
                        } else {
                            still_unresolved_indices.push(idx);
                        }
                    }
                } else {
                    still_unresolved_indices.extend(approved_or_unknown_indices.iter().copied());
                }
            }
        }

        // Check /market/myhistory/ for instant-sold listings (both newly approved and previously absent).
        let mut need_inventory_check_indices: Vec<usize> = Vec::new();
        if !still_unresolved_indices.is_empty()
            && !stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
        {
            match read_recent_market_sales_page(
                &canonical_steam_id,
                &cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
            .await
            {
                Ok(sales_page) => {
                    let ts_sales = now_ms();
                    let _ = persist_myhistory_sales_to_ledger(
                        &ledger_db,
                        &canonical_profile,
                        &canonical_steam_id,
                        &sales_page.sales,
                        ts_sales,
                    );
                    let sales = &sales_page.sales;
                    enum PendingSaleCheck<'a> {
                        Matched(&'a a3_market::SteamMarketSoldRecord),
                        Ambiguous(usize),
                        IncompleteFingerprint,
                        InsufficientEvidence(&'static str),
                        NotFoundExactId,
                        AbsentCoveredIdless,
                    }
                    for &idx in &still_unresolved_indices {
                        if held_on_mylistings_indices.contains(&idx) {
                            continue;
                        }
                        let row = &mut pending_rows[idx];
                        let existing_lid = row
                            .steam_listing_id
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                        let sale_check = if let Some(ref lid) = existing_lid {
                            let by_lid: Vec<_> = sales
                                .iter()
                                .filter(|s| s.steam_id == canonical_steam_id && s.listing_id == *lid)
                                .collect();
                            match by_lid.len() {
                                0 => {
                                    let expected_opt =
                                        expected_order_from_row(&canonical_steam_id, row, 1);
                                    let after_opt = sell_dispatch_ms[idx]
                                        .filter(|&d| d > 0)
                                        .or_else(|| {
                                            (row.created_at_ms > 0).then_some(row.created_at_ms)
                                        })
                                        .map(|d| d.saturating_sub(60_000));
                                    if has_compatible_incomplete_seller_sale_for_listing(
                                        &sales_page,
                                        &canonical_steam_id,
                                        lid,
                                        expected_opt.as_ref(),
                                        after_opt,
                                    ) {
                                        PendingSaleCheck::InsufficientEvidence(
                                            "incomplete seller-side myhistory sale event compatible with expected listing",
                                        )
                                    } else {
                                        PendingSaleCheck::NotFoundExactId
                                    }
                                }
                                1 => PendingSaleCheck::Matched(by_lid[0]),
                                n => PendingSaleCheck::Ambiguous(n),
                            }
                        } else if let Some(expected) =
                            expected_order_from_row(&canonical_steam_id, row, 1)
                        {
                            // ID-less sale recovery strictly requires durable `sell_dispatch_ms`
                            // (no queue `created_at_ms` fallback), full non-truncated page
                            // coverage of the dispatch window, exact quote fields, and uniqueness.
                            match decide_idless_sale_from_page(
                                &sales_page,
                                &expected,
                                sell_dispatch_ms[idx],
                            ) {
                                IdlessSaleDecision::UniqueMatch(sale) => {
                                    PendingSaleCheck::Matched(sale)
                                }
                                IdlessSaleDecision::Ambiguous(n) => PendingSaleCheck::Ambiguous(n),
                                IdlessSaleDecision::AbsentCovered => {
                                    PendingSaleCheck::AbsentCoveredIdless
                                }
                                IdlessSaleDecision::InsufficientEvidence { reason } => {
                                    PendingSaleCheck::InsufficientEvidence(reason)
                                }
                            }
                        } else {
                            PendingSaleCheck::IncompleteFingerprint
                        };
                        match sale_check {
                            PendingSaleCheck::Matched(sale) => {
                                let ts = now_ms();
                                let lid = sale.listing_id.clone();
                                row.steam_listing_id = Some(lid.clone());
                                row.listing_status = "verified_sold".into();
                                row.confirmation_state = Some("approved".into());
                                row.verified_on_mylistings = false;
                                row.seller_fen = Some(sale.seller_fen);
                                if sale.fee_fen.is_some() {
                                    row.fee_fen = sale.fee_fen;
                                }
                                if sale.buyer_fen.is_some() {
                                    row.buyer_fen = sale.buyer_fen;
                                }
                                row.last_error = None;
                                row.updated_at_ms = ts;
                                settle_market_confirmation_readback(
                                    &ledger_db,
                                    &canonical_profile,
                                    row,
                                    &lid,
                                    true,
                                    &json!({"reconciledVia": "myhistory_sold", "purchaseId": sale.purchase_id}),
                                    ts,
                                )
                                .map_err(|e| e.to_string())?;
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: true,
                                        status: "confirmation_verified_sold".into(),
                                        currency: Some(sale.currency),
                                        buyer_fen: sale.buyer_fen.or(row.buyer_fen),
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: None,
                                    },
                                );
                            }
                            PendingSaleCheck::Ambiguous(n) => {
                                let clean = preserve_known_held_on_inconclusive(
                                    was_known_held[idx],
                                    format!(
                                        "pending confirmation matched {n} ambiguous myhistory sales (fail-closed; no requeue)"
                                    ),
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = now_ms();
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: Some(clean),
                                    },
                                );
                            }
                            PendingSaleCheck::IncompleteFingerprint => {
                                let clean = preserve_known_held_on_inconclusive(
                                    was_known_held[idx],
                                    "pending confirmation missing steam_listing_id and durable order fingerprint (fail-closed; no requeue)".to_string(),
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = now_ms();
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: Some(clean),
                                    },
                                );
                            }
                            PendingSaleCheck::InsufficientEvidence(reason) => {
                                let clean = preserve_known_held_on_inconclusive(
                                    was_known_held[idx],
                                    format!(
                                        "pending confirmation ID-less myhistory check insufficient evidence: {reason} (fail-closed; no requeue)"
                                    ),
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = now_ms();
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: Some(clean),
                                    },
                                );
                            }
                            PendingSaleCheck::AbsentCoveredIdless => {
                                if was_already_terminal[idx] {
                                    let clean = "stranded confirmation intent on terminal listing not observed on mylistings/myhistory (fail-closed)".to_string();
                                    row.last_error = Some(clean.clone());
                                    row.updated_at_ms = now_ms();
                                    let _ = upsert_market_listing(&ledger_db, row);
                                    outcomes.insert(
                                        row.request_id.clone(),
                                        MarketBatchItemOutcome {
                                            profile: canonical_profile.clone(),
                                            request_id: row.request_id.clone(),
                                            ok: false,
                                            status: "failed".into(),
                                            currency: row.currency,
                                            buyer_fen: row.buyer_fen,
                                            steam_listing_id: row.steam_listing_id.clone(),
                                            verified_on_mylistings: row.verified_on_mylistings,
                                            error: Some(clean),
                                        },
                                    );
                                } else if absent_from_mylistings_indices.contains(&idx)
                                    && initial_listings.complete
                                {
                                    need_inventory_check_indices.push(idx);
                                } else {
                                    let clean = preserve_known_held_on_inconclusive(
                                        was_known_held[idx],
                                        "pending confirmation recovery read_listings incomplete or not absent (fail-closed; no requeue)".to_string(),
                                    );
                                    row.last_error = Some(clean.clone());
                                    row.updated_at_ms = now_ms();
                                    let _ = upsert_market_listing(&ledger_db, row);
                                    outcomes.insert(
                                        row.request_id.clone(),
                                        MarketBatchItemOutcome {
                                            profile: canonical_profile.clone(),
                                            request_id: row.request_id.clone(),
                                            ok: false,
                                            status: "failed".into(),
                                            currency: row.currency,
                                            buyer_fen: row.buyer_fen,
                                            steam_listing_id: row.steam_listing_id.clone(),
                                            verified_on_mylistings: false,
                                            error: Some(clean),
                                        },
                                    );
                                }
                            }
                            PendingSaleCheck::NotFoundExactId => {
                                if was_already_terminal[idx] {
                                    let clean = "stranded confirmation intent on terminal listing not observed on mylistings/myhistory (fail-closed)".to_string();
                                    row.last_error = Some(clean.clone());
                                    row.updated_at_ms = now_ms();
                                    let _ = upsert_market_listing(&ledger_db, row);
                                    outcomes.insert(
                                        row.request_id.clone(),
                                        MarketBatchItemOutcome {
                                            profile: canonical_profile.clone(),
                                            request_id: row.request_id.clone(),
                                            ok: false,
                                            status: "failed".into(),
                                            currency: row.currency,
                                            buyer_fen: row.buyer_fen,
                                            steam_listing_id: row.steam_listing_id.clone(),
                                            verified_on_mylistings: row.verified_on_mylistings,
                                            error: Some(clean),
                                        },
                                    );
                                } else if absent_from_mylistings_indices.contains(&idx) {
                                    let coverage_dispatch_ms = sell_dispatch_ms[idx]
                                        .or_else(|| (row.created_at_ms > 0).then_some(row.created_at_ms));
                                    if !initial_listings.complete {
                                        let clean = preserve_known_held_on_inconclusive(
                                            was_known_held[idx],
                                            "pending confirmation recovery read_listings incomplete (fail-closed; no requeue)".to_string(),
                                        );
                                        row.last_error = Some(clean.clone());
                                        row.updated_at_ms = now_ms();
                                        let _ = upsert_market_listing(&ledger_db, row);
                                        outcomes.insert(
                                            row.request_id.clone(),
                                            MarketBatchItemOutcome {
                                                profile: canonical_profile.clone(),
                                                request_id: row.request_id.clone(),
                                                ok: false,
                                                status: "failed".into(),
                                                currency: row.currency,
                                                buyer_fen: row.buyer_fen,
                                                steam_listing_id: row.steam_listing_id.clone(),
                                                verified_on_mylistings: false,
                                                error: Some(clean),
                                            },
                                        );
                                    } else if coverage_dispatch_ms.is_none_or(|d| {
                                        !sales_page_covers_through_dispatch(&sales_page, d)
                                    }) {
                                        let clean = preserve_known_held_on_inconclusive(
                                            was_known_held[idx],
                                            "pending confirmation recovery myhistory truncated or does not cover dispatch time (fail-closed; no requeue)".to_string(),
                                        );
                                        row.last_error = Some(clean.clone());
                                        row.updated_at_ms = now_ms();
                                        let _ = upsert_market_listing(&ledger_db, row);
                                        outcomes.insert(
                                            row.request_id.clone(),
                                            MarketBatchItemOutcome {
                                                profile: canonical_profile.clone(),
                                                request_id: row.request_id.clone(),
                                                ok: false,
                                                status: "failed".into(),
                                                currency: row.currency,
                                                buyer_fen: row.buyer_fen,
                                                steam_listing_id: row.steam_listing_id.clone(),
                                                verified_on_mylistings: false,
                                                error: Some(clean),
                                            },
                                        );
                                    } else {
                                        need_inventory_check_indices.push(idx);
                                    }
                                } else {
                                    let clean = preserve_known_held_on_inconclusive(
                                        was_known_held[idx],
                                        "pending confirmation still not observed on mylistings/myhistory".to_string(),
                                    );
                                    row.last_error = Some(clean.clone());
                                    row.updated_at_ms = now_ms();
                                    let _ = upsert_market_listing(&ledger_db, row);
                                    outcomes.insert(
                                        row.request_id.clone(),
                                        MarketBatchItemOutcome {
                                            profile: canonical_profile.clone(),
                                            request_id: row.request_id.clone(),
                                            ok: false,
                                            status: "failed".into(),
                                            currency: row.currency,
                                            buyer_fen: row.buyer_fen,
                                            steam_listing_id: row.steam_listing_id.clone(),
                                            verified_on_mylistings: false,
                                            error: Some(clean),
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    let base_clean = sanitize_public_error(&format!(
                        "confirmation recovery read_recent_market_sales failed: {e}"
                    ));
                    for &idx in &still_unresolved_indices {
                        let row = &mut pending_rows[idx];
                        let clean = preserve_known_held_on_inconclusive(
                            was_known_held[idx],
                            base_clean.clone(),
                        );
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
            }
        }

        // For rows absent from both mylistings and myhistory, check if Steam expired/cancelled the
        // unconfirmed listing and returned the exact assetid back to that game's Steam inventory.
        if !need_inventory_check_indices.is_empty()
            && !stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
        {
            let mut by_app: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
            for &idx in &need_inventory_check_indices {
                if held_on_mylistings_indices.contains(&idx) {
                    continue;
                }
                if let Ok(app_id) =
                    resolve_supported_app_id_for_asset_kind(&pending_rows[idx].asset_kind)
                {
                    by_app.entry(app_id).or_default().push(idx);
                }
            }
            let inv_session_kind = if comm_origin.is_some() {
                a3_market::community::CommunitySessionKind::Fixture
            } else {
                a3_market::community::CommunitySessionKind::Live
            };
            for (app_id, app_indices) in by_app {
                if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    break;
                }
                match a3_market::read_inventory_for_app_with_session(
                    inv_session_kind,
                    app_id,
                    &canonical_steam_id,
                    &cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await
                {
                    Ok(inv) if inv.complete => {
                        for &idx in &app_indices {
                        if held_on_mylistings_indices.contains(&idx) {
                            continue;
                        }
                        let row = &mut pending_rows[idx];
                        let confirmed_absent_in_inv = row
                            .steam_item_id
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .is_some_and(|aid| !inv.assets.iter().any(|a| a.assetid == aid));
                        let expected_opt = expected_order_from_row(&canonical_steam_id, row, 1);
                        let returned_to_inv = expected_opt.as_ref().is_some_and(|expected| {
                            let observed_qty: i64 = inv
                                .assets
                                .iter()
                                .filter(|a| {
                                    a.assetid == expected.asset_id
                                        && a.marketable
                                        && !a.hash.trim().is_empty()
                                        && a.hash == expected.hash
                                })
                                .filter_map(|a| a.amount.trim().parse::<i64>().ok())
                                .filter(|&q| q > 0)
                                .fold(0i64, i64::saturating_add);
                            observed_qty >= expected.amount
                        });
                        if returned_to_inv {
                            let old_lid = row.steam_listing_id.clone().unwrap_or_default();
                            let ts = now_ms();
                            row.listing_status = "inventory_ready".into();
                            row.steam_listing_id = None;
                            row.confirmation_state = None;
                            row.verified_on_mylistings = false;
                            row.last_error = Some(
                                "unconfirmed listing expired/returned to inventory; re-queued"
                                    .into(),
                            );
                            row.updated_at_ms = ts;
                            if !old_lid.is_empty() {
                                settle_market_confirmation_readback(
                                    &ledger_db,
                                    &canonical_profile,
                                    row,
                                    &old_lid,
                                    false,
                                    &json!({"reconciledVia": "inventory_returned"}),
                                    ts,
                                )
                                .map_err(|e| e.to_string())?;
                            } else {
                                upsert_market_listing(&ledger_db, row).map_err(|e| e.to_string())?;
                            }
                            outcomes.insert(
                                row.request_id.clone(),
                                MarketBatchItemOutcome {
                                    profile: canonical_profile.clone(),
                                    request_id: row.request_id.clone(),
                                    ok: true,
                                    status: "returned_to_inventory".into(),
                                    currency: row.currency,
                                    buyer_fen: row.buyer_fen,
                                    steam_listing_id: None,
                                    verified_on_mylistings: false,
                                    error: None,
                                },
                            );
                        } else {
                            const PENDING_ABSENT_EXPIRE_MS: i64 = 24 * 60 * 60 * 1_000;
                            let ts_now = now_ms();
                            let has_in_flight_confirm =
                                has_in_flight_market_confirmation_for_listing_readonly(
                                    &ledger_db,
                                    &canonical_profile,
                                    &row.request_id,
                                    row.steam_listing_id.as_deref(),
                                )
                                .map_err(|e| {
                                    format!("failed to check in-flight 2FA confirmation intent: {e}")
                                })?;
                            // Measure 24h expiry from durable sell dispatch timestamp (falling back
                            // to immutable `row.created_at_ms` for legacy rows without a
                            // `write_intents` record). If completely absent from complete
                            // `mylistings`, covered `myhistory`, and complete `inventory` for >=24h,
                            // archive as `unresolved_expired` and abort any stranded 2FA confirm
                            // intent matching `subject_id` or `receipt_json.listingRequestId`.
                            let effective_dispatch_ms =
                                sell_dispatch_ms[idx].filter(|&d| d > 0).or_else(|| {
                                    (row.created_at_ms > 0).then_some(row.created_at_ms)
                                });
                            let expired_absent = !held_on_mylistings_indices.contains(&idx)
                                && confirmed_absent_in_inv
                                && initial_listings.complete
                                && inv.complete
                                && effective_dispatch_ms.is_some_and(|dispatch_ms| {
                                    ts_now.saturating_sub(dispatch_ms) >= PENDING_ABSENT_EXPIRE_MS
                                });
                            if expired_absent {
                                if has_in_flight_confirm {
                                    if let Ok(in_flight) = a3_ledger::list_in_flight_intents(
                                        &ledger_db,
                                        &canonical_profile,
                                    ) {
                                        for intent in in_flight.into_iter().filter(|i| {
                                            if i.op_kind != "market_confirm_2fa" {
                                                return false;
                                            }
                                            let receipt_matches = i
                                                .receipt
                                                .as_ref()
                                                .and_then(|v| {
                                                    v.get("listingRequestId")
                                                        .and_then(Value::as_str)
                                                })
                                                .is_some_and(|rid| rid == row.request_id);
                                            i.subject_id == row.request_id
                                                || row
                                                    .steam_listing_id
                                                    .as_deref()
                                                    .is_some_and(|lid| i.subject_id == lid)
                                                || receipt_matches
                                        }) {
                                            let _ = a3_ledger::abort_write_intent(
                                                &ledger_db,
                                                &intent.request_id,
                                                None,
                                                &json!({"reason": "pending_absent_expired_24h"}),
                                                ts_now,
                                            );
                                        }
                                    }
                                }
                                row.listing_status = "unresolved_expired".into();
                                row.verified_on_mylistings = false;
                                row.last_error = Some(
                                    "pending listing absent from mylistings, myhistory, and inventory for >=24h since dispatch; archived as unresolved_expired"
                                        .into(),
                                );
                                row.updated_at_ms = ts_now;
                                upsert_market_listing(&ledger_db, row)
                                    .map_err(|e| e.to_string())?;
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: true,
                                        status: "unresolved_expired".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: None,
                                    },
                                );
                            } else {
                                let base_clean = if has_in_flight_confirm {
                                    "pending listing still has in_flight market_confirm_2fa intent (keeping recoverable; not archived)"
                                        .to_string()
                                } else {
                                    "pending listing absent from mylistings, myhistory, and inventory"
                                        .to_string()
                                };
                                let clean = preserve_known_held_on_inconclusive(
                                    was_known_held[idx],
                                    base_clean,
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = ts_now;
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: Some(clean),
                                    },
                                );
                            }
                        }
                    }
                }
                Ok(_) => {
                    let base_clean = "confirmation recovery read_inventory incomplete (fail-closed; no requeue)".to_string();
                    for &idx in &app_indices {
                        if held_on_mylistings_indices.contains(&idx) {
                            continue;
                        }
                        let row = &mut pending_rows[idx];
                        let clean = preserve_known_held_on_inconclusive(
                            was_known_held[idx],
                            base_clean.clone(),
                        );
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
                Err(e) => {
                    let base_clean = sanitize_public_error(&format!(
                        "confirmation recovery read_inventory failed: {e}"
                    ));
                    for &idx in &app_indices {
                        if held_on_mylistings_indices.contains(&idx) {
                            continue;
                        }
                        let row = &mut pending_rows[idx];
                        let clean = preserve_known_held_on_inconclusive(
                            was_known_held[idx],
                            base_clean.clone(),
                        );
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
                }
            }
        }

        Ok(pending_rows
            .into_iter()
            .filter_map(|r| outcomes.remove(&r.request_id))
            .collect())
    }
    .await;

    if let Some(gid) = clash_group_id {
        mihomo_pool.stop_group(&gid);
    }
    work_res
}

/// Minimum wait before re-probing a `sellitem_unknown` row in live mode so transient proxy
/// failures do not monopolize sweep budget.
const UNKNOWN_SELLITEM_REPROBE_COOLDOWN_MS: i64 = 120_000;

/// Discovers accounts holding `sellitem_unknown` rows (excluding rows owned by `market_reprice_sell`)
/// grouped per account so one read-only Steam session reconciles all unknown listings on that account.
fn discover_unknown_sellitem_accounts(
    cfg: &MarketBatchConfig,
    loopback_mode: bool,
    ts_ms: i64,
) -> std::result::Result<(Vec<(String, Vec<String>)>, Vec<String>), String> {
    if cfg.dry_run {
        return Ok((Vec::new(), Vec::new()));
    }
    if loopback_mode {
        if cfg.fixture_cookies_header.is_none() {
            return Ok((Vec::new(), Vec::new()));
        }
    } else if !cfg.enable_live_session || !cfg.enable_live_market {
        return Ok((Vec::new(), Vec::new()));
    }

    let data_dir = guard_data_dir(&cfg.data_dir)?;
    let mut disabled_profiles = BTreeSet::new();
    let mut active_pool_profiles = BTreeSet::new();
    let mut ledger_errors = Vec::new();
    if !loopback_mode {
        let accounts = list_pool_accounts_readonly(&data_dir)
            .map_err(|e| format!("failed to read accounts store (fail-closed): {e}"))?;
        for a in accounts {
            if a.disabled {
                disabled_profiles.insert(a.profile.clone());
            } else {
                active_pool_profiles.insert(a.profile.clone());
            }
        }
    }

    let bucket = if loopback_mode {
        "loopback-accounts"
    } else {
        "accounts"
    };
    let bucket_dir = data_dir.join(bucket);
    if !bucket_dir.is_dir() {
        return Ok((Vec::new(), ledger_errors));
    }

    let cooldown_ms = if cfg.fast_poll_for_test && loopback_mode {
        0
    } else {
        UNKNOWN_SELLITEM_REPROBE_COOLDOWN_MS
    };
    let mut grouped: Vec<(i64, String, Vec<String>)> = Vec::new();
    let rd = std::fs::read_dir(&bucket_dir)
        .map_err(|e| format!("failed to scan {}: {e}", bucket_dir.display()))?;
    for entry_res in rd {
        let Ok(entry) = entry_res else { continue };
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok((canonical, _)) = canonicalize_account_identity(&name, None) else {
            continue;
        };
        if let Some(allowed) = cfg.allowed_profiles.as_ref() {
            if !allowed.contains(&canonical) {
                continue;
            }
        }
        if disabled_profiles.contains(&canonical) {
            continue;
        }
        if !loopback_mode && !active_pool_profiles.contains(&canonical) {
            continue;
        }
        let Ok(db_path) = account_ledger_path_for_mode(&data_dir, &canonical, loopback_mode) else {
            continue;
        };
        if !matches!(check_regular_db_file(&db_path), Ok(true)) {
            continue;
        }
        if !matches!(
            check_existing_account_block(&data_dir, &canonical, loopback_mode),
            Ok(None)
        ) {
            continue;
        }
        match list_market_listings_readonly(&db_path, Some(&canonical)) {
            Ok(rows) => {
                // Also discover recovery work from unresolved canonical OR legacy swapped-arg
                // `in_flight` `market_sell_item` intents even when the joined listing row is
                // already `verified_active` or `verified_sold`, so upgraded accounts never freeze.
                let stranded_intent_req_ids: BTreeSet<String> =
                    match find_listing_ids_with_stranded_market_sell_intents_readonly(
                        &db_path, &canonical, &rows,
                    ) {
                        Ok(ids) => ids.into_iter().collect(),
                        Err(e) => {
                            ledger_errors.push(sanitize_public_error(&format!(
                                "{canonical} stranded-sell-intent scan: {e}"
                            )));
                            BTreeSet::new()
                        }
                    };
                let mut unknown: Vec<MarketListingLedgerRecord> = Vec::new();
                for r in rows {
                    let is_status_unknown = !r.verified_on_mylistings
                        && is_unknown_or_dispatched_sell_status(&r.listing_status);
                    let is_stranded_intent = stranded_intent_req_ids.contains(&r.request_id);
                    if !is_status_unknown && !is_stranded_intent {
                        continue;
                    }
                    let Some(asset_id) = r
                        .steam_item_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    if r.market_hash_name
                        .as_deref()
                        .map(str::trim)
                        .is_none_or(str::is_empty)
                    {
                        continue;
                    }
                    let apply_cooldown = is_status_unknown
                        || r.last_error
                            .as_deref()
                            .map(str::trim)
                            .is_some_and(|s| !s.is_empty());
                    if apply_cooldown
                        && cooldown_ms > 0
                        && r.updated_at_ms > 0
                        && ts_ms.saturating_sub(r.updated_at_ms) < cooldown_ms
                    {
                        continue;
                    }
                    // Rows owned by an in-flight `market_reprice_sell` intent are reconciled by
                    // `market_reprice.rs` so both ledger intent and listing row commit atomically.
                    if matches!(
                        a3_ledger::read_market_reprice_sell_readonly(&db_path, &canonical, asset_id),
                        Ok(Some(_))
                    ) {
                        continue;
                    }
                    unknown.push(r);
                }
                if unknown.is_empty() {
                    continue;
                }
                unknown.sort_by_key(|r| r.updated_at_ms);
                let oldest = unknown.first().map(|r| r.updated_at_ms).unwrap_or(0);
                let req_ids = unknown.into_iter().map(|r| r.request_id).collect();
                grouped.push((oldest, canonical, req_ids));
            }
            Err(e) => {
                ledger_errors.push(sanitize_public_error(&format!(
                    "{canonical} sellitem-unknown scan: {e}"
                )));
            }
        }
    }

    grouped.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok((
        grouped.into_iter().map(|(_, p, ids)| (p, ids)).collect(),
        ledger_errors,
    ))
}

fn resolve_unknown_sell_dispatch_checkpoint(
    ledger_db: &Path,
    profile: &str,
    steam_id: &str,
    row: &MarketListingLedgerRecord,
) -> std::result::Result<(ExpectedListingOrder, i64), String> {
    let asset_id = row
        .steam_item_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "sellitem_unknown missing steam_item_id (fail-closed)".to_string())?;
    let hash = row
        .market_hash_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "sellitem_unknown missing market_hash_name (fail-closed)".to_string())?;
    let intent = find_in_flight_market_sell_intent_readonly(ledger_db, profile, &row.request_id, asset_id)
        .map_err(|e| format!("sellitem_unknown quarantined ambiguous intent (fail-closed): {e}"))?
        .ok_or_else(|| {
            format!(
                "sellitem_unknown missing matching in-flight market_sell_item intent for {} (fail-closed)",
                row.request_id
            )
        })?;
    let expected_app_id = resolve_supported_app_id_for_asset_kind(&row.asset_kind)?;
    let cp = intent.receipt.as_ref();
    if let Some(app_id) = cp.and_then(|v| v.get("appId").and_then(Value::as_u64)) {
        if app_id != u64::from(expected_app_id) {
            return Err(format!(
                "sellitem_unknown checkpoint appId={app_id} mismatch (expected {expected_app_id})"
            ));
        }
    }
    if let Some(ctx_id) = cp.and_then(|v| v.get("contextId").and_then(Value::as_str)) {
        if ctx_id != "2" {
            return Err(format!(
                "sellitem_unknown checkpoint contextId={ctx_id} mismatch (expected 2)"
            ));
        }
    }
    if let Some(cp_asset) = cp.and_then(|v| v.get("assetId").and_then(Value::as_str)) {
        if cp_asset != asset_id {
            return Err(format!(
                "sellitem_unknown checkpoint assetId={cp_asset} != listing asset={asset_id}"
            ));
        }
    }
    if let Some(cp_hash) = cp.and_then(|v| v.get("marketHashName").and_then(Value::as_str)) {
        if cp_hash.trim() != hash {
            return Err("sellitem_unknown checkpoint marketHashName mismatch".into());
        }
    }
    let currency = cp
        .and_then(|v| v.get("currency").and_then(Value::as_i64))
        .or(row.currency)
        .filter(|&c| c > 0)
        .ok_or_else(|| "sellitem_unknown missing durable currency (fail-closed)".to_string())?;
    let seller_fen = cp
        .and_then(|v| v.get("sellerFen").and_then(Value::as_i64))
        .or(row.seller_fen)
        .filter(|&v| v > 0)
        .ok_or_else(|| "sellitem_unknown missing durable seller_fen (fail-closed)".to_string())?;
    let fee_fen = cp
        .and_then(|v| v.get("feeFen").and_then(Value::as_i64))
        .or(row.fee_fen)
        .filter(|&v| v >= 0)
        .ok_or_else(|| "sellitem_unknown missing durable fee_fen (fail-closed)".to_string())?;
    if let (Some(cp_cur), Some(row_cur)) = (
        cp.and_then(|v| v.get("currency").and_then(Value::as_i64)),
        row.currency,
    ) {
        if cp_cur != row_cur {
            return Err("sellitem_unknown checkpoint currency mismatch".into());
        }
    }
    if let (Some(cp_sf), Some(row_sf)) = (
        cp.and_then(|v| v.get("sellerFen").and_then(Value::as_i64)),
        row.seller_fen,
    ) {
        if cp_sf != row_sf {
            return Err("sellitem_unknown checkpoint sellerFen mismatch".into());
        }
    }
    if let (Some(cp_ff), Some(row_ff)) = (
        cp.and_then(|v| v.get("feeFen").and_then(Value::as_i64)),
        row.fee_fen,
    ) {
        if cp_ff != row_ff {
            return Err("sellitem_unknown checkpoint feeFen mismatch".into());
        }
    }
    let amount = cp
        .and_then(|v| v.get("amount").and_then(Value::as_i64))
        .unwrap_or(1);
    if amount < 1 {
        return Err("sellitem_unknown checkpoint amount < 1 (fail-closed)".into());
    }
    let dispatch_ms = cp
        .and_then(|v| v.get("dispatchedAtMs").and_then(Value::as_i64))
        .filter(|&ms| ms > 0)
        .or_else(|| (intent.created_at_ms > 0).then_some(intent.created_at_ms))
        .ok_or_else(|| "sellitem_unknown missing durable dispatch timestamp (fail-closed)".to_string())?;

    Ok((
        ExpectedListingOrder {
            app_id: expected_app_id,
            steam_id: steam_id.to_string(),
            asset_id: asset_id.to_string(),
            hash: hash.to_string(),
            amount,
            seller_fen,
            steam_fee_fen: fee_fen,
            publisher_fee_fen: 0,
            currency,
            listing_id: row
                .steam_listing_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from),
        },
        dispatch_ms,
    ))
}

/// Authoritatively reconciles `sellitem_unknown` / `sellitem_dispatched` rows for ONE account
/// using strictly read-only Steam Community checks against each row's durable dispatch checkpoint:
/// 1. Reads `/market/mylistings/` (`complete` required for absence proofs): unique exact order
///    match (`app_id=5045040`, `context_id="2"`, `asset_id`, non-empty `market_hash_name`,
///    `currency`, `amount`, `seller_fen`, `fee_fen`) settles to `verified_active` /
///    `awaiting_confirmation` / `unverified_on_mylistings`. Ambiguous matches fail closed.
/// 2. Reads `/market/myhistory/`: unique exact sale match at or after durable `dispatch_ms`
///    settles to `verified_sold` and persists the sale atomically.
/// 3. Negative requeue (`inventory_ready`) requires BOTH `listings.complete`, non-truncated
///    history covering through `dispatch_ms` (`!truncated && coverage_start <= dispatch_ms`),
///    and complete inventory with verified marketable quantity >= dispatched amount.
/// 4. Otherwise leaves the row untouched (fail-closed) and advances `updated_at_ms`.
async fn recover_account_unknown_sellitems(
    cfg: &MarketBatchConfig,
    profile: &str,
    request_ids: &[String],
    loopback_mode: bool,
    gate: &SteamRequestGate,
    stop_rx: &Option<watch::Receiver<bool>>,
) -> std::result::Result<Vec<MarketBatchItemOutcome>, String> {
    if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
        return Err("CANCELLED_BY_SHUTDOWN: halted before sellitem_unknown recovery".into());
    }
    let data_dir = guard_data_dir(&cfg.data_dir)?;
    let (canonical_profile, canonical_steam_id) = canonicalize_account_identity(profile, None)?;
    if !loopback_mode {
        platform_pool::pool_import::ensure_steam_id_not_disabled_in_pool(&data_dir, &canonical_steam_id)?;
    }

    let ledger_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, loopback_mode)?;
    let acct_dir = ledger_db
        .parent()
        .ok_or_else(|| "invalid account ledger parent directory".to_string())?;
    let _lock = acquire_exclusive_lock_file(acct_dir, "market.lock")?;
    if let Some(block) = check_existing_account_block(&data_dir, &canonical_profile, loopback_mode)
        .map_err(|e| format!("failed to inspect account block: {e}"))?
    {
        return Err(format!(
            "sellitem_unknown recovery skipped (account blocked: {}): {}",
            block.reason_code, block.message
        ));
    }

    let target_set: BTreeSet<&str> = request_ids.iter().map(String::as_str).collect();
    let all_rows = list_market_listings_readonly(&ledger_db, Some(&canonical_profile))
        .map_err(|e| format!("failed to read ledger listings: {e}"))?;
    let stranded_intent_req_ids: BTreeSet<String> =
        find_listing_ids_with_stranded_market_sell_intents_readonly(
            &ledger_db,
            &canonical_profile,
            &all_rows,
        )
        .map_err(|e| format!("failed to inspect stranded market_sell_item intents: {e}"))?
        .into_iter()
        .collect();
    let mut unknown_rows: Vec<MarketListingLedgerRecord> = all_rows
        .into_iter()
        .filter(|r| {
            target_set.contains(r.request_id.as_str())
                && ((!r.verified_on_mylistings
                    && is_unknown_or_dispatched_sell_status(&r.listing_status))
                    || stranded_intent_req_ids.contains(&r.request_id))
                && r.steam_item_id
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
                && r.market_hash_name
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
        })
        .collect();
    if unknown_rows.is_empty() {
        return Ok(Vec::new());
    }
    let is_status_unknown: Vec<bool> = unknown_rows
        .iter()
        .map(|r| !r.verified_on_mylistings && is_unknown_or_dispatched_sell_status(&r.listing_status))
        .collect();

    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut clash_group_id: Option<String> = None;
    let mut _resident_group_lease = None;
    let proxy = if loopback_mode {
        ProxySpec::Direct
    } else {
        match resolve_account_proxy_binding(&data_dir, &canonical_steam_id) {
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                return Err(format!(
                    "sellitem_unknown recovery skipped (proxy blocked/invalid): {reason}"
                ));
            }
            AccountProxyBindingResolution::Direct => ProxySpec::Direct,
            AccountProxyBindingResolution::ManualProxy(spec) => spec,
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let (spec, gid, lease) = crate::price_refresh::resolve_market_clash_proxy_or_spawn(
                    &data_dir,
                    &sel,
                    cfg.clash_config.as_deref(),
                    cfg.allow_insecure_tls,
                    &mihomo_pool,
                    "sellitem_unknown recovery",
                )
                .await?;
                clash_group_id = gid;
                _resident_group_lease = lease;
                spec
            }
            AccountProxyBindingResolution::Unbound => {
                return Err("sellitem_unknown recovery skipped: account has no bound proxy".into());
            }
        }
    };

    let comm_origin = cfg.loopback_community_origin.as_deref();

    let work_res = async {
        let cookies_header = if loopback_mode {
            cfg.fixture_cookies_header
                .clone()
                .ok_or_else(|| "loopback sellitem_unknown recovery requires fixture_cookies_header".to_string())?
        } else {
            let cred = load_credential_from_pool(&data_dir, &canonical_steam_id)?;
            let wc = crate::price_refresh::acquire_market_web_cookies(
                &data_dir,
                &canonical_steam_id,
                &cred,
                &proxy,
                cfg.steamkit_exe.as_deref(),
                stop_rx.as_ref(),
                &format!("sellitem_unknown recovery ({canonical_profile})"),
            )
            .await?;
            wc.cookies_header.clone()
        };

        let listings = read_listings(
            &canonical_steam_id,
            &cookies_header,
            &proxy,
            gate,
            comm_origin,
        )
        .await
        .map_err(|e| format!("sellitem_unknown read_listings failed: {e}"))?;

        let mut outcomes: BTreeMap<String, MarketBatchItemOutcome> = BTreeMap::new();
        let mut checkpoints: Vec<Option<(ExpectedListingOrder, i64)>> =
            vec![None; unknown_rows.len()];
        let mut unresolved_indices: Vec<usize> = Vec::new();

        for (idx, row) in unknown_rows.iter_mut().enumerate() {
            let (expected, dispatch_ms) = match resolve_unknown_sell_dispatch_checkpoint(
                &ledger_db,
                &canonical_profile,
                &canonical_steam_id,
                row,
            ) {
                Ok(cp) => cp,
                Err(reason) => {
                    let clean = sanitize_public_error(&reason);
                    row.last_error = Some(clean.clone());
                    row.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, row);
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: false,
                            status: "failed".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: None,
                            verified_on_mylistings: false,
                            error: Some(clean),
                        },
                    );
                    continue;
                }
            };
            let after = dispatch_ms.saturating_sub(60_000);
            let adoption = adopt_unique_listing_from_snapshot(&listings, &expected, after, true);
            checkpoints[idx] = Some((expected, dispatch_ms));

            match adoption {
                ListingAdoptionDecision::Ambiguous(n) => {
                    let clean = format!(
                        "sellitem_unknown matched {n} ambiguous mylistings entries (fail-closed)"
                    );
                    row.last_error = Some(clean.clone());
                    row.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, row);
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: false,
                            status: "failed".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: row.steam_listing_id.clone(),
                            verified_on_mylistings: row.verified_on_mylistings,
                            error: Some(clean),
                        },
                    );
                }
                ListingAdoptionDecision::Incomplete => {
                    // For a `verified_sold` row carrying a known `steam_listing_id` and a
                    // stranded intent, continue to `myhistory` to verify the exact sold listing.
                    // For any ID-less observation, NEVER adopt from an incomplete snapshot!
                    if row.listing_status == "verified_sold"
                        && row
                            .steam_listing_id
                            .as_deref()
                            .map(str::trim)
                            .is_some_and(|s| !s.is_empty())
                    {
                        unresolved_indices.push(idx);
                    } else {
                        let clean = "sellitem_unknown read_listings incomplete or missing listing timestamp (fail-closed)".to_string();
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: row.verified_on_mylistings,
                                error: Some(clean),
                            },
                        );
                    }
                }
                ListingAdoptionDecision::Matched(m) => {
                    if row.listing_status == "verified_sold" {
                        unresolved_indices.push(idx);
                        continue;
                    }
                    let ts = now_ms();
                    row.steam_listing_id = Some(m.listing_id.clone());
                    row.updated_at_ms = ts;
                    if m.state == "listed" {
                        row.listing_status = "verified_active".into();
                        row.confirmation_state = Some("approved".into());
                        row.verified_on_mylistings = true;
                        row.last_error = None;
                        settle_market_sell_recovery(
                            &ledger_db,
                            &canonical_profile,
                            row,
                            true,
                            &json!({"reconciledVia": "mylistings_listed", "listingId": m.listing_id}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: true,
                                status: "unknown_reconciled_active".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: true,
                                error: None,
                            },
                        );
                    } else if m.state == "confirmation" {
                        row.listing_status = "awaiting_confirmation".into();
                        row.confirmation_state = Some("pending".into());
                        row.verified_on_mylistings = false;
                        row.last_error = None;
                        settle_market_sell_recovery(
                            &ledger_db,
                            &canonical_profile,
                            row,
                            true,
                            &json!({"reconciledVia": "mylistings_confirmation", "listingId": m.listing_id}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: true,
                                status: "unknown_reconciled_confirmation".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: None,
                            },
                        );
                    } else if m.state == "held" {
                        row.listing_status = "unverified_on_mylistings".into();
                        row.verified_on_mylistings = false;
                        row.last_error = Some(format!(
                            "sellitem_unknown observed on mylistings in state=held (listingId={}); read-only polling only",
                            m.listing_id
                        ));
                        settle_market_sell_recovery(
                            &ledger_db,
                            &canonical_profile,
                            row,
                            true,
                            &json!({"reconciledVia": "mylistings_held", "listingId": m.listing_id, "state": "held"}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: true,
                                status: "unknown_reconciled_held".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: None,
                            },
                        );
                    } else {
                        row.listing_status = "unverified_on_mylistings".into();
                        row.verified_on_mylistings = false;
                        row.last_error = Some(format!(
                            "sellitem_unknown observed on mylistings in state={}",
                            m.state
                        ));
                        settle_market_sell_recovery(
                            &ledger_db,
                            &canonical_profile,
                            row,
                            true,
                            &json!({"reconciledVia": "mylistings_other", "listingId": m.listing_id, "state": m.state}),
                            ts,
                        )
                        .map_err(|e| e.to_string())?;
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: true,
                                status: "unknown_reconciled_held".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: row.steam_listing_id.clone(),
                                verified_on_mylistings: false,
                                error: None,
                            },
                        );
                    }
                }
                ListingAdoptionDecision::Absent => {
                    unresolved_indices.push(idx);
                }
            }
        }

        // Check /market/myhistory/ for instant-sold assets using exact unique dispatch-checkpoint matching.
        let mut need_inventory_indices: Vec<usize> = Vec::new();
        let mut sales_page_opt: Option<SteamMarketSalesPage> = None;
        if !unresolved_indices.is_empty() && !stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            match read_recent_market_sales_page(
                &canonical_steam_id,
                &cookies_header,
                &proxy,
                gate,
                comm_origin,
            )
            .await
            {
                Ok(sales_page) => {
                    let ts = now_ms();
                    let _ = persist_myhistory_sales_to_ledger(
                        &ledger_db,
                        &canonical_profile,
                        &canonical_steam_id,
                        &sales_page.sales,
                        ts,
                    );
                    for &idx in &unresolved_indices {
                        let Some((ref expected, dispatch_ms)) = checkpoints[idx] else {
                            continue;
                        };
                        let row = &mut unknown_rows[idx];
                        match decide_sale_from_page(&sales_page, expected, Some(dispatch_ms)) {
                            IdlessSaleDecision::Ambiguous(n) => {
                                let clean = format!(
                                    "sellitem_unknown matched {n} ambiguous myhistory sales (fail-closed)"
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = ts;
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: row.verified_on_mylistings,
                                        error: Some(clean),
                                    },
                                );
                            }
                            IdlessSaleDecision::InsufficientEvidence { reason } => {
                                let clean = format!(
                                    "sellitem_unknown myhistory insufficient evidence: {reason} (fail-closed; no requeue)"
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = ts;
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: row.verified_on_mylistings,
                                        error: Some(clean),
                                    },
                                );
                            }
                            IdlessSaleDecision::UniqueMatch(sale) => {
                                let sale_rec = market_sale_record(&canonical_profile, sale, ts);
                                row.listing_status = "verified_sold".into();
                                row.steam_listing_id = Some(sale.listing_id.clone());
                                row.confirmation_state = Some("approved".into());
                                row.verified_on_mylistings = false;
                                row.seller_fen = Some(sale.seller_fen);
                                if sale.fee_fen.is_some() {
                                    row.fee_fen = sale.fee_fen;
                                }
                                if sale.buyer_fen.is_some() {
                                    row.buyer_fen = sale.buyer_fen;
                                }
                                row.last_error = None;
                                row.updated_at_ms = ts;
                                settle_market_sell_recovery_with_sale(
                                    &ledger_db,
                                    &canonical_profile,
                                    row,
                                    Some(&sale_rec),
                                    true,
                                    &json!({"reconciledVia": "myhistory_sold", "listingId": sale.listing_id, "purchaseId": sale.purchase_id}),
                                    ts,
                                )
                                .map_err(|e| e.to_string())?;
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: true,
                                        status: "unknown_reconciled_sold".into(),
                                        currency: Some(sale.currency),
                                        buyer_fen: sale.buyer_fen.or(row.buyer_fen),
                                        steam_listing_id: row.steam_listing_id.clone(),
                                        verified_on_mylistings: false,
                                        error: None,
                                    },
                                );
                            }
                            IdlessSaleDecision::AbsentCovered => {
                                if is_status_unknown[idx] {
                                    need_inventory_indices.push(idx);
                                } else {
                                    let clean = "stranded market_sell_item intent not observed on mylistings/myhistory (fail-closed)".to_string();
                                    row.last_error = Some(clean.clone());
                                    row.updated_at_ms = ts;
                                    let _ = upsert_market_listing(&ledger_db, row);
                                    outcomes.insert(
                                        row.request_id.clone(),
                                        MarketBatchItemOutcome {
                                            profile: canonical_profile.clone(),
                                            request_id: row.request_id.clone(),
                                            ok: false,
                                            status: "failed".into(),
                                            currency: row.currency,
                                            buyer_fen: row.buyer_fen,
                                            steam_listing_id: row.steam_listing_id.clone(),
                                            verified_on_mylistings: row.verified_on_mylistings,
                                            error: Some(clean),
                                        },
                                    );
                                }
                            }
                        }
                    }
                    sales_page_opt = Some(sales_page);
                }
                Err(e) => {
                    let clean = sanitize_public_error(&format!(
                        "sellitem_unknown read_recent_market_sales failed: {e}"
                    ));
                    for &idx in &unresolved_indices {
                        let row = &mut unknown_rows[idx];
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: None,
                                verified_on_mylistings: false,
                                error: Some(clean.clone()),
                            },
                        );
                    }
                }
            }
        }

        // Negative requeue (`inventory_ready`) ONLY when:
        // 1. `mylistings.complete == true` with zero matches,
        // 2. `myhistory` is non-truncated AND covers through the durable `dispatch_ms` with zero matches, AND
        // 3. `/inventory/5045040/2` (`complete == true`) proves marketable quantity >= dispatched amount.
        let mut eligible_inventory_indices: Vec<usize> = Vec::new();
        if !need_inventory_indices.is_empty() {
            if !listings.complete {
                let clean = "sellitem_unknown read_listings incomplete (fail-closed)".to_string();
                for &idx in &need_inventory_indices {
                    let row = &mut unknown_rows[idx];
                    row.last_error = Some(clean.clone());
                    row.updated_at_ms = now_ms();
                    let _ = upsert_market_listing(&ledger_db, row);
                    outcomes.insert(
                        row.request_id.clone(),
                        MarketBatchItemOutcome {
                            profile: canonical_profile.clone(),
                            request_id: row.request_id.clone(),
                            ok: false,
                            status: "failed".into(),
                            currency: row.currency,
                            buyer_fen: row.buyer_fen,
                            steam_listing_id: None,
                            verified_on_mylistings: false,
                            error: Some(clean.clone()),
                        },
                    );
                }
            } else if let Some(ref sales_page) = sales_page_opt {
                for &idx in &need_inventory_indices {
                    let Some((_, dispatch_ms)) = checkpoints[idx] else {
                        continue;
                    };
                    if sales_page_covers_through_dispatch(sales_page, dispatch_ms) {
                        eligible_inventory_indices.push(idx);
                    } else {
                        let clean = "sellitem_unknown myhistory truncated or does not cover dispatch time (fail-closed; no requeue)".to_string();
                        let row = &mut unknown_rows[idx];
                        row.last_error = Some(clean.clone());
                        row.updated_at_ms = now_ms();
                        let _ = upsert_market_listing(&ledger_db, row);
                        outcomes.insert(
                            row.request_id.clone(),
                            MarketBatchItemOutcome {
                                profile: canonical_profile.clone(),
                                request_id: row.request_id.clone(),
                                ok: false,
                                status: "failed".into(),
                                currency: row.currency,
                                buyer_fen: row.buyer_fen,
                                steam_listing_id: None,
                                verified_on_mylistings: false,
                                error: Some(clean),
                            },
                        );
                    }
                }
            }
        }

        if !eligible_inventory_indices.is_empty()
            && !stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
        {
            let mut by_app: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
            for &idx in &eligible_inventory_indices {
                if let Some((ref expected, _)) = checkpoints[idx] {
                    by_app.entry(expected.app_id).or_default().push(idx);
                }
            }
            let session_kind = if comm_origin.is_some() {
                a3_market::community::CommunitySessionKind::Fixture
            } else {
                a3_market::community::CommunitySessionKind::Live
            };
            for (app_id, app_indices) in by_app {
                if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    break;
                }
                match a3_market::read_inventory_for_app_with_session(
                    session_kind,
                    app_id,
                    &canonical_steam_id,
                    &cookies_header,
                    &proxy,
                    gate,
                    comm_origin,
                )
                .await
                {
                    Ok(inv) if inv.complete => {
                        for &idx in &app_indices {
                            let Some((ref expected, _)) = checkpoints[idx] else {
                                continue;
                            };
                            let row = &mut unknown_rows[idx];
                            let observed_qty: i64 = inv
                                .assets
                                .iter()
                                .filter(|a| {
                                    a.assetid == expected.asset_id
                                        && a.marketable
                                        && !a.hash.trim().is_empty()
                                        && a.hash == expected.hash
                                })
                                .filter_map(|a| a.amount.trim().parse::<i64>().ok())
                                .filter(|&q| q > 0)
                                .fold(0i64, i64::saturating_add);
                            let still_in_inv = observed_qty >= expected.amount;
                            if still_in_inv {
                                let ts = now_ms();
                                row.listing_status = "inventory_ready".into();
                                row.steam_listing_id = None;
                                row.confirmation_state = None;
                                row.verified_on_mylistings = false;
                                row.last_error = Some(
                                    "sellitem_unknown reconciled via Steam readback: asset still in inventory; re-queued"
                                        .into(),
                                );
                                row.updated_at_ms = ts;
                                settle_market_sell_recovery(
                                    &ledger_db,
                                    &canonical_profile,
                                    row,
                                    false,
                                    &json!({
                                        "reconciledVia": "inventory_still_present",
                                        "appId": app_id,
                                        "assetId": expected.asset_id,
                                        "observedQty": observed_qty,
                                        "expectedAmount": expected.amount,
                                    }),
                                    ts,
                                )
                                .map_err(|e| e.to_string())?;
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: true,
                                        status: "unknown_reconciled_inventory".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: None,
                                        verified_on_mylistings: false,
                                        error: None,
                                    },
                                );
                            } else {
                                let clean = format!(
                                    "sellitem_unknown absent from mylistings/myhistory and inventory qty {} < dispatched {} (fail-closed)",
                                    observed_qty, expected.amount
                                );
                                row.last_error = Some(clean.clone());
                                row.updated_at_ms = now_ms();
                                let _ = upsert_market_listing(&ledger_db, row);
                                outcomes.insert(
                                    row.request_id.clone(),
                                    MarketBatchItemOutcome {
                                        profile: canonical_profile.clone(),
                                        request_id: row.request_id.clone(),
                                        ok: false,
                                        status: "failed".into(),
                                        currency: row.currency,
                                        buyer_fen: row.buyer_fen,
                                        steam_listing_id: None,
                                        verified_on_mylistings: false,
                                        error: Some(clean),
                                    },
                                );
                            }
                        }
                    }
                    Ok(_) => {
                        let clean =
                            "sellitem_unknown read_inventory incomplete (fail-closed)".to_string();
                        for &idx in &app_indices {
                            let row = &mut unknown_rows[idx];
                            row.last_error = Some(clean.clone());
                            row.updated_at_ms = now_ms();
                            let _ = upsert_market_listing(&ledger_db, row);
                            outcomes.insert(
                                row.request_id.clone(),
                                MarketBatchItemOutcome {
                                    profile: canonical_profile.clone(),
                                    request_id: row.request_id.clone(),
                                    ok: false,
                                    status: "failed".into(),
                                    currency: row.currency,
                                    buyer_fen: row.buyer_fen,
                                    steam_listing_id: None,
                                    verified_on_mylistings: false,
                                    error: Some(clean.clone()),
                                },
                            );
                        }
                    }
                    Err(e) => {
                        let clean = sanitize_public_error(&format!(
                            "sellitem_unknown read_inventory failed: {e}"
                        ));
                        for &idx in &app_indices {
                            let row = &mut unknown_rows[idx];
                            row.last_error = Some(clean.clone());
                            row.updated_at_ms = now_ms();
                            let _ = upsert_market_listing(&ledger_db, row);
                            outcomes.insert(
                                row.request_id.clone(),
                                MarketBatchItemOutcome {
                                    profile: canonical_profile.clone(),
                                    request_id: row.request_id.clone(),
                                    ok: false,
                                    status: "failed".into(),
                                    currency: row.currency,
                                    buyer_fen: row.buyer_fen,
                                    steam_listing_id: None,
                                    verified_on_mylistings: false,
                                    error: Some(clean.clone()),
                                },
                            );
                        }
                    }
                }
            }
        }

        Ok(unknown_rows
            .into_iter()
            .filter_map(|r| outcomes.remove(&r.request_id))
            .collect())
    }
    .await;

    if let Some(gid) = clash_group_id {
        mihomo_pool.stop_group(&gid);
    }
    work_res
}

/// Runs a single bounded Stage 2 resume sweep sequentially across ready listings using a shared
/// cross-account `SteamRequestGate`.
pub async fn run_market_resume_batch(
    cfg: &MarketBatchConfig,
    shared_gate: Option<SteamRequestGate>,
    stop_rx: Option<watch::Receiver<bool>>,
) -> std::result::Result<MarketBatchSweepReport, String> {
    if !cfg.enabled {
        return Err("market_batch is disabled (enabled=false)".to_string());
    }
    let loopback_mode = cfg.loopback_api_base.is_some();
    cfg.validate(loopback_mode)?;
    let ts_ms = now_ms();
    let discovery_cfg = cfg.clone();
    let (
        candidates,
        scanned_accounts,
        skipped_disabled,
        skipped_blocked,
        skipped_in_hold,
        mut ledger_errors,
        pending_confirm_accounts,
        held_poll_accounts,
        unknown_sellitem_accounts,
    ) = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
        let (
            candidates,
            scanned_accounts,
            skipped_disabled,
            skipped_blocked,
            skipped_in_hold,
            mut ledger_errors,
        ) = discover_ready_resumable_listings(
            &discovery_cfg.data_dir,
            ts_ms,
            loopback_mode,
            discovery_cfg.allowed_profiles.as_ref(),
        )?;

        let (pending_confirm_accounts, held_poll_accounts, pending_scan_errs) =
            discover_pending_confirmation_accounts(&discovery_cfg, loopback_mode, ts_ms)?;
        ledger_errors.extend(pending_scan_errs);

        let (unknown_sellitem_accounts, unknown_scan_errs) =
            discover_unknown_sellitem_accounts(&discovery_cfg, loopback_mode, ts_ms)?;
        ledger_errors.extend(unknown_scan_errs);

        Ok((
            candidates,
            scanned_accounts,
            skipped_disabled,
            skipped_blocked,
            skipped_in_hold,
            ledger_errors,
            pending_confirm_accounts,
            held_poll_accounts,
            unknown_sellitem_accounts,
        ))
    })
    .await
    .map_err(|e| format!("market_batch discovery task join failed: {e}"))??;
    let pending_confirm_count: usize = pending_confirm_accounts.iter().map(|(_, ids)| ids.len()).sum();
    let held_poll_count: usize = held_poll_accounts.iter().map(|(_, ids)| ids.len()).sum();
    let unknown_sellitem_count: usize =
        unknown_sellitem_accounts.iter().map(|(_, ids)| ids.len()).sum();

    let ready_candidates = candidates
        .len()
        .saturating_add(pending_confirm_count)
        .saturating_add(held_poll_count)
        .saturating_add(unknown_sellitem_count);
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
    let max_held_polls_per_sweep = cfg.max_listings_per_sweep;
    let mut held_polled = 0usize;
    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut still_in_hold = 0usize;
    let mut halted_by_throttle = false;
    let mut halted_by_shutdown = false;
    let mut live_429_hits = 0usize;

    // Reserve at least 50% of `max_listings_per_sweep` for fresh `candidates` whenever any
    // fresh candidates exist, so stuck Phase 0b / Phase 0a rows can never starve new listings.
    let recovery_budget = if candidates.is_empty() {
        cfg.max_listings_per_sweep
    } else {
        (cfg.max_listings_per_sweep / 2).max(1)
    };
    let mut recovery_attempted = 0usize;

    // Phase 0b (runs first, 100% read-only): Reconcile stuck `sellitem_unknown` /
    // `sellitem_dispatched` rows and stranded canonical/legacy `in_flight` `market_sell_item`
    // intents BEFORE Phase 0a attempts any fresh 2FA approvals (so resolved sells unblock
    // confirmations in the same sweep while still-unresolved sells keep 2FA blocked fail-closed).
    for (prof, req_ids) in unknown_sellitem_accounts {
        if halted_by_throttle
            || halted_by_shutdown
            || recovery_attempted >= recovery_budget
            || attempted >= cfg.max_listings_per_sweep
            || held_polled >= max_held_polls_per_sweep
        {
            break;
        }
        if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            halted_by_shutdown = true;
            break;
        }
        let budget_left = cfg
            .max_listings_per_sweep
            .saturating_sub(attempted)
            .min(max_held_polls_per_sweep.saturating_sub(held_polled));
        let slice: Vec<String> = req_ids.into_iter().take(budget_left).collect();
        if slice.is_empty() {
            continue;
        }
        let before_snap = gate.snapshot();
        let before_cooldowns = before_snap.cooldowns;
        let before_requests = before_snap.requests;
        match recover_account_unknown_sellitems(
            cfg,
            &prof,
            &slice,
            loopback_mode,
            &gate,
            &stop_rx,
        )
        .await
        {
            Ok(recovered) => {
                let after_snap = gate.snapshot();
                for out in recovered {
                    if is_held_outcome_status(&out.status) {
                        held_polled += 1;
                    } else {
                        attempted += 1;
                        recovery_attempted += 1;
                    }
                    if out.ok {
                        succeeded += 1;
                    } else {
                        failed += 1;
                    }
                    items.push(out);
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    None,
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
            Err(err) => {
                let clean = sanitize_public_error(&err);
                let after_snap = gate.snapshot();
                let gate_throttled =
                    after_snap.cooldowns > before_cooldowns || after_snap.throttled;
                let is_cancel = clean.contains("CANCELLED_BY_SHUTDOWN");
                let is_local_gate_skip = after_snap.requests == before_requests
                    && after_snap.cooldowns == before_cooldowns
                    && is_local_exit_gate_throttled(&clean);
                let is_throttled = gate_throttled || is_explicit_throttle_error(&clean);
                if is_cancel {
                    halted_by_shutdown = true;
                } else if !is_local_gate_skip {
                    attempted += 1;
                    recovery_attempted += 1;
                    failed += 1;
                }
                if let Some(first_req) = slice.first() {
                    items.push(MarketBatchItemOutcome {
                        profile: prof,
                        request_id: first_req.clone(),
                        ok: false,
                        status: if is_cancel {
                            "stopped".into()
                        } else if is_throttled {
                            "throttled".into()
                        } else {
                            "failed".into()
                        },
                        currency: None,
                        buyer_fen: None,
                        steam_listing_id: None,
                        verified_on_mylistings: false,
                        error: Some(clean.clone()),
                    });
                }
                if is_cancel {
                    break;
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    Some(&clean),
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
        }
    }

    // Phase 0a: Recover stuck `awaiting_confirmation` / `unverified_on_mylistings` /
    // `listed_pending_verify` rows (and stranded in-flight `market_confirm_2fa` intents),
    // grouped per account so 1 Steam CM login confirms/reconciles all pending listings.
    // Cap newly discovered held accounts across Phase 0b + Phase 0a at `max_held_polls_per_sweep`
    // while keeping non-held fresh listings protected by `recovery_budget`.
    for (prof, req_ids) in pending_confirm_accounts {
        if halted_by_throttle
            || halted_by_shutdown
            || recovery_attempted >= recovery_budget
            || attempted >= cfg.max_listings_per_sweep
            || held_polled >= max_held_polls_per_sweep
        {
            break;
        }
        if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            halted_by_shutdown = true;
            break;
        }
        let budget_left = cfg
            .max_listings_per_sweep
            .saturating_sub(attempted)
            .min(max_held_polls_per_sweep.saturating_sub(held_polled));
        let slice: Vec<String> = req_ids.into_iter().take(budget_left).collect();
        if slice.is_empty() {
            continue;
        }
        let before_snap = gate.snapshot();
        let before_cooldowns = before_snap.cooldowns;
        let before_requests = before_snap.requests;
        match recover_account_pending_confirmations(
            cfg,
            &prof,
            &slice,
            loopback_mode,
            &gate,
            &stop_rx,
        )
        .await
        {
            Ok(recovered) => {
                let after_snap = gate.snapshot();
                for out in recovered {
                    if is_held_outcome_status(&out.status) {
                        held_polled += 1;
                    } else {
                        attempted += 1;
                        recovery_attempted += 1;
                    }
                    if out.ok {
                        succeeded += 1;
                    } else {
                        failed += 1;
                    }
                    items.push(out);
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    None,
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
            Err(err) => {
                let clean = sanitize_public_error(&err);
                let after_snap = gate.snapshot();
                let gate_throttled =
                    after_snap.cooldowns > before_cooldowns || after_snap.throttled;
                let is_cancel = clean.contains("CANCELLED_BY_SHUTDOWN");
                let is_local_gate_skip = after_snap.requests == before_requests
                    && after_snap.cooldowns == before_cooldowns
                    && is_local_exit_gate_throttled(&clean);
                let is_throttled = gate_throttled || is_explicit_throttle_error(&clean);
                if is_cancel {
                    halted_by_shutdown = true;
                } else if !is_local_gate_skip {
                    attempted += 1;
                    recovery_attempted += 1;
                    failed += 1;
                }
                if let Some(first_req) = slice.first() {
                    items.push(MarketBatchItemOutcome {
                        profile: prof,
                        request_id: first_req.clone(),
                        ok: false,
                        status: if is_cancel {
                            "stopped".into()
                        } else if is_throttled {
                            "throttled".into()
                        } else {
                            "failed".into()
                        },
                        currency: None,
                        buyer_fen: None,
                        steam_listing_id: None,
                        verified_on_mylistings: false,
                        error: Some(clean.clone()),
                    });
                }
                if is_cancel {
                    break;
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    Some(&clean),
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
        }
    }

    // Phase 0a-held: Bounded read-only polling for previously-observed `state=held` listings whose
    // cooldown has elapsed. Uses its own `held_polled` budget (never increments `attempted`) so
    // persistent Steam holds can never starve fresh listing service on unrelated accounts.
    for (prof, req_ids) in held_poll_accounts {
        if halted_by_throttle || halted_by_shutdown || held_polled >= max_held_polls_per_sweep {
            break;
        }
        if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            halted_by_shutdown = true;
            break;
        }
        let held_budget_left = max_held_polls_per_sweep.saturating_sub(held_polled);
        let slice: Vec<String> = req_ids.into_iter().take(held_budget_left).collect();
        if slice.is_empty() {
            continue;
        }
        let before_snap = gate.snapshot();
        let before_cooldowns = before_snap.cooldowns;
        let before_requests = before_snap.requests;
        match recover_account_pending_confirmations(
            cfg,
            &prof,
            &slice,
            loopback_mode,
            &gate,
            &stop_rx,
        )
        .await
        {
            Ok(recovered) => {
                record_held_poll_attempts(&cfg.data_dir, &prof, &slice, loopback_mode, now_ms());
                let after_snap = gate.snapshot();
                for out in recovered {
                    held_polled += 1;
                    if out.ok {
                        succeeded += 1;
                    } else {
                        failed += 1;
                    }
                    items.push(out);
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    None,
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
            Err(err) => {
                let clean = sanitize_public_error(&err);
                let after_snap = gate.snapshot();
                let gate_throttled =
                    after_snap.cooldowns > before_cooldowns || after_snap.throttled;
                let is_cancel = clean.contains("CANCELLED_BY_SHUTDOWN");
                let is_local_gate_skip = after_snap.requests == before_requests
                    && after_snap.cooldowns == before_cooldowns
                    && is_local_exit_gate_throttled(&clean);
                let is_throttled = gate_throttled || is_explicit_throttle_error(&clean);
                if is_cancel {
                    halted_by_shutdown = true;
                } else if !is_local_gate_skip {
                    record_held_poll_attempts(&cfg.data_dir, &prof, &slice, loopback_mode, now_ms());
                    held_polled += 1;
                    failed += 1;
                }
                if let Some(first_req) = slice.first() {
                    items.push(MarketBatchItemOutcome {
                        profile: prof,
                        request_id: first_req.clone(),
                        ok: false,
                        status: if is_cancel {
                            "stopped".into()
                        } else if is_throttled {
                            "throttled".into()
                        } else {
                            "failed".into()
                        },
                        currency: None,
                        buyer_fen: None,
                        steam_listing_id: None,
                        verified_on_mylistings: false,
                        error: Some(clean.clone()),
                    });
                }
                if is_cancel {
                    break;
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    Some(&clean),
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
        }
    }

    for cand in candidates {
        if halted_by_throttle || halted_by_shutdown || attempted >= cfg.max_listings_per_sweep {
            break;
        }
        if stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            halted_by_shutdown = true;
            break;
        }
        let before_snap = gate.snapshot();
        let before_cooldowns = before_snap.cooldowns;
        let before_requests = before_snap.requests;

        let effective_auto_confirm_2fa = resolve_effective_batch_auto_confirm_2fa(
            cfg.auto_confirm_2fa,
            loopback_mode,
            cfg.fixture_identity_secret.as_deref(),
            cand.has_valid_identity_secret,
        );

        let args = MarketSellArgs {
            data_dir: cfg.data_dir.clone(),
            profile: cand.profile.clone(),
            enable_live_session: cfg.enable_live_session,
            enable_live_market: cfg.enable_live_market,
            dry_run: cfg.dry_run,
            skip_export: false,
            resume_request_id: Some(cand.request_id.clone()),
            asset_kind: cand.asset_kind.clone(),
            instance_id: None,
            undercut_minor: cfg.undercut_minor,
            buy_mode_enabled: cfg.buy_mode_enabled,
            buy_mode_threshold_percent: cfg.buy_mode_threshold_percent,
            buy_mode_min_buy_count: cfg.buy_mode_min_buy_count,
            min_buyer_minor: 1,
            currency_min_floors: cfg.currency_min_floors.clone(),
            expected_currency: None,
            require_explicit_currency_floor: !cfg.allow_any_price,
            fallback_buyer_minor: None,
            auto_confirm_2fa: effective_auto_confirm_2fa,
            export_poll_timeout_secs: 60,
            steam_id: None,
            tbh_vault_dir: None,
            steamkit_exe: cfg.steamkit_exe.clone(),
            cm_endpoint: None,
            device_id: None,
            proxy: cfg.proxy.clone(),
            clash_node: cfg.clash_node.clone(),
            clash_config: cfg.clash_config.clone(),
            allow_insecure_tls: cfg.allow_insecure_tls,
            loopback_api_base: cfg.loopback_api_base.clone(),
            loopback_community_origin: cfg.loopback_community_origin.clone(),
            loopback_steam_api_origin: cfg.loopback_steam_api_origin.clone(),
            fixture_ticket_hex: cfg.fixture_ticket_hex.clone(),
            fixture_cookies_header: cfg.fixture_cookies_header.clone(),
            fixture_session_id: cfg.fixture_session_id.clone(),
            fixture_identity_secret: cfg.fixture_identity_secret.clone(),
            fast_poll_for_test: cfg.fast_poll_for_test,
            stop_rx: stop_rx.clone(),
            shared_gate: Some(gate.clone()),
        };

        let call_res = run_market_sell(args).await;
        let after_snap = gate.snapshot();
        let gate_throttled = after_snap.cooldowns > before_cooldowns || after_snap.throttled;

        match call_res {
            Ok(report) => {
                let clean_err = report.error.as_deref().map(sanitize_public_error);
                if report.ok {
                    attempted += 1;
                    succeeded += 1;
                    items.push(MarketBatchItemOutcome {
                        profile: cand.profile,
                        request_id: cand.request_id,
                        ok: true,
                        status: if cfg.dry_run {
                            "dry_run_ready".into()
                        } else {
                            "listed_verified".into()
                        },
                        currency: report.currency,
                        buyer_fen: report.target_buyer_fen,
                        steam_listing_id: report.steam_listing_id,
                        verified_on_mylistings: report.verified_on_mylistings,
                        error: None,
                    });
                    if should_halt_sweep_for_throttle(
                        cfg.stop_on_throttle,
                        &after_snap,
                        before_cooldowns,
                        None,
                        &mut live_429_hits,
                    ) {
                        halted_by_throttle = true;
                        break;
                    }
                } else if report.export_status.as_deref() == Some("pending_hold") {
                    attempted += 1;
                    still_in_hold += 1;
                    items.push(MarketBatchItemOutcome {
                        profile: cand.profile,
                        request_id: cand.request_id,
                        ok: false,
                        status: "pending_hold".into(),
                        currency: report.currency,
                        buyer_fen: None,
                        steam_listing_id: None,
                        verified_on_mylistings: false,
                        error: clean_err,
                    });
                    if should_halt_sweep_for_throttle(
                        cfg.stop_on_throttle,
                        &after_snap,
                        before_cooldowns,
                        None,
                        &mut live_429_hits,
                    ) {
                        halted_by_throttle = true;
                        break;
                    }
                } else {
                    let is_cancel = clean_err
                        .as_deref()
                        .is_some_and(|e| e.contains("CANCELLED_BY_SHUTDOWN"));
                    let is_local_gate_skip = after_snap.requests == before_requests
                        && after_snap.cooldowns == before_cooldowns
                        && clean_err
                            .as_deref()
                            .is_some_and(is_local_exit_gate_throttled);
                    let is_throttled = gate_throttled
                        || clean_err
                            .as_deref()
                            .is_some_and(is_explicit_throttle_error);
                    if is_cancel {
                        halted_by_shutdown = true;
                    } else if !is_local_gate_skip {
                        attempted += 1;
                        failed += 1;
                        if !is_throttled && !cfg.dry_run {
                            if let Err(touch_err) = touch_resumable_row_failure(
                                &cfg.data_dir,
                                &cand.profile,
                                &cand.request_id,
                                loopback_mode,
                                clean_err.as_deref(),
                            ) {
                                ledger_errors.push(touch_err);
                            }
                        }
                    }
                    let err_for_check = clean_err.clone();
                    items.push(MarketBatchItemOutcome {
                        profile: cand.profile,
                        request_id: cand.request_id,
                        ok: false,
                        status: if is_cancel {
                            "stopped".into()
                        } else if is_throttled {
                            "throttled".into()
                        } else {
                            "failed".into()
                        },
                        currency: report.currency,
                        buyer_fen: report.target_buyer_fen,
                        steam_listing_id: report.steam_listing_id,
                        verified_on_mylistings: report.verified_on_mylistings,
                        error: clean_err,
                    });
                    if is_cancel {
                        break;
                    }
                    if should_halt_sweep_for_throttle(
                        cfg.stop_on_throttle,
                        &after_snap,
                        before_cooldowns,
                        err_for_check.as_deref(),
                        &mut live_429_hits,
                    ) {
                        halted_by_throttle = true;
                        break;
                    }
                }
            }
            Err(err) => {
                let clean = sanitize_public_error(&err);
                let is_cancel = clean.contains("CANCELLED_BY_SHUTDOWN");
                let is_local_gate_skip = after_snap.requests == before_requests
                    && after_snap.cooldowns == before_cooldowns
                    && is_local_exit_gate_throttled(&clean);
                let is_throttled = gate_throttled || is_explicit_throttle_error(&clean);
                if is_cancel {
                    halted_by_shutdown = true;
                } else if !is_local_gate_skip {
                    attempted += 1;
                    failed += 1;
                    if !is_throttled && !cfg.dry_run {
                        if let Err(touch_err) = touch_resumable_row_failure(
                            &cfg.data_dir,
                            &cand.profile,
                            &cand.request_id,
                            loopback_mode,
                            Some(&clean),
                        ) {
                            ledger_errors.push(touch_err);
                        }
                    }
                }
                items.push(MarketBatchItemOutcome {
                    profile: cand.profile,
                    request_id: cand.request_id,
                    ok: false,
                    status: if is_cancel {
                        "stopped".into()
                    } else if is_throttled {
                        "throttled".into()
                    } else {
                        "failed".into()
                    },
                    currency: None,
                    buyer_fen: None,
                    steam_listing_id: None,
                    verified_on_mylistings: false,
                    error: Some(clean.clone()),
                });
                if is_cancel {
                    break;
                }
                if should_halt_sweep_for_throttle(
                    cfg.stop_on_throttle,
                    &after_snap,
                    before_cooldowns,
                    Some(&clean),
                    &mut live_429_hits,
                ) {
                    halted_by_throttle = true;
                    break;
                }
            }
        }
    }

    Ok(MarketBatchSweepReport {
        ok: failed == 0 && !halted_by_throttle && !halted_by_shutdown && ledger_errors.is_empty(),
        dry_run: cfg.dry_run,
        scanned_accounts,
        skipped_disabled,
        skipped_blocked,
        skipped_in_hold,
        ready_candidates,
        attempted,
        succeeded,
        failed,
        still_in_hold,
        halted_by_throttle,
        halted_by_shutdown,
        items,
        ledger_errors,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use a3_ledger::{initialize, set_account_block, upsert_market_listing, AccountBlock, MarketListingLedgerRecord};
    use uuid::Uuid;

    #[test]
    fn batch_config_defaults_fail_closed_and_requires_currency_floors_for_live() {
        let def = MarketBatchConfig::default();
        assert!(!def.enabled);
        assert!(def.dry_run);
        assert!(!def.enable_live_session);
        assert!(!def.enable_live_market);
        assert!(!def.auto_confirm_2fa);
        assert_eq!(def.undercut_minor, 0);
        assert!(def.buy_mode_enabled);
        assert_eq!(def.buy_mode_threshold_percent, 20);
        assert_eq!(def.buy_mode_min_buy_count, 1);
        let view = def.public_view();
        assert_eq!(view["undercutMinor"], 0);
        assert_eq!(view["buyModeEnabled"], true);
        assert_eq!(view["buyModeThresholdPercent"], 20);
        assert_eq!(view["buyModeMinBuyCount"], 1);
        assert!(def.validate(false).is_ok());

        let mut bad_pct = def.clone();
        bad_pct.buy_mode_threshold_percent = 100;
        assert!(bad_pct.validate(false).is_err());
        let mut bad_cnt = def.clone();
        bad_cnt.buy_mode_min_buy_count = 0;
        assert!(bad_cnt.validate(false).is_err());

        let mut live = def.clone();
        live.enabled = true;
        live.dry_run = false;
        live.enable_live_session = true;
        live.enable_live_market = true;
        // Missing currency_min_floors MUST fail closed by default!
        assert!(live.validate(false).is_err());

        // Explicit operator opt-in `allow_any_price = true` allows empty floors (falls back to Steam min valid buyer price per currency).
        live.allow_any_price = true;
        assert!(live.validate(false).is_ok());
        live.allow_any_price = false;

        live.currency_min_floors.insert(1, 5);
        live.currency_min_floors.insert(8, 300);
        assert!(live.validate(false).is_ok());
    }

    #[test]
    fn discover_ready_skips_in_hold_and_blocked_accounts() {
        let dir = std::env::temp_dir().join(format!("a3-mkt-batch-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let now = 2_000_000_000_000i64;

        let p_ready = "m-76561190000001001";
        let p_blocked = "m-76561190000001002";
        let db1 = account_ledger_path_for_mode(&dir, p_ready, true).unwrap();
        let db2 = account_ledger_path_for_mode(&dir, p_blocked, true).unwrap();
        std::fs::create_dir_all(db1.parent().unwrap()).unwrap();
        std::fs::create_dir_all(db2.parent().unwrap()).unwrap();
        initialize(&db1).unwrap();
        initialize(&db2).unwrap();

        // Eligible row (hold already elapsed, exact steam_item_id + market_hash_name)
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "req-ready-1".into(),
                profile: p_ready.into(),
                asset_kind: "bread".into(),
                instance_id: "EXP-BREAD-KING".into(),
                export_status: "pending_hold".into(),
                grant_id: Some("grant-1".into()),
                steam_item_id: Some("50001".into()),
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "awaiting_hold_release".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 15_000_000,
                updated_at_ms: now - 15_000_000,
            },
        )
        .unwrap();

        // Name-only row without steam_item_id (B-P1-3: MUST be skipped, no name-only fallback!)
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "req-name-only-skip".into(),
                profile: p_ready.into(),
                asset_kind: "bread".into(),
                instance_id: "EXP-BREAD-KING".into(),
                export_status: "granted".into(),
                grant_id: Some("grant-name-only".into()),
                steam_item_id: None,
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 15_000_000,
                updated_at_ms: now - 15_000_000,
            },
        )
        .unwrap();

        // Non-A3 app row (B-P1-3: MUST be skipped before sell dispatch!)
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "hub:76561190000001001:730:99001".into(),
                profile: p_ready.into(),
                asset_kind: "app:730".into(),
                instance_id: "99001".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("99001".into()),
                market_hash_name: Some("AK-47 | Redline".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 15_000_000,
                updated_at_ms: now - 15_000_000,
            },
        )
        .unwrap();

        // Still in 4h hold (must be skipped)
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "req-hold-future".into(),
                profile: p_ready.into(),
                asset_kind: "bread".into(),
                instance_id: "EXP-BREAD-KING".into(),
                export_status: "pending_hold".into(),
                grant_id: Some("grant-2".into()),
                steam_item_id: None,
                market_hash_name: None,
                available_at_ms: Some(now + 3_600_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "awaiting_hold_release".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 1_000,
                updated_at_ms: now - 1_000,
            },
        )
        .unwrap();

        // Blocked account (must be skipped)
        set_account_block(
            &db2,
            &AccountBlock {
                profile: p_blocked.into(),
                reason_code: "SESSION_CHANGED".into(),
                message: "blocked".into(),
                diagnostic: json!({}),
                blocked_at_ms: now - 5_000,
            },
        )
        .unwrap();
        upsert_market_listing(
            &db2,
            &MarketListingLedgerRecord {
                request_id: "req-blocked-1".into(),
                profile: p_blocked.into(),
                asset_kind: "bread".into(),
                instance_id: "EXP-BREAD-KING".into(),
                export_status: "pending_hold".into(),
                grant_id: Some("grant-3".into()),
                steam_item_id: None,
                market_hash_name: None,
                available_at_ms: Some(now - 10_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "awaiting_hold_release".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 20_000,
                updated_at_ms: now - 20_000,
            },
        )
        .unwrap();

        let (cands, scanned, _disabled, blocked, in_hold, errs) =
            discover_ready_resumable_listings(&dir, now, true, None).unwrap();
        assert!(errs.is_empty());
        assert_eq!(scanned, 2);
        assert_eq!(blocked, 1);
        assert_eq!(in_hold, 1);
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0].request_id, "req-ready-1");

        // Head-of-line fairness: rows with prior errors sort behind fresh rows, and steam_direct is skipped.
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "req-err-old".into(),
                profile: p_ready.into(),
                asset_kind: "bread".into(),
                instance_id: "unit-err".into(),
                export_status: "pending_hold".into(),
                grant_id: Some("grant-err".into()),
                steam_item_id: Some("50002".into()),
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: Some(now - 900_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "awaiting_hold_release".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: Some("UNCONFIGURED_CURRENCY_FLOOR".into()),
                created_at_ms: now - 900_000,
                updated_at_ms: now - 1_000,
            },
        )
        .unwrap();
        upsert_market_listing(
            &db1,
            &MarketListingLedgerRecord {
                request_id: "direct-list-skip".into(),
                profile: p_ready.into(),
                asset_kind: "steam_direct".into(),
                instance_id: "555".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("555".into()),
                market_hash_name: None,
                available_at_ms: None,
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 500_000,
                updated_at_ms: now - 500_000,
            },
        )
        .unwrap();
        let (cands2, _, _, _, _, errs2) =
            discover_ready_resumable_listings(&dir, now, true, None).unwrap();
        assert!(errs2.is_empty());
        assert_eq!(cands2.len(), 2);
        assert_eq!(cands2[0].request_id, "req-ready-1");
        assert_eq!(cands2[1].request_id, "req-err-old");

        // Scoped allowed_profiles filters out non-selected accounts.
        let mut scope = BTreeSet::new();
        scope.insert(p_blocked.to_string());
        let (cands3, scanned3, _, blocked3, _, _) =
            discover_ready_resumable_listings(&dir, now, true, Some(&scope)).unwrap();
        assert_eq!(scanned3, 1);
        assert_eq!(blocked3, 1);
        assert!(cands3.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn batch_degrades_auto_confirm_2fa_when_account_lacks_valid_identity_secret() {
        let valid_b64 = "AAAAAAAAAAAAAAAAAAAAAAAAAAA="; // 20 zero bytes
        assert!(a3_market::validate_identity_secret_b64(valid_b64).is_ok());

        // Live mode: honors per-account identity_secret availability
        assert!(resolve_effective_batch_auto_confirm_2fa(true, false, None, true));
        assert!(!resolve_effective_batch_auto_confirm_2fa(true, false, None, false));
        assert!(!resolve_effective_batch_auto_confirm_2fa(false, false, None, true));

        // Loopback mode: honors fixture_identity_secret validity
        assert!(resolve_effective_batch_auto_confirm_2fa(true, true, Some(valid_b64), false));
        assert!(!resolve_effective_batch_auto_confirm_2fa(true, true, None, true));
        assert!(!resolve_effective_batch_auto_confirm_2fa(true, true, Some("not-valid-b64!"), true));
    }

    #[tokio::test]
    async fn recover_pending_confirmations_approves_reconciles_sold_and_requeues_expired() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-conf-rec-{}", Uuid::new_v4()));
        let sid = "76561190000009999";
        let prof = format!("m-{sid}");
        let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
        let now = now_ms();

        // 1. Stuck awaiting_confirmation on mylistings (state=confirmation) -> should approve & verify active.
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-conf-1".into(),
                profile: prof.clone(),
                asset_kind: "bread".into(),
                instance_id: "EXP-BREAD-KING".into(),
                export_status: "succeeded".into(),
                grant_id: Some("grant-1".into()),
                steam_item_id: Some("500001".into()),
                market_hash_name: Some("Experience Bread (King)".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: Some("900001".into()),
                currency: Some(1),
                buyer_fen: Some(8),
                seller_fen: Some(6),
                fee_fen: Some(2),
                listing_status: "awaiting_confirmation".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 120_000,
                updated_at_ms: now - 120_000,
            },
        )
        .unwrap();

        // 2. Absent from mylistings, present in myhistory -> should reconcile to verified_sold.
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-sold-2".into(),
                profile: prof.clone(),
                asset_kind: "egg".into(),
                instance_id: "egg-2".into(),
                export_status: "succeeded".into(),
                grant_id: Some("grant-2".into()),
                steam_item_id: Some("500002".into()),
                market_hash_name: Some("Legendary Egg".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: Some("900002".into()),
                currency: Some(1),
                buyer_fen: Some(10),
                seller_fen: Some(8),
                fee_fen: Some(2),
                listing_status: "unverified_on_mylistings".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: false,
                last_error: Some("reprice relist not observed".into()),
                created_at_ms: now - 110_000,
                updated_at_ms: now - 110_000,
            },
        )
        .unwrap();

        // 3. Absent from mylistings and myhistory, returned to inventory -> should reset to inventory_ready.
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-expired-3".into(),
                profile: prof.clone(),
                asset_kind: "equipment".into(),
                instance_id: "eq-3".into(),
                export_status: "succeeded".into(),
                grant_id: Some("grant-3".into()),
                steam_item_id: Some("500003".into()),
                market_hash_name: Some("Fire Sword Charm (★★★★★★)".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: Some("900003".into()),
                currency: Some(1),
                buyer_fen: Some(14),
                seller_fen: Some(12),
                fee_fen: Some(2),
                listing_status: "awaiting_confirmation".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 100_000,
                updated_at_ms: now - 100_000,
            },
        )
        .unwrap();

        let confirmed = Arc::new(AtomicBool::new(false));
        let confirmed_srv = confirmed.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let confirmed_req = confirmed_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or("");
                    let path = first.split_whitespace().nth(1).unwrap_or("");
                    let (ct, body) = if path.contains("QueryTime") {
                        (
                            "application/json",
                            format!(r#"{{"response":{{"server_time":"{}"}}}}"#, chrono::Utc::now().timestamp()),
                        )
                    } else if path.contains("/mobileconf/getlist") {
                        (
                            "application/json",
                            r#"{"success":true,"conf":[{"id":"555","nonce":"999888","creator_id":"900001","type":3,"headline":"Market Listing"}]}"#.into(),
                        )
                    } else if path.contains("/mobileconf/ajaxop") {
                        confirmed_req.store(true, Ordering::SeqCst);
                        ("application/json", r#"{"success":true}"#.into())
                    } else if path.contains("/market/mylistings") {
                        let body = if confirmed_req.load(Ordering::SeqCst) {
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 1,
                                "listings": [{
                                    "listingid": "900001",
                                    "steamid_lister": sid,
                                    "price": 6,
                                    "fee": 2,
                                    "currencyid": 2001,
                                    "time_created": 1795800000,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "classid": "10", "instanceid": "0", "amount": "1", "market_hash_name": "Experience Bread (King)", "name": "Experience Bread (King)" }
                                }],
                                "listings_to_confirm": [],
                                "listings_on_hold": []
                            })
                            .to_string()
                        } else {
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 0,
                                "listings": [],
                                "listings_to_confirm": [{
                                    "listingid": "900001",
                                    "steamid_lister": sid,
                                    "price": 6,
                                    "fee": 2,
                                    "currencyid": 2001,
                                    "time_created": 1795800000,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "classid": "10", "instanceid": "0", "amount": "1", "market_hash_name": "Experience Bread (King)", "name": "Experience Bread (King)" }
                                }],
                                "listings_on_hold": []
                            })
                            .to_string()
                        };
                        ("application/json", body)
                    } else if path.contains("/market/myhistory") {
                        let sold_epoch = chrono::Utc::now().timestamp() - 60;
                        let body = json!({
                            "success": true,
                            "total_count": 1,
                            "events": [{
                                "listingid": "900002",
                                "purchaseid": "990002",
                                "event_type": 3,
                                "time_event": sold_epoch
                            }],
                            "purchases": {
                                "900002_990002": {
                                    "listingid": "900002",
                                    "purchaseid": "990002",
                                    "time_sold": sold_epoch,
                                    "steamid_purchaser": "76561190000001111",
                                    "currencyid": 2001,
                                    "received_currencyid": 2001,
                                    "paid_amount": 8,
                                    "paid_fee": 2,
                                    "received_amount": 8,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500002", "amount": "1" }
                                }
                            },
                            "listings": {
                                "900002": {
                                    "listingid": "900002",
                                    "steamid_lister": sid,
                                    "currencyid": 2001,
                                    "price": 8,
                                    "fee": 2,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500002", "amount": "1" }
                                }
                            },
                            "assets": {
                                "5045040": {
                                    "2": {
                                        "500002": { "id": "500002", "market_hash_name": "Legendary Egg", "name": "Legendary Egg" }
                                    }
                                }
                            }
                        })
                        .to_string();
                        ("application/json", body)
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"500003","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Fire Sword Charm (★★★★★★)","name":"Fire Sword Charm (★★★★★★)","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else {
                        ("application/json", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some("sessionid=abc; steamLoginSecure=xyz".into());
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        assert_eq!(rep.succeeded, 3, "all 3 stuck rows should recover cleanly: {rep:?}");
        assert_eq!(rep.failed, 0);

        let rows = list_market_listings_readonly(&db, Some(&prof)).unwrap();
        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            rows.into_iter().map(|r| (r.request_id.clone(), r)).collect();
        assert_eq!(by_id["req-conf-1"].listing_status, "verified_active");
        assert!(by_id["req-conf-1"].verified_on_mylistings);
        assert_eq!(by_id["req-sold-2"].listing_status, "verified_sold");
        assert_eq!(by_id["req-expired-3"].listing_status, "inventory_ready");
        assert!(!by_id["req-expired-3"].verified_on_mylistings);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn batch_phase0b_reconciles_sellitem_unknown_via_mylistings_myhistory_and_inventory() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-unk-{}", Uuid::new_v4()));
        let sid = "76561198000088999";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 600_000;

        let seed = |req_id: &str, asset: &str, hash: &str| MarketListingLedgerRecord {
            request_id: req_id.into(),
            profile: prof.clone(),
            asset_kind: "egg".into(),
            instance_id: format!("inst-{req_id}"),
            export_status: "granted".into(),
            grant_id: Some(format!("grant-{req_id}")),
            steam_item_id: Some(asset.into()),
            market_hash_name: Some(hash.into()),
            available_at_ms: Some(ts - 10_000),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(150),
            seller_fen: Some(130),
            fee_fen: Some(20),
            listing_status: "sellitem_unknown".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: Some("sellitem http_connect_error".into()),
            created_at_ms: ts,
            updated_at_ms: ts,
        };
        // 1. Observed listed on mylistings -> verified_active (canonical in-flight sell intent)
        let r1 = seed("req-unk-active", "600001", "Mythic Egg");
        upsert_market_listing(&db, &r1).unwrap();
        a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", "600001", "req-unk-active", "h1", ts).unwrap();
        // 2. Observed sold in myhistory -> verified_sold (legacy swapped-argument sell intent!)
        let r2 = seed("req-unk-sold", "600002", "Mythic Egg");
        upsert_market_listing(&db, &r2).unwrap();
        a3_ledger::begin_write_intent(&db, "req-unk-sold", &prof, "market_sell_item", "600002", "h2", ts).unwrap();
        // 3. Absent from complete mylistings & non-truncated myhistory, exact asset still marketable in inventory -> inventory_ready
        let r3 = seed("req-unk-inv", "600003", "Mythic Egg");
        upsert_market_listing(&db, &r3).unwrap();
        a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", "600003", "req-unk-inv", "h3", ts).unwrap();
        // 4. Absent everywhere -> stays sellitem_unknown (fail-closed)
        let r4 = seed("req-unk-miss", "600004", "Mythic Egg");
        upsert_market_listing(&db, &r4).unwrap();
        a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", "600004", "req-unk-miss", "h4", ts).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let sid_clone = sid.to_string();
        let sold_ts_sec = (ts / 1000) + 120;
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid = sid_clone.clone();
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
                                "listingid": "777001",
                                "currencyid": 2023,
                                "price": 130,
                                "fee": 20,
                                "time_created": sold_ts_sec,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "600001", "amount": "1", "market_hash_name": "Mythic Egg" }
                            }],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        }).to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 500,
                            "total_count": 1,
                            "events": [{ "listingid": "777002", "purchaseid": "888002", "event_type": 3, "time_event": sold_ts_sec }],
                            "listings": {
                                "777002": {
                                    "listingid": "777002",
                                    "steamid_lister": sid,
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "600002", "amount": "1" }
                                }
                            },
                            "purchases": {
                                "777002_888002": {
                                    "listingid": "777002",
                                    "purchaseid": "888002",
                                    "time_sold": sold_ts_sec,
                                    "steamid_purchaser": "76561190000001111",
                                    "currencyid": 2023,
                                    "received_currencyid": 2023,
                                    "received_amount": 130,
                                    "paid_amount": 130,
                                    "paid_fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "600002", "amount": "1" }
                                }
                            },
                            "assets": {
                                "5045040": { "2": { "600002": { "id": "600002", "market_hash_name": "Mythic Egg", "name": "Mythic Egg" } } }
                            }
                        }).to_string()
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"600003","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some("sessionid=abc; steamLoginSecure=xyz".into());
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        assert_eq!(rep.succeeded, 3, "expected 3 reconciled + 1 fail-closed: {rep:?}");
        assert_eq!(rep.failed, 1);

        let rows = list_market_listings_readonly(&db, Some(&prof)).unwrap();
        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            rows.into_iter().map(|r| (r.request_id.clone(), r)).collect();
        assert_eq!(by_id["req-unk-active"].listing_status, "verified_active");
        assert_eq!(by_id["req-unk-active"].steam_listing_id.as_deref(), Some("777001"));
        assert!(by_id["req-unk-active"].verified_on_mylistings);
        assert_eq!(by_id["req-unk-sold"].listing_status, "verified_sold");
        assert_eq!(by_id["req-unk-inv"].listing_status, "inventory_ready");
        assert_eq!(by_id["req-unk-miss"].listing_status, "sellitem_unknown");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0_recovers_sellitem_dispatched_and_listed_pending_verify_and_never_reapproves_unknown_2fa() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mkt-p1-5-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sid = "76561190000009911";
        let prof = format!("m-{sid}");
        let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
        std::fs::create_dir_all(db.parent().unwrap()).unwrap();
        initialize(&db).unwrap();
        let ts = now_ms() - 300_000;

        // 1. Seed a crashed `sellitem_dispatched` row WITH an in-flight `market_sell_item` intent!
        let disp_row = MarketListingLedgerRecord {
            request_id: "req-dispatched-crash".into(),
            profile: prof.clone(),
            asset_kind: "app:5045040".into(),
            instance_id: "710001".into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some("710001".into()),
            market_hash_name: Some("Mythic Egg".into()),
            available_at_ms: Some(ts),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(150),
            seller_fen: Some(130),
            fee_fen: Some(20),
            listing_status: "sellitem_dispatched".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: ts,
            updated_at_ms: ts,
        };
        a3_ledger::begin_market_sell_attempt(
            &db,
            &a3_ledger::MarketSellAttemptRequest {
                profile: prof.clone(),
                listing_request_id: disp_row.request_id.clone(),
                attempt_request_id: "sell_attempt:crash-1".into(),
                asset_id: "710001".into(),
                payload_hash: "h-crash-1".into(),
                listing: disp_row,
                now_ms: ts,
            },
        )
        .unwrap();

        // 2. Seed a `listed_pending_verify` row (must be picked up by confirmation/verify recovery!).
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-lpv-verify".into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "710002".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("710002".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("880002".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "listed_pending_verify".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();

        // 3. Seed an `awaiting_confirmation` row whose 2FA ajaxop returns HTTP 500 (Unknown!).
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-2fa-unk".into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "710003".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("710003".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("880003".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "awaiting_confirmation".into(),
                confirmation_state: Some("pending".into()),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();

        let ajaxop_hits = Arc::new(AtomicUsize::new(0));
        let ajaxop_srv = Arc::clone(&ajaxop_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid = sid_owned.clone();
                let ajaxop_req = Arc::clone(&ajaxop_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, body) = if path.contains("/market/mylistings") {
                        (
                            "200 OK",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 2,
                                "listings": [
                                    {
                                        "listingid": "880001",
                                        "price": 130,
                                        "fee": 20,
                                        "currencyid": 2023,
                                        "time_created": ts / 1000,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "710001", "classid": "10", "instanceid": "0", "amount": "1", "market_hash_name": "Mythic Egg", "name": "Mythic Egg" }
                                    },
                                    {
                                        "listingid": "880002",
                                        "price": 130,
                                        "fee": 20,
                                        "currencyid": 2023,
                                        "time_created": ts / 1000,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "710002", "classid": "10", "instanceid": "0", "amount": "1", "market_hash_name": "Mythic Egg", "name": "Mythic Egg" }
                                    }
                                ],
                                "listings_to_confirm": [
                                    {
                                        "listingid": "880003",
                                        "price": 130,
                                        "fee": 20,
                                        "currencyid": 2023,
                                        "time_created": ts / 1000,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "710003", "classid": "10", "instanceid": "0", "amount": "1", "market_hash_name": "Mythic Egg", "name": "Mythic Egg" }
                                    }
                                ],
                                "listings_on_hold": []
                            })
                            .to_string(),
                        )
                    } else if path.contains("QueryTime") {
                        (
                            "200 OK",
                            json!({ "response": { "server_time": chrono::Utc::now().timestamp().to_string() } }).to_string(),
                        )
                    } else if path.contains("/mobileconf/getlist") {
                        (
                            "200 OK",
                            json!({
                                "success": true,
                                "conf": [{
                                    "id": "555003",
                                    "nonce": "999003",
                                    "type": 3,
                                    "creator_id": "880003",
                                    "headline": "Sell Mythic Egg",
                                    "summary": []
                                }]
                            })
                            .to_string(),
                        )
                    } else if path.contains("/mobileconf/ajaxop") {
                        ajaxop_req.fetch_add(1, Ordering::SeqCst);
                        // Return HTTP 500 -> Unknown outcome!
                        ("500 Internal Server Error", "internal error".to_string())
                    } else if path.contains("/market/myhistory") {
                        (
                            "200 OK",
                            json!({ "success": true, "start": 0, "total_count": 0, "events": [], "listings": {}, "purchases": {} }).to_string(),
                        )
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        ("200 OK", r#"{"success":1,"total_inventory_count":0,"assets":[],"descriptions":[]}"#.into())
                    } else {
                        ("200 OK", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fixture_session_id = Some("abc".into());
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.fast_poll_for_test = true;

        // Sweep 1:
        // - `req-dispatched-crash` (`sellitem_dispatched`) settles to `verified_active` AND closes its `market_sell_item` intent!
        // - `req-lpv-verify` (`listed_pending_verify`) settles to `verified_active`!
        // - `req-2fa-unk` fires ajaxop ONCE -> gets 500 Unknown -> persists `confirmation_state="unknown"` + in-flight `market_confirm_2fa`.
        let _rep1 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        assert_eq!(ajaxop_hits.load(Ordering::SeqCst), 1);

        let rows1: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(rows1["req-dispatched-crash"].listing_status, "verified_active");
        assert_eq!(rows1["req-lpv-verify"].listing_status, "verified_active");
        assert_eq!(
            rows1["req-2fa-unk"].confirmation_state.as_deref(),
            Some("unknown")
        );

        let inflight = a3_ledger::list_in_flight_intents(&db, &prof).unwrap();
        assert!(
            !inflight.iter().any(|i| i.op_kind == "market_sell_item"),
            "recovered sellitem_dispatched must atomically settle its market_sell_item intent"
        );
        assert!(
            inflight
                .iter()
                .any(|i| i.op_kind == "market_confirm_2fa" && i.subject_id == "880003"),
            "unknown 2FA confirmation must persist in-flight market_confirm_2fa attempt"
        );

        // Sweep 2: `req-2fa-unk` MUST NOT re-enter approval branch (ajaxop hits MUST stay 1!).
        let _rep2 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(
            ajaxop_hits.load(Ordering::SeqCst),
            1,
            "subsequent sweep MUST NOT re-approve a confirmation after Unknown outcome"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0b_rejects_wrong_price_empty_hash_ambiguous_match_and_truncated_history_requeue() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-p0b-strict-{}", Uuid::new_v4()));
        let sid = "76561198000088991";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 600_000;

        let seed = |req_id: &str, asset: &str| {
            let rec = MarketListingLedgerRecord {
                request_id: req_id.into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: asset.into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some(asset.into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(ts - 10_000),
                steam_listing_id: None,
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "sellitem_unknown".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: Some("unknown".into()),
                created_at_ms: ts,
                updated_at_ms: ts,
            };
            upsert_market_listing(&db, &rec).unwrap();
            a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", asset, req_id, "h", ts)
                .unwrap();
        };

        // 1. Remote mylistings has empty market_hash_name -> MUST reject!
        seed("req-empty-hash", "610001");
        // 2. Remote mylistings in confirmation has wrong price (999 != 130) -> MUST NOT adopt!
        seed("req-wrong-price", "610002");
        // 3. Remote mylistings has 2 duplicate matching entries -> ambiguous -> MUST NOT adopt!
        seed("req-ambig-dup", "610003");
        // 4. Asset still in inventory, BUT myhistory is TRUNCATED (total_count=50, events=0) -> MUST NOT requeue!
        seed("req-trunc-hist", "610004");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let ts_sec = ts / 1000;
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid = sid_owned.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 4,
                            "listings": [
                                {
                                    "listingid": "901001",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "610001", "amount": "1", "market_hash_name": "" }
                                },
                                {
                                    "listingid": "901003",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "610003", "amount": "1", "market_hash_name": "Mythic Egg" }
                                },
                                {
                                    "listingid": "901004",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "610003", "amount": "1", "market_hash_name": "Mythic Egg" }
                                }
                            ],
                            "listings_to_confirm": [
                                {
                                    "listingid": "901002",
                                    "currencyid": 2023,
                                    "price": 999,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "610002", "amount": "1", "market_hash_name": "Mythic Egg" }
                                }
                            ],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        // Truncated! total_count = 50, events = 0!
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 50,
                            "events": [],
                            "listings": {},
                            "purchases": {}
                        })
                        .to_string()
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"610004","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(rep.succeeded, 0, "none of the 4 unsafe cases may adopt/requeue: {rep:?}");

        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        for key in ["req-empty-hash", "req-wrong-price", "req-ambig-dup", "req-trunc-hist"] {
            assert_eq!(
                by_id[key].listing_status, "sellitem_unknown",
                "{key} must stay sellitem_unknown (fail-closed)"
            );
            assert!(by_id[key].steam_listing_id.is_none());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn listed_pending_verify_discovers_without_2fa_or_secret_and_never_reapproves_approved() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-lpv-decoupled-{}", Uuid::new_v4()));
        let sid = "76561198000088992";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 120_000;

        let mk = |req_id: &str, asset: &str, lid: Option<&str>, status: &str, conf: Option<&str>| {
            MarketListingLedgerRecord {
                request_id: req_id.into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: asset.into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some(asset.into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(ts),
                steam_listing_id: lid.map(String::from),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: status.into(),
                confirmation_state: conf.map(String::from),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            }
        };

        // 1. `listed_pending_verify` WITH steam_listing_id -> verified_active even with auto_confirm_2fa=false & no secret!
        upsert_market_listing(&db, &mk("req-lpv-id", "620001", Some("950001"), "listed_pending_verify", None)).unwrap();
        // 2. `listed_pending_verify` WITHOUT steam_listing_id -> recovers unique exact order match `950002`
        //    when backed by a durable `market_sell_item` dispatch timestamp!
        upsert_market_listing(&db, &mk("req-lpv-noid", "620002", None, "listed_pending_verify", None)).unwrap();
        a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", "620002", "req-lpv-noid", "h-lpv-noid", ts).unwrap();
        a3_ledger::commit_write_intent(&db, "req-lpv-noid", 200, &json!({"ok": true}), ts + 500).unwrap();
        // 3. `listed_pending_verify` WITHOUT steam_listing_id matching 2 entries -> stays unverified (fail-closed)!
        upsert_market_listing(&db, &mk("req-lpv-ambig", "620003", None, "listed_pending_verify", None)).unwrap();
        a3_ledger::begin_write_intent(&db, &prof, "market_sell_item", "620003", "req-lpv-ambig", "h-lpv-ambig", ts).unwrap();
        a3_ledger::commit_write_intent(&db, "req-lpv-ambig", 200, &json!({"ok": true}), ts + 500).unwrap();
        // 4. `awaiting_confirmation` with `confirmation_state="approved"` still transiently in `confirmation`
        //    -> MUST stay read-only and NEVER call ajaxop even when auto_confirm_2fa=true + valid secret!
        upsert_market_listing(&db, &mk("req-already-approved", "620004", Some("950004"), "awaiting_confirmation", Some("approved"))).unwrap();

        let ajaxop_hits = Arc::new(AtomicUsize::new(0));
        let ajaxop_srv = Arc::clone(&ajaxop_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let ts_sec = ts / 1000;
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let ajaxop_req = Arc::clone(&ajaxop_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 4,
                            "listings": [
                                {
                                    "listingid": "950001",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "620001", "amount": "1", "market_hash_name": "Mythic Egg" }
                                },
                                {
                                    "listingid": "950002",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "620002", "amount": "1", "market_hash_name": "Mythic Egg" }
                                },
                                {
                                    "listingid": "950003",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "620003", "amount": "1", "market_hash_name": "Mythic Egg" }
                                },
                                {
                                    "listingid": "950033",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "620003", "amount": "1", "market_hash_name": "Mythic Egg" }
                                }
                            ],
                            "listings_to_confirm": [
                                {
                                    "listingid": "950004",
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "time_created": ts_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "620004", "amount": "1", "market_hash_name": "Mythic Egg" }
                                }
                            ],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.contains("QueryTime") {
                        json!({ "response": { "server_time": chrono::Utc::now().timestamp().to_string() } }).to_string()
                    } else if path.contains("/mobileconf/getlist") {
                        json!({ "success": true, "conf": [{ "id": "11", "nonce": "22", "type": 3, "creator_id": "950004", "headline": "Sell", "summary": [] }] }).to_string()
                    } else if path.contains("/mobileconf/ajaxop") {
                        ajaxop_req.fetch_add(1, Ordering::SeqCst);
                        json!({ "success": true }).to_string()
                    } else {
                        json!({ "success": true, "start": 0, "total_count": 0, "events": [], "listings": {}, "purchases": {} }).to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        // Pass 1: `auto_confirm_2fa = false` AND `fixture_identity_secret = None`!
        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fixture_identity_secret = None;
        cfg.fast_poll_for_test = true;

        let _rep1 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(by_id["req-lpv-id"].listing_status, "verified_active");
        assert!(by_id["req-lpv-id"].verified_on_mylistings);
        assert_eq!(by_id["req-lpv-noid"].listing_status, "verified_active");
        assert_eq!(by_id["req-lpv-noid"].steam_listing_id.as_deref(), Some("950002"));
        assert_eq!(by_id["req-lpv-ambig"].listing_status, "listed_pending_verify");
        assert!(by_id["req-lpv-ambig"].steam_listing_id.is_none());
        assert_eq!(ajaxop_hits.load(Ordering::SeqCst), 0);

        // Pass 2: enable `auto_confirm_2fa = true` + valid secret -> `req-already-approved` MUST STILL NOT re-approve!
        cfg.auto_confirm_2fa = true;
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        let _rep2 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(
            ajaxop_hits.load(Ordering::SeqCst),
            0,
            "already-approved confirmation must stay read-only and NEVER re-enter ajaxop"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0b_rejects_idless_adoption_from_incomplete_mylistings_snapshot() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-incomplete-ml-{}", Uuid::new_v4()));
        let sid = "76561198000088993";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 120_000;

        let row = MarketListingLedgerRecord {
            request_id: "req-inc-1".into(),
            profile: prof.clone(),
            asset_kind: "app:5045040".into(),
            instance_id: "630001".into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some("630001".into()),
            market_hash_name: Some("Superior Noxrea".into()),
            available_at_ms: Some(ts),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(150),
            seller_fen: Some(130),
            fee_fen: Some(20),
            listing_status: "sellitem_dispatched".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: ts,
            updated_at_ms: ts,
        };
        a3_ledger::begin_market_sell_attempt(
            &db,
            &a3_ledger::MarketSellAttemptRequest {
                profile: prof.clone(),
                listing_request_id: "req-inc-1".into(),
                attempt_request_id: "att-inc-1".into(),
                asset_id: "630001".into(),
                payload_hash: "h-inc-1".into(),
                listing: row.clone(),
                now_ms: ts,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let ts_sec = ts / 1000;
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    // Incomplete snapshot: `total_count: 5` but only 1 listing returned!
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 5,
                            "listings": [{
                                "listingid": "960001",
                                "currencyid": 2023,
                                "price": 130,
                                "fee": 20,
                                "time_created": ts_sec,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "630001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                            }],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else {
                        json!({ "success": true, "start": 0, "total_count": 0, "events": [], "listings": {}, "purchases": {} }).to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(rep.succeeded, 0, "incomplete snapshot MUST NOT adopt ID-less listing: {rep:?}");
        let rows = list_market_listings_readonly(&db, Some(&prof)).unwrap();
        assert_eq!(rows[0].listing_status, "sellitem_dispatched");
        assert!(rows[0].steam_listing_id.is_none());
        assert!(a3_ledger::has_unresolved_market_write_intents(&db, &prof).unwrap());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pending_confirmation_recovery_distinguishes_ambiguity_and_protects_in_flight_archive() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-pending-ambig-{}", Uuid::new_v4()));
        let sid = "76561198000088994";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let now = now_ms();
        let old_30h = now - 30 * 60 * 60 * 1_000;
        let recent_1h = now - 60 * 60 * 1_000;

        let seed_dispatched_and_committed = |req_id: &str,
                                             asset: &str,
                                             lid: Option<&str>,
                                             queue_created_ms: i64,
                                             dispatch_ms: i64| {
            let mut rec = MarketListingLedgerRecord {
                request_id: req_id.into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: asset.into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some(asset.into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(queue_created_ms),
                steam_listing_id: None,
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "sellitem_dispatched".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: queue_created_ms,
                updated_at_ms: dispatch_ms,
            };
            let att_id = format!("att-{req_id}");
            a3_ledger::begin_market_sell_attempt(
                &db,
                &a3_ledger::MarketSellAttemptRequest {
                    profile: prof.clone(),
                    listing_request_id: req_id.into(),
                    attempt_request_id: att_id.clone(),
                    asset_id: asset.into(),
                    payload_hash: format!("h-{req_id}"),
                    listing: rec.clone(),
                    now_ms: dispatch_ms,
                },
            )
            .unwrap();
            rec.steam_listing_id = lid.map(String::from);
            rec.listing_status = "awaiting_confirmation".into();
            rec.confirmation_state = Some("pending".into());
            a3_ledger::commit_market_sell_attempt(
                &db,
                &prof,
                &att_id,
                &rec,
                200,
                &json!({"listingId": lid, "requiresConfirmation": true}),
                dispatch_ms + 1_000,
            )
            .unwrap();
        };

        // Case 1: ID-less row matching 2 ambiguous sales on myhistory -> MUST NOT requeue to inventory_ready even though asset is marketable in inventory!
        seed_dispatched_and_committed("req-ambig-sales", "640001", None, recent_1h, recent_1h);
        // Case 2: Row queued 30h ago, dispatched only 1h ago (<24h), absent everywhere -> MUST NOT archive!
        seed_dispatched_and_committed("req-fresh-dispatch", "640002", Some("970002"), old_30h, recent_1h);
        // Case 3: Row dispatched 30h ago (>=24h), absent everywhere, WITH in_flight `market_confirm_2fa` -> MUST NOT archive!
        seed_dispatched_and_committed("req-inflight-2fa", "640003", Some("970003"), old_30h, old_30h);
        // Case 4: Row dispatched 30h ago (>=24h), absent everywhere, NO in_flight `market_confirm_2fa` -> archives cleanly to unresolved_expired!
        seed_dispatched_and_committed("req-old-expired", "640004", Some("970004"), old_30h, old_30h);
        // Seed Case 3's in_flight 2FA attempt AFTER Case 4's sell attempt committed (since in_flight 2FA blocks fresh sells!).
        assert_eq!(
            begin_market_confirmation_attempt(
                &db,
                &prof,
                "req-inflight-2fa",
                "970003",
                "conf-att-970003",
                "h-conf-970003",
                old_30h + 2_000,
            )
            .unwrap(),
            WriteIntentDecision::New
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sold_sec = (recent_1h + 5_000) / 1000;
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 0,
                            "listings": [],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        // Complete non-truncated history containing 2 ambiguous sales for asset 640001!
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 2,
                            "events": [
                                { "event_type": 3, "listingid": "970101", "purchaseid": "997101", "time_event": sold_sec },
                                { "event_type": 3, "listingid": "970102", "purchaseid": "997102", "time_event": sold_sec + 1 }
                            ],
                            "listings": {
                                "970101": { "listingid": "970101", "steamid_lister": sid_req, "currencyid": 2023, "price": 130, "fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "640001", "amount": "1" } },
                                "970102": { "listingid": "970102", "steamid_lister": sid_req, "currencyid": 2023, "price": 130, "fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "640001", "amount": "1" } }
                            },
                            "purchases": {
                                "970101_997101": { "listingid": "970101", "purchaseid": "997101", "time_sold": sold_sec, "steamid_purchaser": "76561198999999999", "currencyid": 2023, "received_currencyid": 2023, "received_amount": 130, "paid_amount": 130, "paid_fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "640001", "amount": "1" } },
                                "970102_997102": { "listingid": "970102", "purchaseid": "997102", "time_sold": sold_sec + 1, "steamid_purchaser": "76561198999999998", "currencyid": 2023, "received_currencyid": 2023, "received_amount": 130, "paid_amount": 130, "paid_fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "640001", "amount": "1" } }
                            },
                            "assets": {
                                "5045040": {
                                    "2": {
                                        "640001": { "appid": 5045040, "contextid": "2", "id": "640001", "market_hash_name": "Superior Noxrea" }
                                    }
                                }
                            }
                        })
                        .to_string()
                    } else if path.contains(&format!("/inventory/{sid_req}/5045040/2")) {
                        // Inventory contains marketable 640001 (to prove ambiguous sale does NOT fall through to requeue!)
                        // and does NOT contain 640002 / 640003 / 640004.
                        r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"640001","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Superior Noxrea","name":"Superior Noxrea","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(rep.attempted, 4, "all 4 pending rows must be exercised: {rep:?}");
        assert_eq!(
            rep.succeeded, 2,
            "both >=24h absent rows (including stranded in_flight confirm) should archive: {rep:?}"
        );

        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(
            by_id["req-ambig-sales"].listing_status, "awaiting_confirmation",
            "ambiguous sale matches MUST NOT fall through to inventory_ready requeue"
        );
        assert_eq!(
            by_id["req-fresh-dispatch"].listing_status, "awaiting_confirmation",
            "row queued 30h ago but dispatched 1h ago MUST NOT archive as unresolved_expired"
        );
        assert_eq!(
            by_id["req-inflight-2fa"].listing_status, "unresolved_expired",
            "row absent >=24h from mylistings/myhistory/inventory must archive and abort stranded confirm intent"
        );
        assert_eq!(
            by_id["req-old-expired"].listing_status, "unresolved_expired",
            "row dispatched >=24h ago with no in_flight confirmation and absent everywhere archives cleanly"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pending_confirmation_recovery_refuses_requeue_on_truncated_history_or_incomplete_listings()
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-pending-trunc-{}", Uuid::new_v4()));
        let sid = "76561198000088996";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 600_000;

        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-trunc-pending".into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "640099".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("640099".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("970099".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "awaiting_confirmation".into(),
                confirmation_state: Some("pending".into()),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 0,
                            "listings": [],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        // Truncated history (`total_count: 40`, `events: []`)!
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 40,
                            "events": [],
                            "listings": {},
                            "purchases": {}
                        })
                        .to_string()
                    } else if path.contains(&format!("/inventory/{sid_req}/5045040/2")) {
                        // Marketable asset present in inventory -> MUST NOT requeue while history is truncated!
                        r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"640099","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Superior Noxrea","name":"Superior Noxrea","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(rep.attempted, 1, "pending row must be exercised: {rep:?}");
        assert_eq!(rep.succeeded, 0, "truncated history MUST block requeue: {rep:?}");
        let rows = list_market_listings_readonly(&db, Some(&prof)).unwrap();
        assert_eq!(rows[0].listing_status, "awaiting_confirmation");
        assert_eq!(rows[0].steam_listing_id.as_deref(), Some("970099"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0b_discovers_and_settles_legacy_in_flight_intents_on_verified_active_and_verified_sold_listings()
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-legacy-terminal-{}", Uuid::new_v4()));
        let sid = "76561198000088995";
        let prof = format!("m-{sid}");
        let db = dir.join("loopback-accounts").join(&prof).join("ledger.sqlite");
        initialize(&db).unwrap();
        let ts = now_ms() - 120_000;

        // Listing 1: ALREADY `verified_active` with a legacy swapped-arg `in_flight` `market_sell_item` intent.
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-leg-active".into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "650001".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("650001".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("980001".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();
        a3_ledger::begin_write_intent(
            &db,
            "req-leg-active",
            &prof,
            "market_sell_item",
            "650001",
            "h-leg-act",
            ts,
        )
        .unwrap();

        // Listing 2: ALREADY `verified_sold` with a legacy swapped-arg `in_flight` `market_sell_item` intent.
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-leg-sold".into(),
                profile: prof.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "650002".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("650002".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("980002".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "verified_sold".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();
        a3_ledger::begin_write_intent(
            &db,
            "req-leg-sold",
            &prof,
            "market_sell_item",
            "650002",
            "h-leg-sold",
            ts,
        )
        .unwrap();

        assert!(a3_ledger::has_unresolved_market_write_intents(&db, &prof).unwrap());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let ts_sec = ts / 1000;
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 1,
                            "listings": [{
                                "listingid": "980001",
                                "currencyid": 2023,
                                "price": 130,
                                "fee": 20,
                                "time_created": ts_sec,
                                "asset": { "appid": 5045040, "contextid": "2", "id": "650001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                            }],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 1,
                            "events": [{
                                "event_type": 3,
                                "listingid": "980002",
                                "purchaseid": "998002",
                                "time_event": ts_sec + 10
                            }],
                            "listings": {
                                "980002": {
                                    "listingid": "980002",
                                    "steamid_lister": sid_req,
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "650002", "amount": "1" }
                                }
                            },
                            "purchases": {
                                "980002_998002": {
                                    "listingid": "980002",
                                    "purchaseid": "998002",
                                    "time_sold": ts_sec + 10,
                                    "steamid_purchaser": "76561198999999999",
                                    "currencyid": 2023,
                                    "received_currencyid": 2023,
                                    "received_amount": 130,
                                    "paid_amount": 130,
                                    "paid_fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "650002", "amount": "1" }
                                }
                            },
                            "assets": {
                                "5045040": {
                                    "2": {
                                        "650002": { "appid": 5045040, "contextid": "2", "id": "650002", "market_hash_name": "Superior Noxrea" }
                                    }
                                }
                            }
                        })
                        .to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(rep.succeeded, 2, "both stranded legacy intents must settle via Steam readback: {rep:?}");
        assert!(
            !a3_ledger::has_unresolved_market_write_intents(&db, &prof).unwrap(),
            "upgraded account must be unblocked after Phase 0B settles legacy intents on terminal listings"
        );
        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(by_id["req-leg-active"].listing_status, "verified_active");
        assert!(by_id["req-leg-active"].verified_on_mylistings);
        assert_eq!(by_id["req-leg-sold"].listing_status, "verified_sold");
        assert_eq!(
            a3_ledger::list_market_sales_readonly(&db, Some(&prof)).unwrap().len(),
            1
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0b_and_phase0a_refuse_idless_sale_settlement_on_partial_history_or_missing_dispatch() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-p0b-trunc-{}", Uuid::new_v4()));
        let sid = "76561198000099111";
        let prof = format!("m-{sid}");
        let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
        a3_ledger::initialize(&db).unwrap();
        let ts = now_ms() - 120_000;
        let ts_sec = ts / 1000;

        // 1. Phase 0B ID-less `sellitem_unknown` with matching sale on TRUNCATED history page -> MUST NOT settle!
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-p0b-idless-trunc".into(),
                profile: prof.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-p0b-idless".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("660001".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: None,
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "sellitem_unknown".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: Some("sellitem timeout".into()),
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();
        a3_ledger::begin_write_intent(
            &db,
            &prof,
            "market_sell_item",
            "660001",
            "req-p0b-idless-trunc",
            "h-p0b-1",
            ts,
        )
        .unwrap();

        // 2. Phase 0B exact-ACK `steam_listing_id` row on the SAME truncated page -> MUST still settle `verified_sold`!
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-p0b-ack-trunc".into(),
                profile: prof.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-p0b-ack".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("660002".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: Some("991002".into()),
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "sellitem_unknown".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: Some("sellitem timeout".into()),
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();
        a3_ledger::begin_write_intent(
            &db,
            &prof,
            "market_sell_item",
            "660002",
            "req-p0b-ack-trunc",
            "h-p0b-2",
            ts,
        )
        .unwrap();

        // 3. Phase 0A ID-less `listed_pending_verify` row with NO durable sell dispatch timestamp
        //    (only queue `created_at_ms`) -> MUST stay unresolved (never settle `verified_sold` or requeue).
        upsert_market_listing(
            &db,
            &MarketListingLedgerRecord {
                request_id: "req-p0a-idless-nodisp".into(),
                profile: prof.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-p0a-nodisp".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("660003".into()),
                market_hash_name: Some("Superior Noxrea".into()),
                available_at_ms: Some(ts),
                steam_listing_id: None,
                currency: Some(23),
                buyer_fen: Some(150),
                seller_fen: Some(130),
                fee_fen: Some(20),
                listing_status: "listed_pending_verify".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: ts,
                updated_at_ms: ts,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 0,
                            "listings": [],
                            "listings_to_confirm": [],
                            "listings_on_hold": []
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        // Truncated page: `total_count: 50`, only 3 events returned.
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 50,
                            "events": [
                                { "event_type": 3, "listingid": "991001", "purchaseid": "881001", "time_event": ts_sec + 10 },
                                { "event_type": 3, "listingid": "991002", "purchaseid": "881002", "time_event": ts_sec + 12 },
                                { "event_type": 3, "listingid": "991003", "purchaseid": "881003", "time_event": ts_sec + 14 }
                            ],
                            "listings": {
                                "991001": { "listingid": "991001", "steamid_lister": sid_req, "currencyid": 2023, "price": 130, "fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660001", "amount": "1" } },
                                "991002": { "listingid": "991002", "steamid_lister": sid_req, "currencyid": 2023, "price": 130, "fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660002", "amount": "1" } },
                                "991003": { "listingid": "991003", "steamid_lister": sid_req, "currencyid": 2023, "price": 130, "fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660003", "amount": "1" } }
                            },
                            "purchases": {
                                "991001_881001": { "listingid": "991001", "purchaseid": "881001", "time_sold": ts_sec + 10, "steamid_purchaser": "76561198999999999", "currencyid": 2023, "received_currencyid": 2023, "received_amount": 130, "paid_amount": 130, "paid_fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660001", "amount": "1" } },
                                "991002_881002": { "listingid": "991002", "purchaseid": "881002", "time_sold": ts_sec + 12, "steamid_purchaser": "76561198999999999", "currencyid": 2023, "received_currencyid": 2023, "received_amount": 130, "paid_amount": 130, "paid_fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660002", "amount": "1" } },
                                "991003_881003": { "listingid": "991003", "purchaseid": "881003", "time_sold": ts_sec + 14, "steamid_purchaser": "76561198999999999", "currencyid": 2023, "received_currencyid": 2023, "received_amount": 130, "paid_amount": 130, "paid_fee": 20, "asset": { "appid": 5045040, "contextid": "2", "id": "660003", "amount": "1" } }
                            },
                            "assets": {
                                "5045040": {
                                    "2": {
                                        "660001": { "id": "660001", "market_hash_name": "Superior Noxrea" },
                                        "660002": { "id": "660002", "market_hash_name": "Superior Noxrea" },
                                        "660003": { "id": "660003", "market_hash_name": "Superior Noxrea" }
                                    }
                                }
                            }
                        })
                        .to_string()
                    } else if path.contains(&format!("/inventory/{sid_req}/5045040/2")) {
                        r#"{"success":1,"total_inventory_count":2,"assets":[{"appid":5045040,"contextid":"2","assetid":"660001","classid":"10","instanceid":"0","amount":"1"},{"appid":5045040,"contextid":"2","assetid":"660003","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Superior Noxrea","name":"Superior Noxrea","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fast_poll_for_test = true;

        let _rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(
            by_id["req-p0b-idless-trunc"].listing_status, "sellitem_unknown",
            "Phase 0B MUST refuse ID-less sale settlement AND requeue on truncated history page"
        );
        assert_eq!(
            by_id["req-p0b-ack-trunc"].listing_status, "verified_sold",
            "Phase 0B MUST preserve exact ACK steam_listing_id settlement"
        );
        assert_eq!(
            by_id["req-p0a-idless-nodisp"].listing_status, "listed_pending_verify",
            "Phase 0A MUST refuse ID-less sale settlement AND requeue without durable sell_dispatch_ms"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn phase0a_recognizes_held_listings_exact_and_idless_and_blocks_requeue_expiry_and_2fa() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-held-p0a-{}", Uuid::new_v4()));
        let sid = "76561198000099222";
        let prof = format!("m-{sid}");
        let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
        a3_ledger::initialize(&db).unwrap();

        // Dispatch was 30h ago (> 24h `PENDING_ABSENT_EXPIRE_MS`) to prove held rows NEVER expire.
        let now = now_ms();
        let dispatch_ms = now - 30 * 60 * 60 * 1_000;
        let dispatch_sec = dispatch_ms / 1000;

        let seed_dispatched = |req_id: &str, asset: &str, lid: Option<&str>, status: &str| {
            upsert_market_listing(
                &db,
                &MarketListingLedgerRecord {
                    request_id: req_id.into(),
                    profile: prof.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-{req_id}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(asset.into()),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(dispatch_ms - 60_000),
                    steam_listing_id: lid.map(String::from),
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: status.into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: None,
                    created_at_ms: dispatch_ms - 10_000,
                    updated_at_ms: dispatch_ms,
                },
            )
            .unwrap();
            a3_ledger::begin_write_intent(
                &db,
                &prof,
                "market_sell_item",
                asset,
                req_id,
                &format!("h-{req_id}"),
                dispatch_ms,
            )
            .unwrap();
            a3_ledger::commit_write_intent(
                &db,
                req_id,
                200,
                &json!({"reconciledVia": "mylistings_held"}),
                dispatch_ms + 1_000,
            )
            .unwrap();
        };

        // 1. Exact-ID held row (previously recorded as `unverified_on_mylistings` by Phase 0B).
        seed_dispatched("req-held-exact", "670001", Some("995001"), "unverified_on_mylistings");
        // 2. ID-less held row (`listed_pending_verify` without `steam_listing_id`).
        seed_dispatched("req-held-idless", "670002", None, "listed_pending_verify");
        // 3. Exact-ID held row in `awaiting_confirmation` with `auto_confirm_2fa=true`, matching
        //    asset also returned by inventory AND mobileconf listing -> MUST NOT approve 2FA or requeue!
        seed_dispatched("req-held-no2fa", "670003", Some("995003"), "awaiting_confirmation");

        let ajaxop_hits = Arc::new(AtomicUsize::new(0));
        let ajaxop_srv = Arc::clone(&ajaxop_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                let ajaxop_req = Arc::clone(&ajaxop_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.contains("QueryTime") {
                        json!({ "response": { "server_time": chrono::Utc::now().timestamp().to_string() } }).to_string()
                    } else if path.contains("/mobileconf/getlist") {
                        json!({
                            "success": true,
                            "conf": [{
                                "id": "777003",
                                "nonce": "888003",
                                "creator_id": "995003",
                                "type": 3,
                                "headline": "Market Listing"
                            }]
                        })
                        .to_string()
                    } else if path.contains("/mobileconf/ajaxop") {
                        ajaxop_req.fetch_add(1, Ordering::SeqCst);
                        r#"{"success":true}"#.to_string()
                    } else if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 0,
                            "listings": [],
                            "listings_to_confirm": [],
                            "listings_on_hold": [
                                {
                                    "listingid": "995001",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": dispatch_sec,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "670001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                },
                                {
                                    "listingid": "995002",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": dispatch_sec + 5,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "670002", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                },
                                {
                                    "listingid": "995003",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": dispatch_sec + 10,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "670003", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }
                            ]
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.to_string()
                    } else if path.contains(&format!("/inventory/{sid_req}/5045040/2")) {
                        // Complete inventory: asset 670003 present (would requeue if misclassified absent),
                        // assets 670001/670002 absent (would expire to `unresolved_expired` past 24h if misclassified absent).
                        r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"670003","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Superior Noxrea","name":"Superior Noxrea","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        assert_eq!(
            ajaxop_hits.load(Ordering::SeqCst),
            0,
            "held listings MUST NEVER trigger fresh 2FA confirmation approval"
        );
        assert_eq!(rep.succeeded, 3, "all 3 held listings must be recognized as positive live evidence: {rep:?}");
        assert_eq!(rep.failed, 0);

        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();

        assert_eq!(by_id["req-held-exact"].listing_status, "unverified_on_mylistings");
        assert_eq!(by_id["req-held-exact"].steam_listing_id.as_deref(), Some("995001"));
        assert!(!by_id["req-held-exact"].verified_on_mylistings);

        assert_eq!(by_id["req-held-idless"].listing_status, "unverified_on_mylistings");
        assert_eq!(
            by_id["req-held-idless"].steam_listing_id.as_deref(),
            Some("995002"),
            "Phase 0A ID-less held match must adopt and retain steam_listing_id"
        );
        assert!(!by_id["req-held-idless"].verified_on_mylistings);

        assert_eq!(by_id["req-held-no2fa"].listing_status, "unverified_on_mylistings");
        assert_eq!(by_id["req-held-no2fa"].steam_listing_id.as_deref(), Some("995003"));
        assert!(!by_id["req-held-no2fa"].verified_on_mylistings);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn missing_dispatch_or_remote_zero_timestamp_never_adopts_approves_requeues_or_expires() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-missing-ts-{}", Uuid::new_v4()));
        let sid = "76561198000099333";
        let prof = format!("m-{sid}");
        let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
        a3_ledger::initialize(&db).unwrap();

        let now = now_ms();
        // >24h old dispatch to prove missing remote timestamp NEVER triggers 24h expiry!
        let old_dispatch_ms = now - 30 * 60 * 60 * 1_000;
        let old_dispatch_sec = old_dispatch_ms / 1000;

        let seed_row = |req_id: &str, asset: &str, status: &str, seed_intent: bool, in_flight: bool| {
            upsert_market_listing(
                &db,
                &MarketListingLedgerRecord {
                    request_id: req_id.into(),
                    profile: prof.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-{req_id}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(asset.into()),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(old_dispatch_ms - 60_000),
                    steam_listing_id: None,
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: status.into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: None,
                    created_at_ms: old_dispatch_ms,
                    updated_at_ms: old_dispatch_ms,
                },
            )
            .unwrap();
            if seed_intent {
                a3_ledger::begin_write_intent(
                    &db,
                    &prof,
                    "market_sell_item",
                    asset,
                    req_id,
                    &format!("h-{req_id}"),
                    old_dispatch_ms,
                )
                .unwrap();
                if !in_flight {
                    a3_ledger::commit_write_intent(
                        &db,
                        req_id,
                        200,
                        &json!({"ok": true}),
                        old_dispatch_ms + 500,
                    )
                    .unwrap();
                }
            }
        };

        // 1. Phase 0A ID-less row with NO durable sell dispatch timestamp (only queue created_at_ms),
        //    even though remote mylistings has a timestamped `confirmation` entry -> MUST NOT adopt or approve 2FA!
        seed_row("req-p0a-no-dispatch", "680001", "listed_pending_verify", false, false);
        // 2. Phase 0A ID-less row WITH durable dispatch >24h ago, remote `confirmation` has `time_created: 0`
        //    -> MUST stay unresolved (NO 2FA approval, NO requeue, NO 24h expiry)!
        seed_row("req-p0a-zero-ts-confirm", "680002", "listed_pending_verify", true, false);
        // 3. Phase 0A ID-less row WITH durable dispatch >24h ago, remote `held` has `time_created: 0`
        //    and asset is absent from inventory -> MUST stay unresolved (NO 24h expiry)!
        seed_row("req-p0a-zero-ts-held", "680003", "listed_pending_verify", true, false);
        // 4. Phase 0B ID-less `sellitem_unknown` WITH durable dispatch, remote `listed` has `time_created: 0`
        //    and asset is in inventory -> MUST stay `sellitem_unknown` (NO adoption, NO requeue)!
        seed_row("req-p0b-zero-ts-listed", "680004", "sellitem_unknown", true, true);

        let ajaxop_hits = Arc::new(AtomicUsize::new(0));
        let ajaxop_srv = Arc::clone(&ajaxop_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = sid.to_string();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sid_req = sid_owned.clone();
                let ajaxop_req = Arc::clone(&ajaxop_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body = if path.contains("QueryTime") {
                        json!({ "response": { "server_time": chrono::Utc::now().timestamp().to_string() } }).to_string()
                    } else if path.contains("/mobileconf/getlist") {
                        json!({
                            "success": true,
                            "conf": [
                                { "id": "778001", "nonce": "888001", "creator_id": "998001", "type": 3, "headline": "Market Listing" },
                                { "id": "778002", "nonce": "888002", "creator_id": "998002", "type": 3, "headline": "Market Listing" }
                            ]
                        })
                        .to_string()
                    } else if path.contains("/mobileconf/ajaxop") {
                        ajaxop_req.fetch_add(1, Ordering::SeqCst);
                        r#"{"success":true}"#.to_string()
                    } else if path.starts_with("/market/mylistings/") {
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": 1,
                            "listings": [
                                {
                                    "listingid": "998004",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": 0,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "680004", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }
                            ],
                            "listings_to_confirm": [
                                {
                                    "listingid": "998001",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": old_dispatch_sec + 5,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "680001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                },
                                {
                                    "listingid": "998002",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": 0,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "680002", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }
                            ],
                            "listings_on_hold": [
                                {
                                    "listingid": "998003",
                                    "steamid_lister": sid_req,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": 0,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "680003", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }
                            ]
                        })
                        .to_string()
                    } else if path.starts_with("/market/myhistory/") {
                        r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.to_string()
                    } else if path.contains(&format!("/inventory/{sid_req}/5045040/2")) {
                        // Return 680001, 680002, 680004 in inventory (would requeue if misclassified Absent)
                        // and omit 680003 (would expire >24h if misclassified Absent).
                        r#"{"success":1,"total_inventory_count":3,"assets":[{"appid":5045040,"contextid":"2","assetid":"680001","classid":"10","instanceid":"0","amount":"1"},{"appid":5045040,"contextid":"2","assetid":"680002","classid":"10","instanceid":"0","amount":"1"},{"appid":5045040,"contextid":"2","assetid":"680004","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Superior Noxrea","name":"Superior Noxrea","tradable":1,"marketable":1}]}"#.to_string()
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

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = true;
        cfg.max_listings_per_sweep = 10;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid}%7C%7Cfixtok"));
        cfg.fixture_identity_secret = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        cfg.fast_poll_for_test = true;

        let _rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        // Unique AppID 5045040/2 `assetid` matches adopt even when Steam SSR omits `time_created`,
        // while rows with missing `dispatch_ms` still stay unresolved if they cannot be matched by `assetid`.
        assert_eq!(
            ajaxop_hits.load(Ordering::SeqCst),
            1,
            "exact unique assetid zero-timestamp confirmation listing adopts and confirms cleanly"
        );
        let by_id: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db, Some(&prof))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();

        assert_eq!(by_id["req-p0a-no-dispatch"].listing_status, "listed_pending_verify");
        assert!(by_id["req-p0a-no-dispatch"].steam_listing_id.is_none());

        assert_eq!(by_id["req-p0a-zero-ts-confirm"].steam_listing_id.as_deref(), Some("998002"));
        assert_eq!(by_id["req-p0a-zero-ts-held"].steam_listing_id.as_deref(), Some("998003"));
        assert_eq!(by_id["req-p0b-zero-ts-listed"].listing_status, "verified_active");
        assert_eq!(by_id["req-p0b-zero-ts-listed"].steam_listing_id.as_deref(), Some("998004"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn persistent_held_listings_never_starve_fresh_listings_and_respect_cooldown() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-held-starve-{}", Uuid::new_v4()));
        let sid_held = "76561198000099441";
        let prof_held = format!("m-{sid_held}");
        let sid_fresh = "76561198000099442";
        let prof_fresh = format!("m-{sid_fresh}");

        let db_held = account_ledger_path_for_mode(&dir, &prof_held, true).unwrap();
        let db_fresh = account_ledger_path_for_mode(&dir, &prof_fresh, true).unwrap();
        a3_ledger::initialize(&db_held).unwrap();
        a3_ledger::initialize(&db_fresh).unwrap();

        let now = now_ms();
        let dispatch_ms = now - 600_000;
        let dispatch_sec = dispatch_ms / 1000;

        // Seed 5 persistent `held` listings on `prof_held` (equal to `max_listings_per_sweep = 5`).
        for i in 1..=5u64 {
            let req_id = format!("req-held-{i}");
            let asset_id = format!("69000{i}");
            let lid = format!("99600{i}");
            upsert_market_listing(
                &db_held,
                &MarketListingLedgerRecord {
                    request_id: req_id.clone(),
                    profile: prof_held.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-held-{i}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(asset_id.clone()),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(dispatch_ms - 60_000),
                    steam_listing_id: Some(lid),
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: "unverified_on_mylistings".into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: None,
                    created_at_ms: dispatch_ms - 10_000,
                    updated_at_ms: dispatch_ms,
                },
            )
            .unwrap();
            a3_ledger::begin_write_intent(
                &db_held,
                &prof_held,
                "market_sell_item",
                &asset_id,
                &req_id,
                &format!("h-{req_id}"),
                dispatch_ms,
            )
            .unwrap();
            a3_ledger::commit_write_intent(
                &db_held,
                &req_id,
                200,
                &json!({"ok": true}),
                dispatch_ms + 500,
            )
            .unwrap();
        }

        // Seed fresh ready asset #1 on unrelated account `prof_fresh`.
        let seed_fresh = |req_id: &str, asset_id: &str| {
            upsert_market_listing(
                &db_fresh,
                &MarketListingLedgerRecord {
                    request_id: req_id.into(),
                    profile: prof_fresh.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-{req_id}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(asset_id.into()),
                    market_hash_name: Some("Mythic Egg".into()),
                    available_at_ms: Some(dispatch_ms),
                    steam_listing_id: None,
                    currency: None,
                    buyer_fen: None,
                    seller_fen: None,
                    fee_fen: None,
                    listing_status: "inventory_ready".into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: None,
                    created_at_ms: dispatch_ms,
                    updated_at_ms: dispatch_ms,
                },
            )
            .unwrap();
        };
        seed_fresh("req-fresh-1", "700001");

        let sell_hits = Arc::new(AtomicUsize::new(0));
        let mylistings_hits = Arc::new(AtomicUsize::new(0));
        let fresh1_listed = Arc::new(AtomicBool::new(false));
        let fresh2_listed = Arc::new(AtomicBool::new(false));
        let sell_srv = Arc::clone(&sell_hits);
        let ml_srv = Arc::clone(&mylistings_hits);
        let f1_srv = Arc::clone(&fresh1_listed);
        let f2_srv = Arc::clone(&fresh2_listed);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_held_owned = sid_held.to_string();
        let sid_fresh_owned = sid_fresh.to_string();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sh = sid_held_owned.clone();
                let sf = sid_fresh_owned.clone();
                let sell_req = Arc::clone(&sell_srv);
                let ml_req = Arc::clone(&ml_srv);
                let f1_req = Arc::clone(&f1_srv);
                let f2_req = Arc::clone(&f2_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (ct, body) = if path.contains(&format!("/profiles/{sf}/inventory/")) {
                        (
                            "text/html",
                            format!(
                                r#"<html><script>var g_steamID = "{sf}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                            ),
                        )
                    } else if path.contains(&format!("/inventory/{sf}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":2,"assets":[{"appid":5045040,"contextid":"2","assetid":"700001","classid":"10","instanceid":"0","amount":"1"},{"appid":5045040,"contextid":"2","assetid":"700002","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":100,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.fetch_add(1, Ordering::SeqCst);
                        if req.contains("assetid=700001") {
                            f1_req.store(true, Ordering::SeqCst);
                            ("application/json", r#"{"success":true,"requires_confirmation":0,"listingid":"997001"}"#.into())
                        } else {
                            f2_req.store(true, Ordering::SeqCst);
                            ("application/json", r#"{"success":true,"requires_confirmation":0,"listingid":"997002"}"#.into())
                        }
                    } else if path.starts_with("/market/mylistings/") {
                        ml_req.fetch_add(1, Ordering::SeqCst);
                        let mut active = Vec::new();
                        if f1_req.load(Ordering::SeqCst) {
                            active.push(json!({
                                "listingid": "997001",
                                "steamid_lister": sf,
                                "price": 131,
                                "fee": 19,
                                "currencyid": 2023,
                                "time_created": chrono::Utc::now().timestamp(),
                                "asset": { "appid": 5045040, "contextid": "2", "id": "700001", "amount": "1", "market_hash_name": "Mythic Egg" }
                            }));
                        }
                        if f2_req.load(Ordering::SeqCst) {
                            active.push(json!({
                                "listingid": "997002",
                                "steamid_lister": sf,
                                "price": 131,
                                "fee": 19,
                                "currencyid": 2023,
                                "time_created": chrono::Utc::now().timestamp(),
                                "asset": { "appid": 5045040, "contextid": "2", "id": "700002", "amount": "1", "market_hash_name": "Mythic Egg" }
                            }));
                        }
                        let held: Vec<Value> = (1..=5u64)
                            .map(|i| {
                                json!({
                                    "listingid": format!("99600{i}"),
                                    "steamid_lister": sh,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": dispatch_sec + i as i64,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": format!("69000{i}"), "amount": "1", "market_hash_name": "Superior Noxrea" }
                                })
                            })
                            .collect();
                        (
                            "application/json",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": active.len(),
                                "listings": active,
                                "listings_to_confirm": [],
                                "listings_on_hold": held
                            })
                            .to_string(),
                        )
                    } else if path.starts_with("/market/myhistory/") {
                        (
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into(),
                        )
                    } else {
                        ("application/json", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 5;
        cfg.sweep_interval_secs = 60;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!("sessionid=abc; steamLoginSecure={sid_fresh}%7C%7Cfixtok"));
        cfg.fixture_session_id = Some("abc".into());
        cfg.fast_poll_for_test = true;

        // Sweep 1: All 5 rows on `prof_held` are observed as `held` (initial discovery), AND the
        // 6th ready asset (`req-fresh-1`) on unrelated `prof_fresh` STILL gets fresh listing service!
        let rep1 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        assert_eq!(rep1.failed, 0, "sweep 1 should succeed cleanly: {rep1:?}");
        assert_eq!(
            rep1.attempted, 1,
            "held rows MUST NOT consume fresh-listing `attempted` budget: {rep1:?}"
        );
        assert_eq!(sell_hits.load(Ordering::SeqCst), 1);
        let fresh_rows_1 = list_market_listings_readonly(&db_fresh, Some(&prof_fresh)).unwrap();
        assert_eq!(fresh_rows_1[0].listing_status, "verified_active");

        // Sweep 2 (consecutive sweep with `fast_poll_for_test = true`, so all 5 persistent `held`
        // rows ARE re-polled in Phase 0A-held): seed a second fresh asset (`req-fresh-2`) on
        // `prof_fresh` and verify it STILL receives fresh listing service!
        seed_fresh("req-fresh-2", "700002");
        let rep2 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        assert_eq!(rep2.failed, 0, "sweep 2 should succeed cleanly: {rep2:?}");
        assert_eq!(
            rep2.attempted, 1,
            "persistent held rows re-polled in Phase 0A-held MUST NOT consume `attempted`: {rep2:?}"
        );
        assert_eq!(sell_hits.load(Ordering::SeqCst), 2);
        let by_id_fresh: BTreeMap<String, MarketListingLedgerRecord> =
            list_market_listings_readonly(&db_fresh, Some(&prof_fresh))
                .unwrap()
                .into_iter()
                .map(|r| (r.request_id.clone(), r))
                .collect();
        assert_eq!(by_id_fresh["req-fresh-2"].listing_status, "verified_active");

        // Sweep 3 (live-style cooldown active: `fast_poll_for_test = false`):
        // Because all 5 held rows were just polled in Sweep 2 (< HELD_POLL_INTERVAL_SECS = 300s ago),
        // Sweep 3 MUST skip re-polling `prof_held` completely (0 additional mylistings requests!).
        cfg.fast_poll_for_test = false;
        let ml_before_cooldown = mylistings_hits.load(Ordering::SeqCst);
        let fast_gate = SteamRequestGate::new(0, 0, 0, 10_000);
        let rep3 = run_market_resume_batch(&cfg, Some(fast_gate), None).await.unwrap();
        assert_eq!(
            mylistings_hits.load(Ordering::SeqCst),
            ml_before_cooldown,
            "held rows within 300s cooldown MUST be skipped without re-polling mylistings: {rep3:?}"
        );
        assert_eq!(rep3.items.len(), 0);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn newly_discovered_holds_across_ten_accounts_capped_at_budget_and_preserve_fresh_service()
    {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-held-cap10-{}", Uuid::new_v4()));
        let now = now_ms();
        let dispatch_ms = now - 600_000;
        let dispatch_sec = dispatch_ms / 1000;

        // Seed 10 accounts exposing newly discovered holds across BOTH Phase 0B (accounts 1..=3)
        // and Phase 0A (accounts 4..=10).
        let mut held_entries: Vec<(String, String, String)> = Vec::new();
        for i in 1..=10u64 {
            let sid = format!("765611980000995{:02}", i);
            let prof = format!("m-{sid}");
            let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
            a3_ledger::initialize(&db).unwrap();
            let req_id = format!("req-newhold-{i:02}");
            let asset_id = format!("7100{i:02}");
            let lid = format!("9971{i:02}");
            let is_phase0b = i <= 3;
            upsert_market_listing(
                &db,
                &MarketListingLedgerRecord {
                    request_id: req_id.clone(),
                    profile: prof.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-newhold-{i:02}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(asset_id.clone()),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(dispatch_ms - 60_000),
                    steam_listing_id: if is_phase0b { None } else { Some(lid.clone()) },
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: if is_phase0b {
                        "sellitem_unknown".into()
                    } else {
                        "listed_pending_verify".into()
                    },
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: None,
                    created_at_ms: dispatch_ms - 10_000,
                    updated_at_ms: dispatch_ms + i as i64,
                },
            )
            .unwrap();
            a3_ledger::begin_write_intent(
                &db,
                &prof,
                "market_sell_item",
                &asset_id,
                &req_id,
                &format!("h-{req_id}"),
                dispatch_ms,
            )
            .unwrap();
            if !is_phase0b {
                a3_ledger::commit_write_intent(
                    &db,
                    &req_id,
                    200,
                    &json!({"ok": true}),
                    dispatch_ms + 500,
                )
                .unwrap();
            }
            held_entries.push((sid, asset_id, lid));
        }

        // Account 11: ready fresh asset (`inventory_ready`) that MUST still receive service.
        let sid_fresh = "76561198000099599".to_string();
        let prof_fresh = format!("m-{sid_fresh}");
        let db_fresh = account_ledger_path_for_mode(&dir, &prof_fresh, true).unwrap();
        a3_ledger::initialize(&db_fresh).unwrap();
        upsert_market_listing(
            &db_fresh,
            &MarketListingLedgerRecord {
                request_id: "req-fresh-11".into(),
                profile: prof_fresh.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-fresh-11".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("719999".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(dispatch_ms),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: dispatch_ms,
                updated_at_ms: dispatch_ms,
            },
        )
        .unwrap();

        let sell_hits = Arc::new(AtomicUsize::new(0));
        let mylistings_hits = Arc::new(AtomicUsize::new(0));
        let fresh_listed = Arc::new(AtomicBool::new(false));
        let sell_srv = Arc::clone(&sell_hits);
        let ml_srv = Arc::clone(&mylistings_hits);
        let fresh_srv = Arc::clone(&fresh_listed);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sf_owned = sid_fresh.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sf = sf_owned.clone();
                let entries = held_entries.clone();
                let sell_req = Arc::clone(&sell_srv);
                let ml_req = Arc::clone(&ml_srv);
                let f_req = Arc::clone(&fresh_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (ct, body) = if path.contains(&format!("/profiles/{sf}/inventory/")) {
                        (
                            "text/html",
                            format!(
                                r#"<html><script>var g_steamID = "{sf}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                            ),
                        )
                    } else if path.contains(&format!("/inventory/{sf}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"719999","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":100,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.fetch_add(1, Ordering::SeqCst);
                        f_req.store(true, Ordering::SeqCst);
                        (
                            "application/json",
                            r#"{"success":true,"requires_confirmation":0,"listingid":"997999"}"#.into(),
                        )
                    } else if path.starts_with("/market/mylistings/") {
                        ml_req.fetch_add(1, Ordering::SeqCst);
                        let mut active = Vec::new();
                        if f_req.load(Ordering::SeqCst) {
                            active.push(json!({
                                "listingid": "997999",
                                "steamid_lister": sf,
                                "price": 131,
                                "fee": 19,
                                "currencyid": 2023,
                                "time_created": chrono::Utc::now().timestamp(),
                                "asset": { "appid": 5045040, "contextid": "2", "id": "719999", "amount": "1", "market_hash_name": "Mythic Egg" }
                            }));
                        }
                        let held: Vec<Value> = entries
                            .iter()
                            .enumerate()
                            .map(|(idx, (sid, aid, lid))| {
                                json!({
                                    "listingid": lid,
                                    "steamid_lister": sid,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": dispatch_sec + idx as i64 + 1,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": aid, "amount": "1", "market_hash_name": "Superior Noxrea" }
                                })
                            })
                            .collect();
                        (
                            "application/json",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": active.len(),
                                "listings": active,
                                "listings_to_confirm": [],
                                "listings_on_hold": held
                            })
                            .to_string(),
                        )
                    } else if path.starts_with("/market/myhistory/") {
                        (
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into(),
                        )
                    } else {
                        ("application/json", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 5;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!(
            "sessionid=abc; steamLoginSecure={sid_fresh}%7C%7Cfixtok"
        ));
        cfg.fixture_session_id = Some("abc".into());
        cfg.fast_poll_for_test = true;

        let rep = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();

        let held_outcomes: Vec<&MarketBatchItemOutcome> = rep
            .items
            .iter()
            .filter(|it| is_held_outcome_status(&it.status))
            .collect();
        assert_eq!(
            held_outcomes.len(),
            5,
            "newly discovered holds across 10 accounts MUST be capped at budget 5: {rep:?}"
        );
        assert_eq!(rep.failed, 0, "expected zero failures: {rep:?}");
        assert_eq!(
            rep.attempted, 1,
            "only the fresh listing on account 11 should count toward attempted: {rep:?}"
        );
        assert_eq!(
            sell_hits.load(Ordering::SeqCst),
            1,
            "ready fresh asset on account 11 MUST still receive service"
        );
        // 5 held recovery mylistings reads + 1 fresh-listing post-sell readback (+1 pre-sell if any) <= 7
        assert!(
            mylistings_hits.load(Ordering::SeqCst) <= 7,
            "remaining 5 held accounts must NOT incur Steam mylistings I/O once cap is reached (hits={})",
            mylistings_hits.load(Ordering::SeqCst)
        );
        let fresh_rows = list_market_listings_readonly(&db_fresh, Some(&prof_fresh)).unwrap();
        assert_eq!(fresh_rows[0].listing_status, "verified_active");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn failed_held_polls_advance_cooldown_and_ordering_so_healthy_held_account_is_not_starved()
    {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let now = now_ms();
        let due_ts = now - 600_000;
        let due_sec = due_ts / 1000;

        let seed_six_held_accounts = |dir: &Path, base_idx: u64| -> (Vec<String>, String, PathBuf) {
            let mut profiles = Vec::new();
            let mut healthy_db = PathBuf::new();
            let mut healthy_prof = String::new();
            for i in 1..=6u64 {
                let sid = format!("765611980000996{:02}", base_idx + i);
                let prof = format!("m-{sid}");
                let db = account_ledger_path_for_mode(dir, &prof, true).unwrap();
                a3_ledger::initialize(&db).unwrap();
                let req_id = format!("req-hfail-{i:02}");
                let lid = format!("9986{i:02}");
                upsert_market_listing(
                    &db,
                    &MarketListingLedgerRecord {
                        request_id: req_id.clone(),
                        profile: prof.clone(),
                        asset_kind: "egg".into(),
                        instance_id: format!("inst-hfail-{i:02}"),
                        export_status: "granted".into(),
                        grant_id: None,
                        steam_item_id: Some(format!("7200{i:02}")),
                        market_hash_name: Some("Superior Noxrea".into()),
                        available_at_ms: Some(due_ts - 60_000),
                        steam_listing_id: Some(lid.clone()),
                        currency: Some(23),
                        buyer_fen: Some(150),
                        seller_fen: Some(130),
                        fee_fen: Some(20),
                        listing_status: "unverified_on_mylistings".into(),
                        confirmation_state: None,
                        verified_on_mylistings: false,
                        last_error: Some(format!(
                            "listing observed on mylistings in state=held (listingId={lid}); read-only polling only"
                        )),
                        created_at_ms: due_ts - 10_000,
                        // Accounts 1..=5 are strictly older than account 6 so they sit at the head of the 5-slot queue.
                        updated_at_ms: due_ts + i as i64 * 1_000,
                    },
                )
                .unwrap();
                if i == 6 {
                    healthy_prof = prof.clone();
                    healthy_db = db;
                }
                profiles.push(prof);
            }
            (profiles, healthy_prof, healthy_db)
        };

        // Scenario A: Live cooldown active (`fast_poll_for_test = false`).
        // Sweep 1 polls accounts 1..=5 (all 5 fail with HTTP 500).
        // Sweep 2 skips accounts 1..=5 (on cooldown!) and immediately polls & settles healthy account 6.
        let dir_a = std::env::temp_dir().join(format!("a3-mb-hfail-cd-{}", Uuid::new_v4()));
        let (profs_a, healthy_prof_a, healthy_db_a) = seed_six_held_accounts(&dir_a, 10);
        let ml_calls_a = Arc::new(AtomicUsize::new(0));
        let ml_calls_a_srv = Arc::clone(&ml_calls_a);

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let origin_a = format!("http://127.0.0.1:{}", addr_a.port());
        let healthy_sid_a = healthy_prof_a.trim_start_matches("m-").to_string();
        let srv_a = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener_a.accept().await else {
                    break;
                };
                let calls = Arc::clone(&ml_calls_a_srv);
                let hsid = healthy_sid_a.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let idx = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let (status, body) = if idx <= 5 {
                        ("500 Internal Server Error", r#"{"success":false}"#.to_string())
                    } else {
                        (
                            "200 OK",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 1,
                                "listings": [{
                                    "listingid": "998606",
                                    "steamid_lister": hsid,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": due_sec + 6,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "720006", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }],
                                "listings_to_confirm": [],
                                "listings_on_hold": []
                            })
                            .to_string(),
                        )
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg_a = MarketBatchConfig::default();
        cfg_a.enabled = true;
        cfg_a.dry_run = false;
        cfg_a.enable_live_session = true;
        cfg_a.enable_live_market = true;
        cfg_a.allow_any_price = true;
        cfg_a.data_dir = dir_a.clone();
        cfg_a.auto_confirm_2fa = false;
        cfg_a.max_listings_per_sweep = 5;
        cfg_a.loopback_api_base = Some(origin_a.clone());
        cfg_a.loopback_community_origin = Some(origin_a.clone());
        cfg_a.loopback_steam_api_origin = Some(origin_a);
        cfg_a.fixture_cookies_header = Some(format!(
            "sessionid=abc; steamLoginSecure={}%7C%7Cfixtok",
            healthy_prof_a.trim_start_matches("m-")
        ));
        cfg_a.fast_poll_for_test = false;

        let gate_a = SteamRequestGate::new(0, 0, 0, 10_000);
        let rep_a1 = run_market_resume_batch(&cfg_a, Some(gate_a.clone()), None)
            .await
            .unwrap();
        assert_eq!(rep_a1.failed, 5, "sweep 1 should fail the 5 head accounts: {rep_a1:?}");
        assert_eq!(rep_a1.items.len(), 5);
        for (idx, it) in rep_a1.items.iter().enumerate() {
            assert_eq!(it.profile, profs_a[idx]);
            assert!(!it.ok);
        }

        let rep_a2 = run_market_resume_batch(&cfg_a, Some(gate_a), None)
            .await
            .unwrap();
        srv_a.abort();
        assert_eq!(
            rep_a2.items.len(),
            1,
            "failed accounts 1..=5 must be skipped by cooldown so ONLY healthy account 6 is polled: {rep_a2:?}"
        );
        assert_eq!(rep_a2.items[0].profile, healthy_prof_a);
        assert!(rep_a2.items[0].ok);
        assert_eq!(rep_a2.items[0].status, "confirmation_verified_active");
        let rows_a6 = list_market_listings_readonly(&healthy_db_a, Some(&healthy_prof_a)).unwrap();
        assert_eq!(rows_a6[0].listing_status, "verified_active");
        let _ = std::fs::remove_dir_all(&dir_a);

        // Scenario B: Zero-cooldown oldest-first rotation (`fast_poll_for_test = true`).
        // Even with cooldown disabled, advancing per-row `last_held_poll_attempt_ms` on failed
        // polls MUST rotate healthy account 6 to the front of the queue on Sweep 2!
        let dir_b = std::env::temp_dir().join(format!("a3-mb-hfail-ord-{}", Uuid::new_v4()));
        let (_profs_b, healthy_prof_b, healthy_db_b) = seed_six_held_accounts(&dir_b, 30);
        let ml_calls_b = Arc::new(AtomicUsize::new(0));
        let ml_calls_b_srv = Arc::clone(&ml_calls_b);

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let origin_b = format!("http://127.0.0.1:{}", addr_b.port());
        let healthy_sid_b = healthy_prof_b.trim_start_matches("m-").to_string();
        let srv_b = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener_b.accept().await else {
                    break;
                };
                let calls = Arc::clone(&ml_calls_b_srv);
                let hsid = healthy_sid_b.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let idx = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    // Calls 1..=5 (Sweep 1 failing accounts) fail; call 6 (FIRST call of Sweep 2,
                    // which MUST be account 6!) succeeds; calls 7..=10 fail again.
                    let (status, body) = if idx == 6 {
                        (
                            "200 OK",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 1,
                                "listings": [{
                                    "listingid": "998606",
                                    "steamid_lister": hsid,
                                    "price": 130,
                                    "fee": 20,
                                    "currencyid": 2023,
                                    "time_created": due_sec + 6,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "720006", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                }],
                                "listings_to_confirm": [],
                                "listings_on_hold": []
                            })
                            .to_string(),
                        )
                    } else {
                        ("500 Internal Server Error", r#"{"success":false}"#.to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg_b = MarketBatchConfig::default();
        cfg_b.enabled = true;
        cfg_b.dry_run = false;
        cfg_b.enable_live_session = true;
        cfg_b.enable_live_market = true;
        cfg_b.allow_any_price = true;
        cfg_b.data_dir = dir_b.clone();
        cfg_b.auto_confirm_2fa = false;
        cfg_b.max_listings_per_sweep = 5;
        cfg_b.loopback_api_base = Some(origin_b.clone());
        cfg_b.loopback_community_origin = Some(origin_b.clone());
        cfg_b.loopback_steam_api_origin = Some(origin_b);
        cfg_b.fixture_cookies_header = Some(format!(
            "sessionid=abc; steamLoginSecure={}%7C%7Cfixtok",
            healthy_prof_b.trim_start_matches("m-")
        ));
        cfg_b.fast_poll_for_test = true;

        let rep_b1 = run_market_resume_batch(&cfg_b, None, None).await.unwrap();
        assert_eq!(rep_b1.failed, 5);
        let rep_b2 = run_market_resume_batch(&cfg_b, None, None).await.unwrap();
        srv_b.abort();

        assert_eq!(
            rep_b2.items[0].profile, healthy_prof_b,
            "healthy account 6 MUST rotate ahead of the 5 failed accounts on Sweep 2: {rep_b2:?}"
        );
        assert!(rep_b2.items[0].ok);
        assert_eq!(rep_b2.items[0].status, "confirmation_verified_active");
        let rows_b6 = list_market_listings_readonly(&healthy_db_b, Some(&healthy_prof_b)).unwrap();
        assert_eq!(rows_b6[0].listing_status, "verified_active");
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    #[tokio::test]
    async fn inconclusive_held_poll_preserves_held_marker_and_fresh_listing_capacity() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("a3-mb-hinconc-{}", Uuid::new_v4()));
        let now = now_ms();
        let due_ts = now - 600_000;

        let mut held_dbs = Vec::new();
        for i in 1..=5u64 {
            let sid = format!("765611980000997{i:02}");
            let prof = format!("m-{sid}");
            let db = account_ledger_path_for_mode(&dir, &prof, true).unwrap();
            a3_ledger::initialize(&db).unwrap();
            let lid = format!("9997{i:02}");
            upsert_market_listing(
                &db,
                &MarketListingLedgerRecord {
                    request_id: format!("req-hinconc-{i:02}"),
                    profile: prof.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-hinconc-{i:02}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(format!("7300{i:02}")),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(due_ts - 60_000),
                    steam_listing_id: Some(lid.clone()),
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: "unverified_on_mylistings".into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: Some(format!(
                        "listing observed on mylistings in state=held (listingId={lid}); read-only polling only"
                    )),
                    created_at_ms: due_ts - 10_000,
                    updated_at_ms: due_ts + i as i64 * 1_000,
                },
            )
            .unwrap();
            held_dbs.push((prof, db));
        }

        // 6th account starts without ready items on Sweep 1, then receives a fresh ready item
        // before Sweep 2 so we verify Sweep 2's fresh listing is NOT starved by the 5 held rows
        // after Sweep 1's partial mylistings / myhistory error.
        let sid_fresh = "76561198000099799".to_string();
        let prof_fresh = format!("m-{sid_fresh}");
        let db_fresh = account_ledger_path_for_mode(&dir, &prof_fresh, true).unwrap();
        a3_ledger::initialize(&db_fresh).unwrap();

        let sell_hits = Arc::new(AtomicUsize::new(0));
        let fresh_listed = Arc::new(AtomicBool::new(false));
        let sell_hits_srv = Arc::clone(&sell_hits);
        let fresh_listed_srv = Arc::clone(&fresh_listed);
        let sid_fresh_srv = sid_fresh.clone();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let sell_req = Arc::clone(&sell_hits_srv);
                let f_req = Arc::clone(&fresh_listed_srv);
                let sf = sid_fresh_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("/");
                    let (status, ct, body) = if path.contains(&format!("/profiles/{sf}/inventory/")) {
                        (
                            "200 OK",
                            "text/html",
                            format!(
                                r#"<html><script>var g_steamID = "{sf}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                            ),
                        )
                    } else if path.contains(&format!("/inventory/{sf}/5045040/2")) {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"739999","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.starts_with("/market/listings/") {
                        ("200 OK", "text/html", r#"Market_LoadOrderSpread( 999002 );"#.to_string())
                    } else if path.contains("/market/itemordershistogram") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":1,"lowest_sell_order":"150","highest_buy_order":"100","sell_order_graph":[[1.50,2,"2 for ¥ 1.50"]],"buy_order_graph":[[1.00,3,"3 for ¥ 1.00"]]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":100,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.fetch_add(1, Ordering::SeqCst);
                        f_req.store(true, Ordering::SeqCst);
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"requires_confirmation":0,"listingid":"999799"}"#.into(),
                        )
                    } else if path.starts_with("/market/mylistings/") {
                        if f_req.load(Ordering::SeqCst) {
                            (
                                "200 OK",
                                "application/json",
                                json!({
                                    "success": true,
                                    "start": 0,
                                    "pagesize": 100,
                                    "total_count": 1,
                                    "listings": [{
                                        "listingid": "999799",
                                        "steamid_lister": sf,
                                        "price": 131,
                                        "fee": 19,
                                        "currencyid": 2023,
                                        "time_created": chrono::Utc::now().timestamp(),
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "739999", "amount": "1", "market_hash_name": "Mythic Egg" }
                                    }],
                                    "listings_to_confirm": [],
                                    "listings_on_hold": []
                                })
                                .to_string(),
                            )
                        } else {
                            // Partial snapshot (total_count > returned) omitting the 5 held IDs.
                            (
                                "200 OK",
                                "application/json",
                                json!({
                                    "success": true,
                                    "start": 0,
                                    "pagesize": 1,
                                    "total_count": 50,
                                    "listings": [],
                                    "listings_to_confirm": [],
                                    "listings_on_hold": []
                                })
                                .to_string(),
                            )
                        }
                    } else if path.starts_with("/market/myhistory/") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into(),
                        )
                    } else {
                        ("200 OK", "application/json", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = MarketBatchConfig::default();
        cfg.enabled = true;
        cfg.dry_run = false;
        cfg.enable_live_session = true;
        cfg.enable_live_market = true;
        cfg.allow_any_price = true;
        cfg.data_dir = dir.clone();
        cfg.auto_confirm_2fa = false;
        cfg.max_listings_per_sweep = 5;
        cfg.loopback_api_base = Some(origin.clone());
        cfg.loopback_community_origin = Some(origin.clone());
        cfg.loopback_steam_api_origin = Some(origin);
        cfg.fixture_cookies_header = Some(format!(
            "sessionid=abc; steamLoginSecure={sid_fresh}%7C%7Cfixtok"
        ));
        cfg.fixture_session_id = Some("abc".into());
        cfg.fast_poll_for_test = true;

        // Sweep 1: all 5 known-held rows get an inconclusive partial mylistings snapshot.
        let rep1 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        assert_eq!(rep1.failed, 5, "all 5 held polls should fail inconclusively: {rep1:?}");
        for (prof, db) in &held_dbs {
            let rows = list_market_listings_readonly(db, Some(prof)).unwrap();
            assert!(
                is_known_held_listing_row(&rows[0]),
                "inconclusive poll MUST preserve state=held marker on {prof}: {:?}",
                rows[0].last_error
            );
        }

        // Seed fresh ready listing on account 6 before Sweep 2.
        upsert_market_listing(
            &db_fresh,
            &MarketListingLedgerRecord {
                request_id: "req-hinconc-fresh".into(),
                profile: prof_fresh.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-hinconc-fresh".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("739999".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 10_000,
                updated_at_ms: now - 10_000,
            },
        )
        .unwrap();

        // Sweep 2: partial snapshots continue, yet held rows stay in the held queue and
        // MUST NOT consume ordinary `attempted` budget or starve account 6's fresh listing!
        let rep2 = run_market_resume_batch(&cfg, None, None).await.unwrap();
        srv.abort();
        assert_eq!(
            rep2.attempted, 1,
            "held rows must stay in held queue and not charge ordinary attempted budget: {rep2:?}"
        );
        assert_eq!(
            sell_hits.load(Ordering::SeqCst),
            1,
            "account 6 fresh listing MUST receive service on Sweep 2"
        );
        let fresh_rows = list_market_listings_readonly(&db_fresh, Some(&prof_fresh)).unwrap();
        assert_eq!(fresh_rows[0].listing_status, "verified_active");

        let _ = std::fs::remove_dir_all(&dir);

        // Scenario B: Complete empty listings + covered empty history + complete empty inventory
        // with durable dispatch < 24h old (deferred expiry branch) MUST ALSO preserve `state=held`
        // so Sweep 2 still services a fresh listing on account 6.
        let dir_b = std::env::temp_dir().join(format!("a3-mb-habs24-{}", Uuid::new_v4()));
        let mut held_dbs_b = Vec::new();
        for i in 1..=5u64 {
            let sid = format!("765611980000998{i:02}");
            let prof = format!("m-{sid}");
            let db = account_ledger_path_for_mode(&dir_b, &prof, true).unwrap();
            a3_ledger::initialize(&db).unwrap();
            let lid = format!("9998{i:02}");
            let req_id = format!("req-habs24-{i:02}");
            let aid = format!("7400{i:02}");
            upsert_market_listing(
                &db,
                &MarketListingLedgerRecord {
                    request_id: req_id.clone(),
                    profile: prof.clone(),
                    asset_kind: "egg".into(),
                    instance_id: format!("inst-habs24-{i:02}"),
                    export_status: "granted".into(),
                    grant_id: None,
                    steam_item_id: Some(aid.clone()),
                    market_hash_name: Some("Superior Noxrea".into()),
                    available_at_ms: Some(due_ts - 60_000),
                    steam_listing_id: Some(lid.clone()),
                    currency: Some(23),
                    buyer_fen: Some(150),
                    seller_fen: Some(130),
                    fee_fen: Some(20),
                    listing_status: "unverified_on_mylistings".into(),
                    confirmation_state: None,
                    verified_on_mylistings: false,
                    last_error: Some(format!(
                        "listing observed on mylistings in state=held (listingId={lid}); read-only polling only"
                    )),
                    created_at_ms: due_ts - 10_000,
                    updated_at_ms: due_ts + i as i64 * 1_000,
                },
            )
            .unwrap();
            let sell_intent_req = format!("sell:{req_id}:{aid}");
            a3_ledger::begin_write_intent(
                &db,
                &prof,
                "market_sell_asset",
                &aid,
                &sell_intent_req,
                "hash-habs24",
                due_ts - 5_000,
            )
            .unwrap();
            a3_ledger::commit_write_intent(
                &db,
                &sell_intent_req,
                200,
                &json!({"listingId": lid}),
                due_ts - 4_000,
            )
            .unwrap();
            held_dbs_b.push((prof, db));
        }

        let sid_fresh_b = "76561198000099899".to_string();
        let prof_fresh_b = format!("m-{sid_fresh_b}");
        let db_fresh_b = account_ledger_path_for_mode(&dir_b, &prof_fresh_b, true).unwrap();
        a3_ledger::initialize(&db_fresh_b).unwrap();

        let sell_hits_b = Arc::new(AtomicUsize::new(0));
        let fresh_listed_b = Arc::new(AtomicBool::new(false));
        let sell_hits_b_srv = Arc::clone(&sell_hits_b);
        let fresh_listed_b_srv = Arc::clone(&fresh_listed_b);
        let sid_fresh_b_srv = sid_fresh_b.clone();

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let origin_b = format!("http://127.0.0.1:{}", addr_b.port());
        let srv_b = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener_b.accept().await else {
                    break;
                };
                let sell_req = Arc::clone(&sell_hits_b_srv);
                let f_req = Arc::clone(&fresh_listed_b_srv);
                let sf = sid_fresh_b_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (ct, body) = if path.contains(&format!("/profiles/{sf}/inventory/")) {
                        (
                            "text/html",
                            format!(
                                r#"<html><script>var g_steamID = "{sf}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                            ),
                        )
                    } else if path.contains(&format!("/inventory/{sf}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"749999","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/inventory/") {
                        // Complete empty inventory for held accounts (asset neither returned nor expired >=24h).
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":0,"assets":[],"descriptions":[]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":100,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_req.fetch_add(1, Ordering::SeqCst);
                        f_req.store(true, Ordering::SeqCst);
                        (
                            "application/json",
                            r#"{"success":true,"requires_confirmation":0,"listingid":"999899"}"#.into(),
                        )
                    } else if path.starts_with("/market/mylistings/") {
                        if f_req.load(Ordering::SeqCst) {
                            (
                                "application/json",
                                json!({
                                    "success": true,
                                    "start": 0,
                                    "pagesize": 100,
                                    "total_count": 1,
                                    "listings": [{
                                        "listingid": "999899",
                                        "steamid_lister": sf,
                                        "price": 131,
                                        "fee": 19,
                                        "currencyid": 2023,
                                        "time_created": chrono::Utc::now().timestamp(),
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "749999", "amount": "1", "market_hash_name": "Mythic Egg" }
                                    }],
                                    "listings_to_confirm": [],
                                    "listings_on_hold": []
                                })
                                .to_string(),
                            )
                        } else {
                            // Complete empty mylistings.
                            (
                                "application/json",
                                r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"listings":[],"listings_to_confirm":[],"listings_on_hold":[]}"#.into(),
                            )
                        }
                    } else if path.starts_with("/market/myhistory/") {
                        // Covered empty history.
                        (
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"events":[],"listings":{},"purchases":{}}"#.into(),
                        )
                    } else {
                        ("application/json", r#"{"success":false}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg_b = MarketBatchConfig::default();
        cfg_b.enabled = true;
        cfg_b.dry_run = false;
        cfg_b.enable_live_session = true;
        cfg_b.enable_live_market = true;
        cfg_b.allow_any_price = true;
        cfg_b.data_dir = dir_b.clone();
        cfg_b.auto_confirm_2fa = false;
        cfg_b.max_listings_per_sweep = 5;
        cfg_b.loopback_api_base = Some(origin_b.clone());
        cfg_b.loopback_community_origin = Some(origin_b.clone());
        cfg_b.loopback_steam_api_origin = Some(origin_b);
        cfg_b.fixture_cookies_header = Some(format!(
            "sessionid=abc; steamLoginSecure={sid_fresh_b}%7C%7Cfixtok"
        ));
        cfg_b.fixture_session_id = Some("abc".into());
        cfg_b.fast_poll_for_test = true;

        let rep_b1 = run_market_resume_batch(&cfg_b, None, None).await.unwrap();
        assert_eq!(rep_b1.failed, 5, "all 5 deferred-expiry rows should stay unresolved: {rep_b1:?}");
        for (prof, db) in &held_dbs_b {
            let rows = list_market_listings_readonly(db, Some(prof)).unwrap();
            assert!(
                is_known_held_listing_row(&rows[0]),
                "deferred-expiry absent branch (<24h) MUST preserve state=held on {prof}: {:?}",
                rows[0].last_error
            );
        }

        upsert_market_listing(
            &db_fresh_b,
            &MarketListingLedgerRecord {
                request_id: "req-habs24-fresh".into(),
                profile: prof_fresh_b.clone(),
                asset_kind: "egg".into(),
                instance_id: "inst-habs24-fresh".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("749999".into()),
                market_hash_name: Some("Mythic Egg".into()),
                available_at_ms: Some(now - 60_000),
                steam_listing_id: None,
                currency: None,
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now - 10_000,
                updated_at_ms: now - 10_000,
            },
        )
        .unwrap();

        let rep_b2 = run_market_resume_batch(&cfg_b, None, None).await.unwrap();
        srv_b.abort();
        assert_eq!(rep_b2.attempted, 1, "deferred-expiry held rows must stay in held queue: {rep_b2:?}");
        assert_eq!(sell_hits_b.load(Ordering::SeqCst), 1, "account 6 fresh listing MUST receive service on Sweep 2");
        let fresh_rows_b = list_market_listings_readonly(&db_fresh_b, Some(&prof_fresh_b)).unwrap();
        assert_eq!(fresh_rows_b[0].listing_status, "verified_active");
        let _ = std::fs::remove_dir_all(&dir_b);
    }
}
