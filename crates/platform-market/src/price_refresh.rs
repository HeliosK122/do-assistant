use a3_ledger::{
    abort_market_sell_attempt, begin_market_confirmation_attempt, begin_market_sell_attempt,
    commit_market_sales_sync_atomic, commit_market_sell_attempt,
    commit_market_sell_attempt_with_sale, finish_market_confirmation_attempt,
    list_market_listings_readonly, list_unresolved_market_write_intents_readonly,
    record_incidental_market_sales, upsert_account_wallet_cache, upsert_market_listing,
    AccountWalletCacheRecord, MarketConfirmAttemptOutcome, MarketListingLedgerRecord,
    MarketSellAttemptRequest, WriteIntentDecision,
};
use a3_market::community::{
    contains_live_steam_jwt_cookie, read_listings_with_session,
    read_recent_market_sales_page_with_session, CommunitySessionKind, SteamMarketSalesPage,
};
use a3_market::listing::{
    approve_mobile_confirmation_with_session, fetch_mobile_confirmations_with_session,
    submit_sell_item_for_app_with_session,
};
use a3_market::{
    compute_target_buyer_fen, fee_quote, query_steam_time_offset, verify_wallet_for_listing,
    verify_wallet_for_preflight, ApproveConfirmationOutcome, ExpectedListingOrder,
    ListingPricingRule, SellItemOutcome, SteamCommunityAsset, SteamRequestGate, SteamWalletProfile,
    A3_STEAM_APP_ID,
};
use a3_proxy::clash::ManagedMihomoPool;
use a3_proxy::ProxySpec;
use a3_steam::{SteamConnectRequest, SteamKitBrokerClient, SteamSessionProvider, SteamWebCookies};
use platform_ipc::{MarketEnqueueRequest, MarketEnqueueResponse};
use platform_pool::market_history::china_day_from_ms;
use platform_pool::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, check_existing_account_block,
    ensure_steam_id_not_disabled_in_pool, guard_data_dir, load_credential_from_pool,
    resolve_account_proxy_binding, AccountProxyBindingResolution,
};
use platform_pool::pool_types::{
    acquire_exclusive_lock_file, build_network_profile, check_regular_db_file,
    current_resident_shared_handles, load_clash_nodes_from_source, market_prices_db_path,
    market_prices_db_path_for_app, now_ms, resolve_steamkit_exe, sanitize_public_error,
    select_clash_node, LoadedSteamCredential, ScanMarketPricesArgs, ScanMarketPricesReport,
    TempBindingsGuard, PRICE_SCAN_LOCK_FILENAME,
};
use platform_pool::statistics::{convert_minor_between_currencies, load_cached_fx_snapshot};
use platform_pool::resident_proxy::ResidentClashGroup;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;
use uuid::Uuid;

pub const DEFAULT_STEAM_CM_ENDPOINT: &str = "cmp2-sgp1.steamserver.net:443";
const UNRESOLVED_EXPORT_TERMINAL_AGE_MS: i64 = 24 * 3_600_000;
/// +10% seller-market premium (110.00%) applied when the order book has zero active sell offers
/// (sold out / demand exceeds supply), anchored on Steam `priceoverview` median price and/or recent
/// local market baselines and always protected above the highest active buy order.
const NO_SELL_OFFERS_PREMIUM_BPS: i64 = 11_000;

/// Computes a safe, step-aligned buyer price when Steam's order book has no active sell offers.
/// Fail-closed: returns `None` unless at least one positive reference exists from Steam's
/// `priceoverview` (`median_price` / `lowest_price`) or a fresh local price baseline.
fn compute_no_sell_offers_buyer_minor(
    overview_median_minor: Option<i64>,
    overview_lowest_minor: Option<i64>,
    local_baseline_minor: Option<i64>,
    buy_fen: Option<i64>,
    currency_increment: i64,
    effective_min_buyer_minor: i64,
) -> Option<i64> {
    let market_anchor = [
        overview_median_minor,
        overview_lowest_minor,
        local_baseline_minor,
    ]
    .into_iter()
    .flatten()
    .filter(|&v| v > 0)
    .max()?;
    let base = buy_fen
        .filter(|&v| v > 0)
        .map_or(market_anchor, |b| market_anchor.max(b));
    let lifted = base
        .saturating_mul(NO_SELL_OFFERS_PREMIUM_BPS)
        .saturating_add(9_999)
        / 10_000;
    let inc = currency_increment.max(1);
    let aligned = if lifted % inc == 0 {
        lifted
    } else {
        lifted.saturating_add(inc - (lifted % inc))
    };
    Some(aligned.max(effective_min_buyer_minor))
}

fn lookup_local_baseline_for_hash_in_currency(
    data_dir: &Path,
    app_id: u32,
    is_loopback: bool,
    market_hash_name: &str,
    target_currency: i64,
    ts_ms: i64,
) -> Option<i64> {
    let db_path = market_prices_db_path_for_app(data_dir, app_id, is_loopback);
    if !check_regular_db_file(&db_path).unwrap_or(false) {
        return None;
    }
    let rows = a3_market::load_fresh_baselines(
        &db_path,
        1, // local market-prices DB is scanned in USD (currency 1)
        ts_ms,
        crate::daemon::NON_A3_EXPORT_BASELINE_MAX_AGE_MS,
    )
    .ok()?;
    let needle = market_hash_name.trim();
    let baseline_usd = rows
        .into_iter()
        .find(|b| b.hash_name.trim().eq_ignore_ascii_case(needle))
        .map(|b| b.rolling_median_minor.max(b.latest_lowest_minor))
        .filter(|&v| v > 0)?;
    if target_currency == 1 {
        return Some(baseline_usd);
    }
    let fx = load_cached_fx_snapshot(data_dir)?;
    convert_minor_between_currencies(baseline_usd, 1, target_currency, Some(&fx))
        .filter(|&v| v > 0)
}

pub type SharedWebCookieFuture<'a> = Pin<
    Box<dyn Future<Output = std::result::Result<Option<(String, String)>, String>> + Send + 'a>,
>;

/// Shared Steam Community web cookie provider implemented by `steam-core` on top of the
/// single shared `SteamBroker.exe` CM session.
///
/// Returning `Ok(Some((cookies_header, session_id)))` short-circuits standalone `SteamKitProbe`
/// spawning; returning `Ok(None)` indicates an unmanaged account allowed to fall back; returning
/// `Err(_)` for a managed account MUST fail closed without spawning a duplicate CM login.
pub trait SharedWebCookieProvider: Send + Sync {
    fn fetch_web_cookie_for_account<'a>(
        &'a self,
        steam_id: &'a str,
        account: &'a str,
    ) -> SharedWebCookieFuture<'a>;
}

/// Formats `(cookies_header, session_id)` using `a3_steam::build_web_cookies_from_token`
/// (`steamLoginSecure={steam_id}%7C%7C{access_token}; sessionid={session_id}`).
pub fn format_steam_web_cookie_pair(
    steam_id: &str,
    access_token: &str,
) -> std::result::Result<(String, String), String> {
    let wc = a3_steam::build_web_cookies_from_token(
        steam_id,
        Some(access_token),
        String::new(),
        0,
    )
    .map_err(|e| e.to_string())?;
    Ok((wc.cookies_header.clone(), wc.session_id.clone()))
}

struct RegisteredWebCookieProvider {
    id: u64,
    provider: Arc<dyn SharedWebCookieProvider>,
}

static SHARED_WEB_COOKIE_PROVIDERS: OnceLock<RwLock<HashMap<String, RegisteredWebCookieProvider>>> =
    OnceLock::new();
static NEXT_WEB_COOKIE_PROVIDER_ID: AtomicU64 = AtomicU64::new(1);

fn normalize_web_cookie_provider_key(path: &Path) -> String {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let raw = resolved.to_string_lossy();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    #[cfg(windows)]
    {
        stripped.replace('/', r"\").to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        stripped.to_string()
    }
}

pub struct SharedWebCookieProviderGuard {
    data_dir_key: String,
    provider_id: u64,
}

impl Drop for SharedWebCookieProviderGuard {
    fn drop(&mut self) {
        if let Some(lock) = SHARED_WEB_COOKIE_PROVIDERS.get() {
            let mut guard = lock.write().unwrap_or_else(|e| e.into_inner());
            if guard
                .get(&self.data_dir_key)
                .is_some_and(|entry| entry.id == self.provider_id)
            {
                guard.remove(&self.data_dir_key);
            }
        }
    }
}

pub fn install_shared_web_cookie_provider(
    data_dir: &Path,
    provider: Arc<dyn SharedWebCookieProvider>,
) -> SharedWebCookieProviderGuard {
    let data_dir_key = normalize_web_cookie_provider_key(data_dir);
    let provider_id = NEXT_WEB_COOKIE_PROVIDER_ID.fetch_add(1, AtomicOrdering::AcqRel);
    let lock = SHARED_WEB_COOKIE_PROVIDERS.get_or_init(|| RwLock::new(HashMap::new()));
    lock.write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(data_dir_key.clone(), RegisteredWebCookieProvider { id: provider_id, provider });
    SharedWebCookieProviderGuard {
        data_dir_key,
        provider_id,
    }
}

pub fn current_shared_web_cookie_provider(
    data_dir: &Path,
) -> Option<Arc<dyn SharedWebCookieProvider>> {
    let key = normalize_web_cookie_provider_key(data_dir);
    let lock = SHARED_WEB_COOKIE_PROVIDERS.get()?;
    lock.read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .map(|entry| Arc::clone(&entry.provider))
}

fn parse_shared_web_cookie_pair(
    steam_id: &str,
    cookies_header: String,
    session_id: String,
    context_label: &str,
) -> std::result::Result<SteamWebCookies, String> {
    let session_id = session_id.trim().to_string();
    let cookies_header = cookies_header.trim().to_string();
    if session_id.is_empty()
        || session_id.len() > 128
        || session_id
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b == b';')
    {
        return Err(format!(
            "shared SteamBroker returned malformed sessionid during {context_label}"
        ));
    }
    if cookies_header.is_empty() || cookies_header.bytes().any(|b| b.is_ascii_control()) {
        return Err(format!(
            "shared SteamBroker returned malformed cookie header during {context_label}"
        ));
    }
    let expected_prefix = format!("{steam_id}%7C%7C");
    let mut steam_login_secure: Option<String> = None;
    let mut has_matching_session_id = false;
    for part in cookies_header.split(';') {
        let kv = part.trim();
        if let Some(val) = kv.strip_prefix("steamLoginSecure=") {
            if val.starts_with(&expected_prefix) && val.len() > expected_prefix.len() {
                steam_login_secure = Some(val.to_string());
            }
        } else if let Some(val) = kv.strip_prefix("sessionid=") {
            if val == session_id {
                has_matching_session_id = true;
            }
        }
    }
    let Some(steam_login_secure) = steam_login_secure else {
        return Err(format!(
            "shared SteamBroker cookie header missing valid steamLoginSecure for {steam_id} during {context_label}"
        ));
    };
    if !has_matching_session_id {
        return Err(format!(
            "shared SteamBroker cookie header missing matching sessionid during {context_label}"
        ));
    }
    Ok(SteamWebCookies {
        session_id,
        steam_login_secure,
        cookies_header,
        session_generation: String::new(),
        network_revision: 0,
    })
}

async fn wait_for_stop_signal(stop_rx: Option<&tokio::sync::watch::Receiver<bool>>) {
    if let Some(rx) = stop_rx {
        let mut rx = rx.clone();
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    } else {
        std::future::pending::<()>().await;
    }
}

#[derive(Debug, Clone)]
pub struct MarketSellArgs {
    pub data_dir: PathBuf,
    pub profile: String,
    pub enable_live_session: bool,
    pub enable_live_market: bool,
    pub dry_run: bool,
    pub skip_export: bool,
    pub resume_request_id: Option<String>,
    pub asset_kind: String,
    pub instance_id: Option<String>,
    pub undercut_minor: i64,
    pub buy_mode_enabled: bool,
    pub buy_mode_threshold_percent: i64,
    pub buy_mode_min_buy_count: i64,
    pub min_buyer_minor: i64,
    pub currency_min_floors: BTreeMap<i64, i64>,
    pub expected_currency: Option<i64>,
    pub require_explicit_currency_floor: bool,
    pub fallback_buyer_minor: Option<i64>,
    pub auto_confirm_2fa: bool,
    pub export_poll_timeout_secs: u64,
    pub steam_id: Option<String>,
    pub tbh_vault_dir: Option<PathBuf>,
    pub steamkit_exe: Option<PathBuf>,
    pub cm_endpoint: Option<String>,
    pub device_id: Option<String>,
    pub proxy: Option<String>,
    pub clash_node: Option<String>,
    pub clash_config: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    pub loopback_api_base: Option<String>,
    pub loopback_community_origin: Option<String>,
    pub loopback_steam_api_origin: Option<String>,
    pub fixture_ticket_hex: Option<String>,
    pub fixture_cookies_header: Option<String>,
    pub fixture_session_id: Option<String>,
    pub fixture_identity_secret: Option<String>,
    pub fast_poll_for_test: bool,
    pub stop_rx: Option<tokio::sync::watch::Receiver<bool>>,
    pub shared_gate: Option<SteamRequestGate>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GameTradableCandidate {
    pub asset_kind: String,
    pub instance_id: String,
    pub code: String,
    pub grade: String,
    pub label: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketReadinessView {
    pub tamer_level: u32,
    pub tamer_exp: u64,
    pub tamer_total_exp: u64,
    pub n159_unlocked: bool,
    pub normal_cleared: u32,
    pub f2b_cleared: bool,
    pub gold_balance: u64,
    pub has_identity_secret: bool,
    pub has_web_cookies: bool,
    pub consumable_summary: BTreeMap<String, u64>,
    pub game_tradable_count: usize,
    pub game_tradable_samples: Vec<GameTradableCandidate>,
    pub existing_exports_count: usize,
    pub existing_exports: Value,
    pub wallet_profile: Option<SteamWalletProfile>,
    pub wallet_verified_for_listing: bool,
    pub wallet_verify_error: Option<String>,
    pub steam_inventory_total: usize,
    pub steam_marketable_assets: Vec<SteamCommunityAsset>,
    pub steam_active_listings_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketSellReport {
    pub ok: bool,
    pub profile: String,
    pub mode: String,
    pub dry_run: bool,
    pub proxy_route: Option<String>,
    pub clash_node_label: Option<String>,
    pub readiness: Option<MarketReadinessView>,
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

fn is_cancelled(stop_rx: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    stop_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

fn payload_hash(v: &Value) -> String {
    let mut h = Sha256::new();
    h.update(serde_json::to_vec(v).unwrap_or_default());
    hex::encode(h.finalize())
}

pub fn should_archive_stale_unresolved_export(
    lower_state: &str,
    req_val: &Value,
    created_at_ms: i64,
    now_ms_val: i64,
) -> bool {
    if lower_state != "unresolved" || created_at_ms <= 0 {
        return false;
    }
    let has_fingerprint = req_val
        .get("fingerprint")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    if has_fingerprint {
        return false;
    }
    now_ms_val.saturating_sub(created_at_ms) >= UNRESOLVED_EXPORT_TERMINAL_AGE_MS
}

pub fn format_minor_units(minor: i64) -> String {
    let sign = if minor < 0 { "-" } else { "" };
    let abs = minor.unsigned_abs();
    format!("{sign}{}.{:02}", abs / 100, abs % 100)
}

pub fn market_sale_record(
    profile: &str,
    s: &a3_market::SteamMarketSoldRecord,
    checked_at_ms: i64,
) -> a3_ledger::MarketSaleLedgerRecord {
    a3_ledger::MarketSaleLedgerRecord {
        trade_id: format!("{}:{}", s.steam_id, s.purchase_id),
        profile: profile.to_string(),
        steam_id: s.steam_id.clone(),
        purchase_id: s.purchase_id.clone(),
        listing_id: s.listing_id.clone(),
        asset_id: s.asset_id.clone(),
        market_hash_name: s.hash.clone(),
        item_name: s.hash.clone(),
        amount: s.amount.max(1),
        currency: s.currency,
        seller_fen: s.seller_fen,
        fee_fen: s.fee_fen,
        buyer_fen: s.buyer_fen,
        sold_at_ms: s.sold_at_ms,
        day: china_day_from_ms(s.sold_at_ms),
        state: if s.funds_held {
            "sold_held".into()
        } else {
            "sold".into()
        },
        first_seen_at_ms: checked_at_ms,
        checked_at_ms,
    }
}

/// Persists a boundary-aware `SteamMarketSalesPage` atomically (sales rows + matched listing
/// `verified_sold` transitions + sync cursor in ONE SQLite transaction).
/// Sets `complete = true` ONLY when real pagination evidence proves the history end was reached.
pub fn persist_sales_page_to_ledger(
    ledger_db: &Path,
    profile: &str,
    steam_id: &str,
    page: &SteamMarketSalesPage,
    checked_at_ms: i64,
) -> std::result::Result<usize, String> {
    let records: Vec<_> = page
        .sales
        .iter()
        .map(|sale| market_sale_record(profile, sale, checked_at_ms))
        .collect();
    let complete = page.reached_history_end && !page.truncated;
    let earliest_observed = page
        .oldest_observed_event_ms
        .or_else(|| page.sales.iter().map(|s| s.sold_at_ms).min());
    let covered_from_ms = if complete {
        // Only when server pagination explicitly proved no older events exist can coverage extend
        // to the full 30-day reporting window.
        Some(
            earliest_observed
                .unwrap_or(checked_at_ms)
                .min(checked_at_ms.saturating_sub(30 * 24 * 60 * 60 * 1_000)),
        )
    } else {
        // Truncated or lacking pagination boundary evidence: report strictly observed interval only.
        earliest_observed
    };
    let message = if complete {
        format!(
            "已完整核验 {} 笔成交（原始事件 {}，来源 {}）",
            records.len(),
            page.raw_events_seen,
            page.source
        )
    } else {
        format!(
            "已核验部分成交 {} 笔（原始事件 {}，分页未触底/已截断，来源 {}）",
            records.len(),
            page.raw_events_seen,
            page.source
        )
    };
    let sync_rec = a3_ledger::MarketSalesSyncRecord {
        profile: profile.to_string(),
        steam_id: steam_id.to_string(),
        last_checked_at_ms: Some(checked_at_ms),
        covered_from_ms,
        covered_through_ms: Some(checked_at_ms),
        complete,
        message,
        updated_at_ms: checked_at_ms,
    };
    let (written, _marked_sold) =
        commit_market_sales_sync_atomic(ledger_db, &records, &sync_rec)
            .map_err(|e| e.to_string())?;
    Ok(written)
}

/// Persists incidental seller-side sales observations (e.g. from reprice or batch readback)
/// atomically into `market_sales`, reconciles matched listings to `verified_sold`, and settles
/// in-flight `market_confirm_2fa` intents WITHOUT modifying `market_sales_sync.complete` or
/// advancing `market_sales_sync.last_checked_at_ms`.
pub fn persist_myhistory_sales_to_ledger(
    ledger_db: &Path,
    profile: &str,
    _steam_id: &str,
    sales: &[a3_market::SteamMarketSoldRecord],
    checked_at_ms: i64,
) -> std::result::Result<usize, String> {
    if sales.is_empty() {
        return Ok(0);
    }
    let records: Vec<_> = sales
        .iter()
        .map(|sale| market_sale_record(profile, sale, checked_at_ms))
        .collect();
    let (written, _marked_sold) =
        record_incidental_market_sales(ledger_db, &records, checked_at_ms)
            .map_err(|e| e.to_string())?;
    Ok(written)
}

pub async fn cleanup_broker(
    broker_opt: Option<SteamKitBrokerClient>,
    steam_id: &str,
    ticket_lease: Option<String>,
) {
    if let Some(broker) = broker_opt {
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            if let Some(lease) = ticket_lease {
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    broker.release_ticket(steam_id, &lease),
                )
                .await;
            }
            let _ = tokio::time::timeout(Duration::from_millis(1_500), broker.disconnect(steam_id))
                .await;
            let _ = tokio::time::timeout(Duration::from_millis(1_500), broker.shutdown()).await;
        })
        .await;
    }
}

/// Resolves a Clash selector for market/sales/reprice tasks: first tries reusing the already-running
/// resident Mihomo listener (zero extra `verge-mihomo.exe`), falling back to an ephemeral group.
pub async fn resolve_market_clash_proxy_or_spawn(
    data_dir: &Path,
    selector: &str,
    clash_config_opt: Option<&Path>,
    allow_insecure_tls: bool,
    mihomo_pool: &ManagedMihomoPool,
    context_label: &str,
) -> std::result::Result<(ProxySpec, Option<String>, Option<Arc<ResidentClashGroup>>), String> {
    if let Some(handles) = current_resident_shared_handles(data_dir) {
        if let Some(router) = handles.router {
            if let Some((spec, group_lease)) = router.resolve_active_proxy_for_selector(selector) {
                return Ok((spec, None, group_lease));
            }
        }
    }
    let (exe_opt, _, doc) = load_clash_nodes_from_source(clash_config_opt, allow_insecure_tls)?;
    let exe = exe_opt.ok_or_else(|| format!("Mihomo executable not found for {context_label}"))?;
    let chosen = select_clash_node(&doc.nodes, selector)?.clone();
    let snap = mihomo_pool
        .spawn_group(&exe, &[chosen], false)
        .await
        .map_err(|e| format!("failed to start isolated Mihomo for {context_label}: {e}"))?;
    let Some(binding) = snap.nodes.first() else {
        mihomo_pool.stop_group(&snap.group_id);
        return Err("Mihomo snapshot returned zero bindings".into());
    };
    let proxy_url = format!(
        "http://{}:{}@127.0.0.1:{}/",
        binding.username, binding.password, binding.port
    );
    match ProxySpec::parse(Some(&proxy_url)) {
        Ok(spec) => Ok((spec, Some(snap.group_id), None)),
        Err(e) => {
            mihomo_pool.stop_group(&snap.group_id);
            Err(format!("invalid Mihomo proxy URL: {e}"))
        }
    }
}

/// Acquires Steam Community web cookies for market/sales/reprice tasks.
/// Prefers the `steam-core` `SharedWebCookieProvider` when installed so managed accounts reuse
/// the single shared `SteamBroker` CM session without spawning a duplicate `SteamKitProbe` login.
pub async fn acquire_market_web_cookies(
    data_dir: &Path,
    steam_id: &str,
    cred: &LoadedSteamCredential,
    proxy: &ProxySpec,
    steamkit_exe_opt: Option<&Path>,
    stop_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    context_label: &str,
) -> std::result::Result<SteamWebCookies, String> {
    if let Some(provider) = current_shared_web_cookie_provider(data_dir) {
        let shared_res = tokio::select! {
            biased;
            _ = wait_for_stop_signal(stop_rx) => {
                return Err(format!(
                    "CANCELLED_BY_SHUTDOWN: halted during {context_label} shared web cookie fetch"
                ));
            }
            res = provider.fetch_web_cookie_for_account(steam_id, &cred.account) => res,
        };
        match shared_res {
            Ok(Some((cookies_header, session_id))) => {
                return parse_shared_web_cookie_pair(
                    steam_id,
                    cookies_header,
                    session_id,
                    context_label,
                );
            }
            Ok(None) => {
                // Explicitly unmanaged by shared provider: fall through to standalone fallback.
            }
            Err(err) => {
                // Fail-closed for managed accounts: NEVER silently fall back to duplicate CM login.
                return Err(format!(
                    "shared SteamBroker web cookies failed during {context_label}: {}",
                    sanitize_public_error(&err)
                ));
            }
        }
    }

    let cm_endpoint = cred
        .endpoint
        .clone()
        .unwrap_or_else(|| DEFAULT_STEAM_CM_ENDPOINT.to_string());
    a3_steam::validate_cm_endpoint(&cm_endpoint).map_err(|e| e.to_string())?;
    let connect_req = SteamConnectRequest {
        steam_id: steam_id.to_string(),
        account: cred.account.clone(),
        password: cred.password.clone(),
        refresh_token: cred.refresh_token.clone(),
        endpoint: cm_endpoint,
        measure_startup: false,
        network: Some(build_network_profile(steam_id)),
        proxy_spec: Some(proxy.clone()),
        ensure_free_license: false,
    };

    if let Some(handles) = current_resident_shared_handles(data_dir) {
        if let Some(shared_broker) = handles.broker {
            if handles.broker_steam_ids.contains(steam_id) {
                let _acct_guard = shared_broker.lock_account(steam_id).await;
                if shared_broker.session_state(steam_id) == a3_steam::SteamSessionState::LoggedIn {
                    return shared_broker
                        .web_cookies(steam_id)
                        .await
                        .map_err(|err| format!("Steam web cookies failed during {context_label}: {err}"));
                }
                let conn_res = tokio::select! {
                    biased;
                    _ = wait_for_stop_signal(stop_rx) => {
                        let _ = tokio::time::timeout(Duration::from_secs(3), shared_broker.disconnect(steam_id)).await;
                        return Err(format!("CANCELLED_BY_SHUTDOWN: halted during {context_label} connect"));
                    }
                    res = a3_steam::global_cm_router().connect_with_failover(shared_broker.as_ref(), &connect_req, false, true) => res,
                };
                if let Err(err) = conn_res {
                    let _ = tokio::time::timeout(Duration::from_secs(3), shared_broker.disconnect(steam_id)).await;
                    return Err(format!("Steam CM login failed during {context_label}: {err}"));
                }
                let wc_res = shared_broker.web_cookies(steam_id).await;
                let _ = tokio::time::timeout(Duration::from_secs(3), shared_broker.disconnect(steam_id)).await;
                return wc_res
                    .map_err(|err| format!("Steam web cookies failed during {context_label}: {err}"));
            }
        }
    }

    let steamkit_exe = resolve_steamkit_exe(steamkit_exe_opt)?;
    let bindings_path = data_dir.join(format!("steam-bindings-mkt-{}.json", Uuid::new_v4()));
    let bindings_json = serde_json::to_vec(&json!({ &cred.account: &cred.steam_id }))
        .map_err(|e| format!("encode bindings failed: {e}"))?;
    let mut bindings_guard = TempBindingsGuard::write_json(bindings_path, &bindings_json)?;
    let broker = SteamKitBrokerClient::spawn_session_broker(
        &steamkit_exe,
        bindings_guard.path(),
        true,
        Duration::from_secs(30),
    )
    .await
    .map_err(|e| format!("failed to spawn SteamKitProbe for {context_label}: {e}"))?
    .with_cleanup_bindings_file(bindings_guard.disarm());

    let conn_res = tokio::select! {
        biased;
        _ = wait_for_stop_signal(stop_rx) => {
            cleanup_broker(Some(broker), steam_id, None).await;
            return Err(format!("CANCELLED_BY_SHUTDOWN: halted during {context_label} connect"));
        }
        res = a3_steam::global_cm_router().connect_with_failover(&broker, &connect_req, false, true) => res,
    };
    if let Err(err) = conn_res {
        cleanup_broker(Some(broker), steam_id, None).await;
        return Err(format!("Steam CM login failed during {context_label}: {err}"));
    }
    let wc = match broker.web_cookies(steam_id).await {
        Ok(wc) => wc,
        Err(err) => {
            cleanup_broker(Some(broker), steam_id, None).await;
            return Err(format!("Steam web cookies failed during {context_label}: {err}"));
        }
    };
    cleanup_broker(Some(broker), steam_id, None).await;
    Ok(wc)
}

#[allow(clippy::too_many_arguments)]
pub async fn sync_account_sales_history(
    data_dir: &Path,
    profile: &str,
    steamkit_exe_opt: Option<&Path>,
    clash_config_opt: Option<&Path>,
    allow_insecure_tls: bool,
    shared_gate: SteamRequestGate,
    stop_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> std::result::Result<(usize, bool), String> {
    if is_cancelled(&stop_rx) {
        return Err("CANCELLED_BY_SHUTDOWN: halted before sales sync".into());
    }
    let data_dir = guard_data_dir(data_dir)?;
    let (canonical_profile, canonical_steam_id) = canonicalize_account_identity(profile, None)?;
    ensure_steam_id_not_disabled_in_pool(&data_dir, &canonical_steam_id)?;

    let ledger_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, false)?;
    let acct_dir = ledger_db
        .parent()
        .ok_or_else(|| "invalid account ledger parent directory".to_string())?;
    let _lock = acquire_exclusive_lock_file(acct_dir, "market.lock")?;

    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut clash_group_id: Option<String> = None;
    let mut _resident_group_lease = None;
    let proxy = match resolve_account_proxy_binding(&data_dir, &canonical_steam_id) {
        AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
            return Err(format!("sales sync skipped (proxy blocked/invalid): {reason}"));
        }
        AccountProxyBindingResolution::Direct => ProxySpec::Direct,
        AccountProxyBindingResolution::ManualProxy(spec) => spec,
        AccountProxyBindingResolution::ClashSelector(sel) => {
            let (spec, gid, lease) = resolve_market_clash_proxy_or_spawn(
                &data_dir,
                &sel,
                clash_config_opt,
                allow_insecure_tls,
                &mihomo_pool,
                "sales sync",
            )
            .await?;
            clash_group_id = gid;
            _resident_group_lease = lease;
            spec
        }
        AccountProxyBindingResolution::Unbound => {
            return Err("sales sync skipped: account has no bound proxy".into());
        }
    };

    let sync_res = async {
        let cred = load_credential_from_pool(&data_dir, &canonical_steam_id)?;
        let wc = acquire_market_web_cookies(
            &data_dir,
            &canonical_steam_id,
            &cred,
            &proxy,
            steamkit_exe_opt,
            stop_rx.as_ref(),
            &format!("sales sync ({canonical_profile})"),
        )
        .await?;

        let mut gate = shared_gate;
        if let Some(rx) = stop_rx {
            gate = gate.with_stop_rx(rx);
        }
        let before_cooldowns = gate.snapshot().cooldowns;
        let sales_page = read_recent_market_sales_page_with_session(
            CommunitySessionKind::Live,
            &canonical_steam_id,
            &wc.cookies_header,
            &proxy,
            &gate,
            None,
        )
        .await
        .map_err(|e| format!("read_recent_market_sales failed: {e}"))?;
        let after_snap = gate.snapshot();
        let throttled = after_snap.cooldowns > before_cooldowns || after_snap.throttled;
        let written = persist_sales_page_to_ledger(
            &ledger_db,
            &canonical_profile,
            &canonical_steam_id,
            &sales_page,
            now_ms(),
        )?;
        Ok((written, throttled))
    }
    .await;

    if let Some(gid) = clash_group_id {
        mihomo_pool.stop_group(&gid);
    }
    sync_res
}

fn redact_proxy_input(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("direct") {
        return "direct".to_string();
    }
    ProxySpec::parse(Some(trimmed))
        .map(|spec| spec.redacted_label())
        .unwrap_or_else(|_| "<redacted-proxy>".to_string())
}

fn is_literal_loopback_proxy(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("direct") {
        return true;
    }
    if trimmed.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
        return false;
    }
    let Some((_scheme, rest)) = trimmed.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, hp)| hp);
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        let Some((ip_literal, suffix)) = after_bracket.split_once(']') else {
            return false;
        };
        if ip_literal != "::1" {
            return false;
        }
        suffix
            .strip_prefix(':')
            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        let Some((host, port)) = host_port.split_once(':') else {
            return false;
        };
        host == "127.0.0.1" && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
    }
}

/// Alias for `scan_market_prices` matching the platform price-refresh entry point.
pub async fn refresh_market_prices(
    args: ScanMarketPricesArgs,
) -> std::result::Result<ScanMarketPricesReport, String> {
    scan_market_prices(args).await
}

/// Executes an anonymous (or opt-in `--cookie-profile`) read-only Steam Market scan for A3 (`5045040`),
/// persisting samples and rolling-median baselines to `<data_dir>/market-prices.sqlite`
/// (or `<data_dir>/loopback-market-prices.sqlite` in loopback test mode).
pub async fn scan_market_prices(
    args: ScanMarketPricesArgs,
) -> std::result::Result<ScanMarketPricesReport, String> {
    scan_market_prices_for_app(args, A3_STEAM_APP_ID).await
}

/// Executes an anonymous (or opt-in `--cookie-profile`) read-only Steam Market scan for any supported
/// SteamHub `app_id` (`5045040` A3 -> `market-prices.sqlite`, `5367810` BoS -> `market-prices-5367810.sqlite`).
pub async fn scan_market_prices_for_app(
    args: ScanMarketPricesArgs,
    app_id: u32,
) -> std::result::Result<ScanMarketPricesReport, String> {
    if !a3_market::is_supported_market_app_id(app_id) {
        return Err(format!("unsupported market scan app_id: {app_id}"));
    }
    let data_dir = guard_data_dir(&args.data_dir)?;
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("failed to create data_dir: {e}"))?;
    let _price_scan_lock = acquire_exclusive_lock_file(&data_dir, PRICE_SCAN_LOCK_FILENAME)?;

    if !(a3_market::MIN_SCAN_MAX_PAGES..=a3_market::MAX_SCAN_MAX_PAGES).contains(&args.max_pages) {
        return Err(format!(
            "invalid --max-pages {} (must be within {}..={})",
            args.max_pages,
            a3_market::MIN_SCAN_MAX_PAGES,
            a3_market::MAX_SCAN_MAX_PAGES
        ));
    }
    let currency_id = a3_market::currency_id(args.currency).ok_or_else(|| {
        format!(
            "invalid --currency {} (must be Steam currency ID 1..=47)",
            args.currency
        )
    })?;
    if !(1..=720).contains(&args.retention_hours) {
        return Err(format!(
            "invalid --retention-hours {} (must be within 1..=720)",
            args.retention_hours
        ));
    }
    let retention_ms = (args.retention_hours as i64)
        .checked_mul(3_600_000)
        .ok_or_else(|| "retention_hours overflow".to_string())?;

    let is_loopback = args.loopback_market_origin.is_some();
    let origin = match args.loopback_market_origin {
        Some(raw) => {
            let trimmed = raw.trim().trim_end_matches('/');
            let parsed = a3_proxy::parse_loopback_http_url(trimmed).ok_or_else(|| {
                format!(
                    "invalid --loopback-market-origin {raw:?}: must be a literal loopback http://127.0.0.1[:port] or http://[::1][:port] origin"
                )
            })?;
            if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
                return Err(format!(
                    "invalid --loopback-market-origin {raw:?}: must not include path, query, or fragment"
                ));
            }
            trimmed.to_string()
        }
        None => a3_market::DEFAULT_SCAN_ORIGIN.to_string(),
    };

    if is_loopback {
        if args.clash_node.is_some() || args.clash_config.is_some() {
            return Err(
                "--clash-node and --clash-config are forbidden when --loopback-market-origin is set"
                    .to_string(),
            );
        }
        if args.cookie_profile.is_some() {
            return Err(
                "--cookie-profile is forbidden when --loopback-market-origin is set".to_string(),
            );
        }
    }

    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut proxies: Vec<ProxySpec> = Vec::new();
    let mut cookie_header: Option<String> = None;

    let explicit_proxies: Vec<&str> = args
        .raw_proxies
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    if let Some(cookie_profile_raw) = args.cookie_profile.as_deref() {
        let (canonical_profile, steam_id) = canonicalize_account_identity(cookie_profile_raw, None)?;
        let cred = load_credential_from_pool(&data_dir, &steam_id)?;

        let account_proxy = match resolve_account_proxy_binding(&data_dir, &steam_id) {
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                return Err(format!(
                    "refusing --cookie-profile {canonical_profile} (bound proxy blocked/invalid): {reason}"
                ));
            }
            AccountProxyBindingResolution::Direct => ProxySpec::Direct,
            AccountProxyBindingResolution::ManualProxy(spec) => spec,
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let (exe_opt, _, doc) =
                    load_clash_nodes_from_source(args.clash_config.as_deref(), false)?;
                let exe = exe_opt.ok_or_else(|| {
                    "cannot launch Mihomo for --cookie-profile: executable not found".to_string()
                })?;
                let chosen = select_clash_node(&doc.nodes, &sel)?.clone();
                let snap = mihomo_pool
                    .spawn_ephemeral_pool_group(&exe, &[chosen])
                    .await
                    .map_err(|e| {
                        mihomo_pool.stop_all();
                        format!("failed to start ephemeral Mihomo for --cookie-profile: {e}")
                    })?;
                let Some(binding) = snap.nodes.first() else {
                    mihomo_pool.stop_all();
                    return Err("ephemeral Mihomo snapshot returned zero bindings".to_string());
                };
                let proxy_url = format!(
                    "http://{}:{}@127.0.0.1:{}/",
                    binding.username, binding.password, binding.port
                );
                ProxySpec::parse(Some(&proxy_url)).map_err(|e| {
                    mihomo_pool.stop_all();
                    format!("invalid Mihomo proxy URL: {e}")
                })?
            }
            AccountProxyBindingResolution::Unbound => {
                if let Some(selector) = args.clash_node.as_deref() {
                    let (exe_opt, _, doc) =
                        load_clash_nodes_from_source(args.clash_config.as_deref(), false)?;
                    let exe = exe_opt.ok_or_else(|| {
                        "cannot launch Mihomo for --cookie-profile: executable not found"
                            .to_string()
                    })?;
                    let chosen = select_clash_node(&doc.nodes, selector)?.clone();
                    let snap = mihomo_pool
                        .spawn_ephemeral_pool_group(&exe, &[chosen])
                        .await
                        .map_err(|e| {
                            mihomo_pool.stop_all();
                            format!("failed to start ephemeral Mihomo for --cookie-profile: {e}")
                        })?;
                    let Some(binding) = snap.nodes.first() else {
                        mihomo_pool.stop_all();
                        return Err("ephemeral Mihomo snapshot returned zero bindings".to_string());
                    };
                    let proxy_url = format!(
                        "http://{}:{}@127.0.0.1:{}/",
                        binding.username, binding.password, binding.port
                    );
                    ProxySpec::parse(Some(&proxy_url)).map_err(|e| {
                        mihomo_pool.stop_all();
                        format!("invalid Mihomo proxy URL: {e}")
                    })?
                } else if let Some(first_raw) = explicit_proxies.first() {
                    ProxySpec::parse(Some(first_raw)).map_err(|e| {
                        format!("invalid --proxy {}: {e}", redact_proxy_input(first_raw))
                    })?
                } else {
                    return Err(format!(
                        "--cookie-profile {canonical_profile} has no bound proxy; bind a proxy or pass --clash-node/--proxy"
                    ));
                }
            }
        };

        let web_cookies = match acquire_market_web_cookies(
            &data_dir,
            &cred.steam_id,
            &cred,
            &account_proxy,
            args.steamkit_exe.as_deref(),
            None,
            &format!("price scan --cookie-profile ({canonical_profile})"),
        )
        .await
        {
            Ok(c) => c,
            Err(err) => {
                mihomo_pool.stop_all();
                return Err(format!(
                    "failed to fetch Steam web cookies for --cookie-profile: {err}"
                ));
            }
        };
        cookie_header = Some(web_cookies.cookies_header.clone());
        proxies.push(account_proxy);
    } else if !explicit_proxies.is_empty() {
        for raw in explicit_proxies {
            if is_loopback && !is_literal_loopback_proxy(raw) {
                return Err(format!(
                    "invalid --proxy {} for --loopback-market-origin: proxy host must be literal 127.0.0.1 / [::1] or \"direct\"",
                    redact_proxy_input(raw)
                ));
            }
            let spec = ProxySpec::parse(Some(raw))
                .map_err(|e| format!("invalid --proxy {}: {e}", redact_proxy_input(raw)))?;
            proxies.push(spec);
        }
    } else if !is_loopback {
        let explicit_clash = args.clash_node.is_some() || args.clash_config.is_some();
        match load_clash_nodes_from_source(args.clash_config.as_deref(), false) {
            Ok((Some(exe), _, doc)) => {
                let mut chosen = Vec::new();
                if let Some(selector) = args.clash_node.as_deref() {
                    let node = select_clash_node(&doc.nodes, selector)?;
                    chosen.push(node.clone());
                } else {
                    let verified_fps: Vec<String> = {
                        let store = a3_proxy::network_store::AccountNetworkStore::new(&data_dir);
                        store
                            .load()
                            .ok()
                            .map(|net| {
                                let mut ready: Vec<(&str, &str, u64)> = net
                                    .proxies
                                    .iter()
                                    .filter(|p| {
                                        p.source.starts_with("clash")
                                            && p.is_healthy_for_failover()
                                            && !net.is_public_proxy(p)
                                    })
                                    .filter_map(|p| {
                                        let fp = p.clash_fingerprint.as_deref()?;
                                        let exit = p.exit_ip().unwrap_or("");
                                        let lat = p.check.as_ref().map_or(5_000, |c| c.latency_ms);
                                        Some((fp, exit, lat))
                                    })
                                    .collect();
                                ready.sort_by_key(|(_, _, lat)| *lat);
                                let mut seen_exits: HashSet<String> = HashSet::new();
                                let mut fps = Vec::new();
                                for (fp, exit, _) in ready {
                                    if !exit.is_empty() && !seen_exits.insert(exit.to_string()) {
                                        continue;
                                    }
                                    fps.push(fp.to_string());
                                    if fps.len() >= 32 {
                                        break;
                                    }
                                }
                                fps
                            })
                            .unwrap_or_default()
                    };
                    if !verified_fps.is_empty() {
                        let by_fp: HashMap<&str, &a3_proxy::clash::ParsedClashNode> = doc
                            .nodes
                            .iter()
                            .filter(|n| n.supported)
                            .map(|n| (n.fingerprint.as_str(), n))
                            .collect();
                        for fp in &verified_fps {
                            if let Some(node) = by_fp.get(fp.as_str()) {
                                chosen.push((*node).clone());
                            }
                        }
                    }
                    if chosen.is_empty() {
                        for node in doc.nodes.iter().filter(|n| n.supported).take(32) {
                            chosen.push(node.clone());
                        }
                    }
                }
                if !chosen.is_empty() {
                    match mihomo_pool.spawn_ephemeral_pool_group(&exe, &chosen).await {
                        Ok(snap) => {
                            for binding in &snap.nodes {
                                let proxy_url = format!(
                                    "http://{}:{}@127.0.0.1:{}/",
                                    binding.username, binding.password, binding.port
                                );
                                if let Ok(spec) = ProxySpec::parse(Some(&proxy_url)) {
                                    proxies.push(spec);
                                }
                            }
                        }
                        Err(e) => {
                            mihomo_pool.stop_all();
                            if explicit_clash {
                                return Err(format!("failed to start ephemeral Mihomo pool: {e}"));
                            }
                        }
                    }
                } else if explicit_clash {
                    return Err("no supported Clash nodes available for scan-market-prices".into());
                }
            }
            Ok((None, _, _)) => {
                if explicit_clash {
                    return Err(
                        "cannot launch ephemeral Mihomo pool: Mihomo executable not found".into(),
                    );
                }
            }
            Err(e) => {
                if explicit_clash {
                    return Err(e);
                }
            }
        }
    }

    if proxies.is_empty() {
        if is_loopback {
            proxies.push(ProxySpec::Direct);
        } else {
            return Err(
                "no proxy available for live market price scan (fail-closed; configure --price-clash-config / Clash Verge or pass --proxy direct explicitly)"
                    .into(),
            );
        }
    }

    let mut scan_cfg = a3_market::MarketScanConfig::default();
    scan_cfg.origin = origin;
    scan_cfg.appid = app_id;
    scan_cfg.page_size = a3_market::DEFAULT_SCAN_PAGE_SIZE;
    scan_cfg.max_pages = args.max_pages;
    scan_cfg.page_gap_ms = args.page_gap_ms;
    scan_cfg.default_currency = currency_id;
    scan_cfg.timeout_ms = a3_market::DEFAULT_SCAN_TIMEOUT_MS;
    scan_cfg.proxy_cooldown_ms = if is_loopback {
        5_000
    } else {
        a3_market::DEFAULT_PROXY_429_COOLDOWN_MS
    };
    scan_cfg.cookie_header = cookie_header;

    let scan_res = a3_market::scan_app_market_with_proxies(&proxies, &scan_cfg).await;
    drop(scan_cfg);
    mihomo_pool.stop_all();
    let scan_report = scan_res.map_err(|e| format!("market scan failed: {e}"))?;

    let db_path = if app_id == A3_STEAM_APP_ID {
        market_prices_db_path(&data_dir, is_loopback)
    } else if is_loopback {
        data_dir.join(format!("loopback-market-prices-{app_id}.sqlite"))
    } else {
        data_dir.join(a3_market::market_prices_db_filename_for_app(app_id))
    };
    let items_parsed = scan_report.items.len();
    let target_currency_baselines_updated = {
        let mut target_keys: BTreeSet<&str> = BTreeSet::new();
        for item in &scan_report.items {
            if item.currency_id == currency_id {
                for k in &item.canonical_keys {
                    target_keys.insert(k.as_str());
                }
            }
        }
        target_keys.len()
    };

    // Never run synchronous SQLite write transactions on Tokio async worker threads.
    let db_path_bg = db_path.clone();
    let items_to_persist = scan_report.items;
    let persist_ts = now_ms();
    let update = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
        let _ = check_regular_db_file(&db_path_bg)?;
        a3_market::record_scan_samples(&db_path_bg, &items_to_persist, persist_ts, retention_ms)
            .map_err(|e| format!("failed to persist market scan samples: {e}"))
    })
    .await
    .map_err(|e| format!("market price persist task join error: {e}"))??;

    Ok(ScanMarketPricesReport {
        pages_scanned: scan_report.pages_scanned,
        items_parsed,
        baselines_updated: update.baselines_updated,
        target_currency_baselines_updated,
        samples_inserted: update.samples_inserted,
        currency_id,
        observed_currency_ids: scan_report.currency_ids_seen,
        throttled: scan_report.throttled,
        proxy_switches: scan_report.proxy_switches,
        db_path: db_path.to_string_lossy().to_string(),
        last_error: scan_report.last_error,
    })
}

fn is_valid_non_synthetic_market_hash_name(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty() && !trimmed.contains(':')
}

/// Idempotently persists an exported Steam asset from a sandboxed game worker into the account's
/// `ledger.sqlite` `market_listings` table so `market_batch` lists it on the next sweep.
pub fn enqueue_exported_asset(
    data_dir: &Path,
    req: &MarketEnqueueRequest,
) -> std::result::Result<MarketEnqueueResponse, String> {
    use a3_win::sqlite::{SqlValue, SqliteConnection};

    let data_dir = guard_data_dir(data_dir)?;
    let (canonical_profile, canonical_steam_id) =
        canonicalize_account_identity(&req.steam_id, Some(&req.steam_id))?;
    if req.app_id == 0 {
        return Err("invalid appId: must be > 0".into());
    }
    let asset_id = req.asset_id.trim();
    if asset_id.is_empty() || !asset_id.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid assetId: must be non-empty ASCII digits".into());
    }
    let hash_name = req.market_hash_name.trim();
    let target_price_minor = i64::try_from(req.target_price_minor)
        .map_err(|_| "invalid targetPriceMinor: exceeds i64::MAX".to_string())?;
    if target_price_minor < 0 {
        return Err("invalid targetPriceMinor: must be >= 0".into());
    }

    let key = format!("hub:{}:{}:{}", canonical_steam_id, req.app_id, asset_id);
    let ledger_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, false)?;
    if let Some(parent) = ledger_db.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to prepare account ledger dir: {e}"))?;
    }
    a3_ledger::initialize(&ledger_db)
        .map_err(|e| format!("failed to initialize account ledger: {e}"))?;
    let db = SqliteConnection::open_readwrite_existing(&ledger_db)
        .map_err(|e| format!("failed to open account ledger: {e}"))?;
    let tx = db
        .begin_immediate()
        .map_err(|e| format!("failed to begin immediate transaction: {e}"))?;

    let existing: Option<(String, String)> = if req.app_id == platform_ipc::APP_ID_A3 {
        let mut stmt = tx
            .prepare(
                "SELECT request_id, listing_status
                 FROM market_listings
                 WHERE request_id = ?1
                    OR (
                        profile = ?2
                        AND steam_item_id = ?3
                        AND request_id NOT LIKE 'hub:%'
                        AND request_id NOT LIKE 'app:%'
                    )
                 LIMIT 1",
            )
            .map_err(|e| format!("failed to prepare market_listings dedup query: {e}"))?;
        stmt.query_one_opt(
            &[
                SqlValue::Text(&key),
                SqlValue::Text(&canonical_profile),
                SqlValue::Text(asset_id),
            ],
            |row| Ok((row.get_string(0)?, row.get_string(1)?)),
        )
        .map_err(|e| format!("failed to query existing market_listings row: {e}"))?
    } else {
        let mut stmt = tx
            .prepare(
                "SELECT request_id, listing_status
                 FROM market_listings
                 WHERE request_id = ?1
                 LIMIT 1",
            )
            .map_err(|e| format!("failed to prepare market_listings dedup query: {e}"))?;
        stmt.query_one_opt(&[SqlValue::Text(&key)], |row| {
            Ok((row.get_string(0)?, row.get_string(1)?))
        })
        .map_err(|e| format!("failed to query existing market_listings row: {e}"))?
    };

    let query_queue_depth = |tx: &a3_win::sqlite::SqliteTx<'_>| -> std::result::Result<usize, String> {
        let mut stmt = tx
            .prepare(
                "SELECT COUNT(*)
                 FROM market_listings
                 WHERE profile = ?1
                   AND listing_status NOT IN ('verified_active', 'verified_sold', 'sold', 'archived', 'cancelled')",
            )
            .map_err(|e| format!("failed to prepare queue depth query: {e}"))?;
        let count = stmt
            .query_one_opt(&[SqlValue::Text(&canonical_profile)], |row| row.get_i64(0))
            .map_err(|e| format!("failed to query queue depth: {e}"))?
            .unwrap_or(0);
        Ok(usize::try_from(count.max(0)).unwrap_or(0))
    };

    if let Some((existing_key, mut existing_status)) = existing {
        // Atomically promote legacy stranded `exported_ready` rows to `inventory_ready`
        // on redelivery; never touch any other status (`inventory_ready`, `sellitem_unknown`,
        // `awaiting_confirmation`, `verified_active`, `sold`, etc.).
        if existing_status == "exported_ready" {
            let now = now_ms();
            tx.execute(
                "UPDATE market_listings
                 SET listing_status = 'inventory_ready', updated_at_ms = ?2
                 WHERE request_id = ?1 AND listing_status = 'exported_ready'",
                &[SqlValue::Text(&existing_key), SqlValue::Int(now)],
            )
            .map_err(|e| format!("failed to promote legacy exported_ready listing: {e}"))?;
            existing_status = "inventory_ready".to_string();
        }
        // Guarded undispatched CAS repair: if an undispatched row for `(profile, steam_item_id)`
        // still carries a NULL, empty, or synthetic (`:`) `market_hash_name` and the incoming
        // redelivery supplies a valid non-synthetic name, repair it atomically without touching
        // any dispatched, confirmed, or active row.
        if is_valid_non_synthetic_market_hash_name(hash_name) {
            let now = now_ms();
            tx.execute(
                "UPDATE market_listings
                 SET market_hash_name = ?2, updated_at_ms = ?3
                 WHERE request_id = ?1
                   AND profile = ?4
                   AND steam_item_id = ?5
                   AND steam_listing_id IS NULL
                   AND verified_on_mylistings = 0
                   AND confirmation_state IS NULL
                   AND listing_status IN ('inventory_ready', 'export_pending', 'awaiting_hold_release')
                   AND (
                       market_hash_name IS NULL
                       OR TRIM(market_hash_name) = ''
                       OR INSTR(market_hash_name, ':') > 0
                   )",
                &[
                    SqlValue::Text(&existing_key),
                    SqlValue::Text(hash_name),
                    SqlValue::Int(now),
                    SqlValue::Text(&canonical_profile),
                    SqlValue::Text(asset_id),
                ],
            )
            .map_err(|e| {
                format!("failed to repair synthetic market_hash_name on undispatched listing: {e}")
            })?;
        }
        let depth = query_queue_depth(&tx)?;
        tx.commit()
            .map_err(|e| format!("failed to commit market_listings dedup tx: {e}"))?;
        return Ok(MarketEnqueueResponse {
            ok: true,
            deduplicated: true,
            key: existing_key,
            state: existing_status,
            queue_depth: depth,
        });
    }

    let now = now_ms();
    let asset_kind = format!("app:{}", req.app_id);
    let currency_i64 = i64::from(req.currency);
    let hash_sql = if hash_name.is_empty() {
        SqlValue::Null
    } else {
        SqlValue::Text(hash_name)
    };
    tx.execute(
        "INSERT OR IGNORE INTO market_listings (
            request_id, profile, asset_kind, instance_id, export_status,
            grant_id, steam_item_id, market_hash_name, available_at_ms,
            steam_listing_id, currency, buyer_fen, seller_fen, fee_fen,
            listing_status, confirmation_state, verified_on_mylistings,
            last_error, created_at_ms, updated_at_ms
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            NULL, ?6, ?7, ?8,
            NULL, ?9, ?10, NULL, NULL,
            ?11, NULL, 0,
            NULL, ?12, ?13
         )",
        &[
            SqlValue::Text(&key),
            SqlValue::Text(&canonical_profile),
            SqlValue::Text(&asset_kind),
            SqlValue::Text(asset_id),
            SqlValue::Text("granted"),
            SqlValue::Text(asset_id),
            hash_sql,
            SqlValue::Int(now),
            SqlValue::Int(currency_i64),
            SqlValue::Int(target_price_minor),
            SqlValue::Text("inventory_ready"),
            SqlValue::Int(now),
            SqlValue::Int(now),
        ],
    )
    .map_err(|e| format!("failed to persist enqueued market listing: {e}"))?;

    let depth = query_queue_depth(&tx)?;
    tx.commit()
        .map_err(|e| format!("failed to commit enqueued market listing: {e}"))?;

    Ok(MarketEnqueueResponse {
        ok: true,
        deduplicated: false,
        key,
        state: "inventory_ready".into(),
        queue_depth: depth,
    })
}

/// Explicit session credential source for `run_market_sell`.
/// Enforces complete isolation between live Steam sessions and loopback synthetic fixtures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarketSessionSource {
    Live,
    Fixture {
        cookies_header: String,
        session_id: String,
        identity_secret: Option<String>,
    },
}

/// Resolves the explicit `MarketSessionSource` before reading any DPAPI credentials or CM brokers.
/// Loopback mode MUST supply a complete synthetic `(cookies_header, session_id)` fixture and
/// fails closed immediately if missing or if a real JWT cookie is detected.
pub fn resolve_market_session_source(
    args: &MarketSellArgs,
    loopback_mode: bool,
) -> std::result::Result<MarketSessionSource, String> {
    if loopback_mode {
        if args.loopback_community_origin.is_none() {
            return Err(
                "loopback mode requires explicit loopback_community_origin (fail-closed)".into(),
            );
        }
        let cookies_header = args
            .fixture_cookies_header
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                "loopback mode requires fixture_cookies_header (refusing DPAPI/live CM fallback)"
                    .to_string()
            })?
            .to_string();
        if contains_live_steam_jwt_cookie(&cookies_header) {
            return Err(
                "loopback mode refused live JWT steamLoginSecure cookie (fail-closed)".into(),
            );
        }
        let session_id = args
            .fixture_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                "loopback mode requires fixture_session_id (refusing DPAPI/live CM fallback)"
                    .to_string()
            })?
            .to_string();
        let identity_secret = args
            .fixture_identity_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok(MarketSessionSource::Fixture {
            cookies_header,
            session_id,
            identity_secret,
        })
    } else {
        if args.fixture_cookies_header.is_some()
            || args.fixture_session_id.is_some()
            || args.fixture_identity_secret.is_some()
            || args.fixture_ticket_hex.is_some()
            || args.loopback_api_base.is_some()
            || args.loopback_community_origin.is_some()
            || args.loopback_steam_api_origin.is_some()
        {
            return Err("live mode forbids loopback/fixture session parameters".into());
        }
        Ok(MarketSessionSource::Live)
    }
}

/// Validates that `asset_kind` maps to the currently supported Steam AppID (A3 = 5045040).
/// Multi-game `app:<other>` rows are rejected fail-closed before sell dispatch until
/// per-game inventory & sell routing is implemented.
pub(crate) fn resolve_supported_app_id_for_asset_kind(
    asset_kind: &str,
) -> std::result::Result<u32, String> {
    let trimmed = asset_kind.trim();
    if matches!(
        trimmed,
        "auto" | "equipment" | "bread" | "egg" | "catalyst" | "monster" | "consumable"
            | "steam_direct"
    ) {
        return Ok(A3_STEAM_APP_ID);
    }
    if let Some(raw_app) = trimmed.strip_prefix("app:") {
        let parsed: u32 = raw_app.parse().map_err(|_| {
            format!("invalid app asset_kind '{trimmed}': expected app:<numeric_app_id>")
        })?;
        if !a3_market::is_supported_market_app_id(parsed) {
            return Err(format!(
                "unsupported app_id={parsed} for ordinary market listing (supported: {:?})",
                a3_market::SUPPORTED_MARKET_APP_IDS
            ));
        }
        return Ok(parsed);
    }
    Err(format!(
        "unsupported asset_kind '{trimmed}' for ordinary market listing"
    ))
}

#[derive(Debug, Clone)]
struct SelectedSellAsset {
    asset: SteamCommunityAsset,
    app_id: u32,
    context_id: String,
    prior_listing_status: String,
    prior_grant_id: Option<String>,
    prior_available_at_ms: Option<i64>,
    prior_created_at_ms: Option<i64>,
    prior_asset_kind: String,
}

/// Selects the target marketable Steam asset for `run_market_sell`.
///
/// Enforces exact `(steam_id, app_id, context_id, steam_item_id)` + `market_hash_name` binding:
/// - Rejects non-A3 app IDs before sell dispatch.
/// - NEVER falls back to matching only by `market_hash_name` or `marketable.first()`.
fn select_marketable_asset_for_sell(
    ledger_db: &Path,
    canonical_profile: &str,
    canonical_steam_id: &str,
    inventory_steam_id: &str,
    fallback_asset_kind: &str,
    resume_request_id: Option<&str>,
    instance_id: Option<&str>,
    marketable: &[SteamCommunityAsset],
) -> std::result::Result<SelectedSellAsset, String> {
    if inventory_steam_id != canonical_steam_id {
        return Err(format!(
            "inventory steam_id mismatch: expected {canonical_steam_id}, got {inventory_steam_id}"
        ));
    }
    if let Some(rid) = resume_request_id {
        let existing_ledger = list_market_listings_readonly(ledger_db, Some(canonical_profile))
            .map_err(|e| format!("failed to read account ledger for resume_request_id={rid}: {e}"))?;
        let resume_rec = existing_ledger
            .iter()
            .find(|r| r.request_id == rid)
            .ok_or_else(|| "resume request_id not found in account ledger".to_string())?;
        if resume_rec.profile != canonical_profile {
            return Err(format!(
                "resume request_id={rid} profile mismatch (expected {canonical_profile})"
            ));
        }
        let app_id = resolve_supported_app_id_for_asset_kind(&resume_rec.asset_kind)?;
        let steam_item_id = resume_rec
            .steam_item_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!(
                    "resume request_id={rid} is missing exact steam_item_id (name-only fallback forbidden)"
                )
            })?;
        let expected_hash_opt = resume_rec
            .market_hash_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let chosen = marketable
            .iter()
            .find(|a| {
                a.assetid == steam_item_id
                    && expected_hash_opt.is_none_or(|expected_hash| a.hash == expected_hash)
            })
            .cloned()
            .ok_or_else(|| {
                format!(
                    "no matching marketable Steam asset found in inventory for resume request_id={rid} (expected asset_id={steam_item_id}, hash={:?}, app_id={app_id}, context_id=2)",
                    expected_hash_opt
                )
            })?;
        return Ok(SelectedSellAsset {
            asset: chosen,
            app_id,
            context_id: "2".into(),
            prior_listing_status: resume_rec.listing_status.clone(),
            prior_grant_id: resume_rec.grant_id.clone(),
            prior_available_at_ms: resume_rec.available_at_ms,
            prior_created_at_ms: Some(resume_rec.created_at_ms),
            prior_asset_kind: resume_rec.asset_kind.clone(),
        });
    }

    let app_id = resolve_supported_app_id_for_asset_kind(fallback_asset_kind)?;
    let inst = instance_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            "direct Steam listing requires explicit exact asset_id (instance_id); blind first-item fallback is forbidden".to_string()
        })?;
    let chosen = marketable
        .iter()
        .find(|a| a.assetid == inst)
        .cloned()
        .ok_or_else(|| {
            format!(
                "no matching marketable Steam asset found in inventory for exact asset_id={inst} (app_id={app_id}, context_id=2)"
            )
        })?;
    Ok(SelectedSellAsset {
        asset: chosen,
        app_id,
        context_id: "2".into(),
        prior_listing_status: "sellitem_aborted".into(),
        prior_grant_id: None,
        prior_available_at_ms: None,
        prior_created_at_ms: None,
        prior_asset_kind: fallback_asset_kind.to_string(),
    })
}

/// Steam-only market sell flow (decoupled from in-process game backend).
/// Handles `skip_export = true` (direct Steam inventory listing) and `resume_request_id`
/// (listing an already-exported/enqueued Steam asset), preserving write-ahead ledger intents,
/// currency floor enforcement, 2FA confirmation, and `sellitem_readback` reconciliation.
/// Fresh in-process game-server exports are rejected fail-closed (owned by sandboxed game workers).
/// Returns true when a Steam `/market/sellitem` rejection message is a known transient
/// maintenance/rate-limit error rather than a permanent item/account restriction.
pub(crate) fn is_transient_sellitem_rejection(message: &str) -> bool {
    let low = message.trim().to_ascii_lowercase();
    [
        "temporarily disabled",
        "try again later",
        "problem listing",
        "refresh the page",
        "too many requests",
        "rate limit",
        "timed out",
        "temporarily unavailable",
        "error communicating",
    ]
    .iter()
    .any(|needle| low.contains(needle))
}

/// Checks if an unresolved market write intent collides with a specific target listing/asset
/// (rather than bricking every unrelated asset on the same account).
fn intent_conflicts_with_target(
    intent: &a3_ledger::WriteIntentRecord,
    request_id: Option<&str>,
    asset_id: Option<&str>,
    instance_id: Option<&str>,
    listing_id: Option<&str>,
) -> bool {
    let subj = intent.subject_id.trim();
    let req = intent.request_id.trim();
    let matches_any = |opt: Option<&str>| {
        opt.map(str::trim)
            .filter(|s| !s.is_empty())
            .is_some_and(|v| subj == v || req == v || req.ends_with(&format!(":{v}")))
    };
    matches_any(request_id)
        || matches_any(asset_id)
        || matches_any(instance_id)
        || matches_any(listing_id)
}

pub async fn run_market_sell(
    args: MarketSellArgs,
) -> std::result::Result<MarketSellReport, String> {
    if is_cancelled(&args.stop_rx) {
        return Err("CANCELLED_BY_SHUTDOWN: halted before market sell".into());
    }
    let data_dir = guard_data_dir(&args.data_dir)?;
    let (canonical_profile, canonical_steam_id) =
        canonicalize_account_identity(&args.profile, args.steam_id.as_deref())?;
    let loopback_mode =
        args.loopback_community_origin.is_some() || args.loopback_api_base.is_some();
    let mode = if loopback_mode {
        "loopback".to_string()
    } else if args.dry_run {
        "live-dry-run".to_string()
    } else {
        "live-write".to_string()
    };

    if !args.skip_export && args.resume_request_id.is_none() {
        return Err(
            "in-process game-server export is decoupled to game workers; use skip_export=true or resume an enqueued asset"
                .into(),
        );
    }
    if !args.dry_run && !loopback_mode && (!args.enable_live_session || !args.enable_live_market) {
        return Err(
            "live market listing requires enable_live_session=true and enable_live_market=true"
                .into(),
        );
    }
    // Resolve Live vs Fixture session boundary BEFORE touching pool credentials or CM brokers.
    let session_source = resolve_market_session_source(&args, loopback_mode)?;
    if !loopback_mode {
        ensure_steam_id_not_disabled_in_pool(&data_dir, &canonical_steam_id)?;
    }
    let ledger_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, loopback_mode)?;
    let acct_dir = ledger_db
        .parent()
        .ok_or_else(|| "invalid account ledger parent directory".to_string())?;
    std::fs::create_dir_all(acct_dir)
        .map_err(|e| format!("failed to prepare account directory: {e}"))?;
    let _market_lock = acquire_exclusive_lock_file(acct_dir, "market.lock")?;

    if let Some(block) = check_existing_account_block(&data_dir, &canonical_profile, loopback_mode)?
    {
        return Err(format!(
            "account {} is blocked ({}): {}",
            canonical_profile,
            block.reason_code,
            sanitize_public_error(&block.message)
        ));
    }
    // Per-subject unresolved-intent guard: only block THIS target item if it has an unresolved
    // market write intent (instead of bricking unrelated listings/assets on the same account).
    if !args.dry_run {
        let unresolved =
            list_unresolved_market_write_intents_readonly(&ledger_db, &canonical_profile)
                .map_err(|e| format!("failed to inspect unresolved market intents (fail-closed): {e}"))?;
        if !unresolved.is_empty() {
            let resume_rid = args
                .resume_request_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let target_inst = args
                .instance_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let target_row = resume_rid.and_then(|rid| {
                a3_ledger::list_market_listings_readonly(&ledger_db, Some(&canonical_profile))
                    .ok()
                    .and_then(|rows| rows.into_iter().find(|r| r.request_id == rid))
            });
            let conflict = if resume_rid.is_some() || target_inst.is_some() {
                unresolved.iter().find(|u| {
                    intent_conflicts_with_target(
                        u,
                        resume_rid,
                        target_row.as_ref().and_then(|r| r.steam_item_id.as_deref()),
                        target_inst.or_else(|| target_row.as_ref().map(|r| r.instance_id.as_str())),
                        target_row.as_ref().and_then(|r| r.steam_listing_id.as_deref()),
                    )
                })
            } else {
                unresolved.first()
            };
            if let Some(first) = conflict {
                return Err(format!(
                    "UNRESOLVED_MARKET_WRITE_INTENT: account {} has {} unresolved market intent(s) matching target (first: op={}, subject={}, req={})",
                    canonical_profile,
                    unresolved.len(),
                    first.op_kind,
                    first.subject_id,
                    first.request_id
                ));
            }
        }
    }

    let mut report = MarketSellReport {
        ok: false,
        profile: canonical_profile.clone(),
        mode,
        dry_run: args.dry_run,
        proxy_route: None,
        clash_node_label: None,
        readiness: None,
        export_request_id: args.resume_request_id.clone(),
        export_grant_id: None,
        export_status: Some("steam_only".into()),
        export_available_at: None,
        steam_asset_id: None,
        market_hash_name: None,
        currency: None,
        quoted_lowest_buyer_fen: None,
        target_buyer_fen: None,
        seller_receive_fen: None,
        total_fee_fen: None,
        steam_listing_id: None,
        requires_confirmation: false,
        confirmation_approved: false,
        verified_on_mylistings: false,
        steps: Vec::new(),
        logout_status: None,
        error: None,
    };

    let mihomo_pool = ManagedMihomoPool::new(data_dir.clone());
    let mut clash_group_id: Option<String> = None;
    let mut _resident_group_lease = None;

    let proxy = if let Some(raw_proxy) = args.proxy.as_deref().map(str::trim).filter(|s| !s.is_empty())
    {
        ProxySpec::parse(Some(raw_proxy)).map_err(|e| format!("invalid proxy: {e}"))?
    } else if loopback_mode {
        ProxySpec::Direct
    } else {
        match resolve_account_proxy_binding(&data_dir, &canonical_steam_id) {
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => {
                return Err(format!("proxy blocked/invalid: {reason}"));
            }
            AccountProxyBindingResolution::Direct => ProxySpec::Direct,
            AccountProxyBindingResolution::ManualProxy(spec) => spec,
            AccountProxyBindingResolution::ClashSelector(sel) => {
                let (spec, gid, lease) = resolve_market_clash_proxy_or_spawn(
                    &data_dir,
                    &sel,
                    args.clash_config.as_deref(),
                    args.allow_insecure_tls,
                    &mihomo_pool,
                    "market sell",
                )
                .await?;
                clash_group_id = gid;
                _resident_group_lease = lease;
                report.clash_node_label = Some(sel);
                spec
            }
            AccountProxyBindingResolution::Unbound => {
                return Err("account has no bound proxy".into());
            }
        }
    };
    report.proxy_route = Some(proxy.redacted_label());

    let inner_res: std::result::Result<(), String> = async {
        let (session_kind, cookies_header, session_id, resolved_identity_secret) =
            match &session_source {
                MarketSessionSource::Fixture {
                    cookies_header,
                    session_id,
                    identity_secret,
                } => (
                    CommunitySessionKind::Fixture,
                    cookies_header.clone(),
                    session_id.clone(),
                    identity_secret.clone(),
                ),
                MarketSessionSource::Live => {
                    let cred = load_credential_from_pool(&data_dir, &canonical_steam_id)?;
                    let wc = acquire_market_web_cookies(
                        &data_dir,
                        &canonical_steam_id,
                        &cred,
                        &proxy,
                        args.steamkit_exe.as_deref(),
                        args.stop_rx.as_ref(),
                        &format!("market sell ({canonical_profile})"),
                    )
                    .await?;
                    (
                        CommunitySessionKind::Live,
                        wc.cookies_header.clone(),
                        wc.session_id.clone(),
                        cred.identity_secret.clone(),
                    )
                }
            };

        let mut gate = args
            .shared_gate
            .clone()
            .unwrap_or_else(SteamRequestGate::default);
        if let Some(rx) = args.stop_rx.clone() {
            gate = gate.with_stop_rx(rx);
        }
        let comm_origin = if session_kind == CommunitySessionKind::Fixture {
            args.loopback_community_origin.as_deref()
        } else {
            None
        };
        let steam_api_origin = if session_kind == CommunitySessionKind::Fixture {
            args.loopback_steam_api_origin.as_deref()
        } else {
            None
        };

        let target_app_id: u32 = if let Some(rid) = args.resume_request_id.as_deref() {
            let existing_ledger = list_market_listings_readonly(&ledger_db, Some(&canonical_profile))
                .map_err(|e| format!("failed to read account ledger for resume_request_id={rid}: {e}"))?;
            let resume_rec = existing_ledger
                .iter()
                .find(|r| r.request_id == rid)
                .ok_or_else(|| "resume request_id not found in account ledger".to_string())?;
            resolve_supported_app_id_for_asset_kind(&resume_rec.asset_kind)?
        } else {
            resolve_supported_app_id_for_asset_kind(&args.asset_kind)?
        };

        let fresh_wallet = a3_market::read_wallet_profile_for_app_with_session(
            session_kind,
            target_app_id,
            &canonical_steam_id,
            &cookies_header,
            &proxy,
            &gate,
            comm_origin,
        )
        .await
        .map_err(|e| format!("read_wallet_profile failed: {e}"))?;
        // Use preflight wallet validation before inventory inspection: accounts with 0 items
        // for the target AppID in Steam inventory omit it from `g_rgAppContextData`,
        // which would otherwise block inventory reconciliation with `MARKET_FEE_UNVERIFIED`.
        let preflight_wallet = verify_wallet_for_preflight(&fresh_wallet)
            .map_err(|e| format!("wallet verification failed: {e}"))?;
        let currency = preflight_wallet.currency;
        report.currency = Some(currency);
        if !args.dry_run {
            let _ = upsert_account_wallet_cache(
                &ledger_db,
                &AccountWalletCacheRecord {
                    profile: canonical_profile.clone(),
                    steam_id: canonical_steam_id.clone(),
                    currency,
                    market_minimum: Some(preflight_wallet.market_minimum),
                    currency_increment: Some(preflight_wallet.currency_increment),
                    balance_minor: fresh_wallet.balance_minor,
                    delayed_balance_minor: fresh_wallet.delayed_balance_minor,
                    updated_at_ms: now_ms(),
                },
            );
        }

        let inv = a3_market::read_inventory_for_app_with_session(
            session_kind,
            target_app_id,
            &canonical_steam_id,
            &cookies_header,
            &proxy,
            &gate,
            comm_origin,
        )
        .await
        .map_err(|e| format!("read_inventory failed: {e}"))?;
        let inv_steam_id = inv.steam_id.clone();
        let inv_complete = inv.complete;
        let all_inv_asset_ids: HashSet<String> =
            inv.assets.iter().map(|a| a.assetid.clone()).collect();
        let marketable: Vec<SteamCommunityAsset> = inv
            .assets
            .into_iter()
            .filter(|a| a.marketable)
            .collect();

        let selected = match select_marketable_asset_for_sell(
            &ledger_db,
            &canonical_profile,
            &canonical_steam_id,
            &inv_steam_id,
            &args.asset_kind,
            args.resume_request_id.as_deref(),
            args.instance_id.as_deref(),
            &marketable,
        ) {
            Ok(sel) => sel,
            Err(select_err) => {
                // When resuming a persisted listing whose exact `steam_item_id` is confirmed
                // absent from a complete Steam inventory read (neither marketable nor trade-held),
                // reconcile against live `mylistings` / `myhistory` (and archive >=24h absent
                // stale rows as `unresolved_expired`) instead of failing forever on every sweep.
                if let Some(rid) = args.resume_request_id.as_deref() {
                    if !args.dry_run && inv_complete {
                        if let Ok(existing_rows) =
                            list_market_listings_readonly(&ledger_db, Some(&canonical_profile))
                        {
                            if let Some(mut rec) =
                                existing_rows.into_iter().find(|r| r.request_id == rid)
                            {
                                let missing_item_id = rec
                                    .steam_item_id
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string);
                                if let Some(item_id) = missing_item_id.filter(|id| {
                                    !all_inv_asset_ids.contains(id.as_str())
                                }) {
                                    if let Ok(listings_snap) = read_listings_with_session(
                                        session_kind,
                                        &canonical_steam_id,
                                        &cookies_header,
                                        &proxy,
                                        &gate,
                                        comm_origin,
                                    )
                                    .await
                                    {
                                        if let Some(found) =
                                            listings_snap.listings.iter().find(|row| {
                                                row.appid == i64::from(target_app_id)
                                                    && row.contextid == "2"
                                                    && row.assetid.trim() == item_id.as_str()
                                            })
                                        {
                                            let ts = now_ms();
                                            rec.steam_listing_id =
                                                Some(found.listing_id.clone());
                                            if !found.hash.trim().is_empty() {
                                                rec.market_hash_name = Some(found.hash.clone());
                                            }
                                            rec.updated_at_ms = ts;
                                            if found.state == "listed" {
                                                rec.listing_status = "verified_active".into();
                                                rec.confirmation_state = Some("approved".into());
                                                rec.verified_on_mylistings = true;
                                                rec.last_error = None;
                                                let _ = upsert_market_listing(&ledger_db, &rec);
                                                report.steam_asset_id = Some(item_id);
                                                report.market_hash_name =
                                                    rec.market_hash_name.clone();
                                                report.steam_listing_id =
                                                    Some(found.listing_id.clone());
                                                report.verified_on_mylistings = true;
                                                report.ok = true;
                                                return Ok(());
                                            } else if matches!(
                                                found.state.as_str(),
                                                "confirmation" | "held"
                                            ) {
                                                rec.listing_status =
                                                    "awaiting_confirmation".into();
                                                rec.confirmation_state = Some("pending".into());
                                                rec.verified_on_mylistings = false;
                                                rec.last_error = None;
                                                let _ = upsert_market_listing(&ledger_db, &rec);
                                                return Err(format!(
                                                    "resumed asset {item_id} already on mylistings ({}); reconciled to awaiting_confirmation",
                                                    found.state
                                                ));
                                            }
                                        } else if listings_snap.complete {
                                            if let Ok(sales_page) =
                                                read_recent_market_sales_page_with_session(
                                                    session_kind,
                                                    &canonical_steam_id,
                                                    &cookies_header,
                                                    &proxy,
                                                    &gate,
                                                    comm_origin,
                                                )
                                                .await
                                            {
                                                if let Some(sale) = sales_page
                                                    .sales
                                                    .iter()
                                                    .find(|s| {
                                                        s.appid == i64::from(target_app_id)
                                                            && s.asset_id.trim() == item_id.as_str()
                                                    })
                                                {
                                                    let ts = now_ms();
                                                    let sale_rec = market_sale_record(
                                                        &canonical_profile,
                                                        sale,
                                                        ts,
                                                    );
                                                    let _ = record_incidental_market_sales(
                                                        &ledger_db,
                                                        &[sale_rec],
                                                        ts,
                                                    );
                                                    rec.steam_listing_id =
                                                        Some(sale.listing_id.clone());
                                                    if !sale.hash.trim().is_empty() {
                                                        rec.market_hash_name =
                                                            Some(sale.hash.clone());
                                                    }
                                                    rec.seller_fen = Some(sale.seller_fen);
                                                    rec.buyer_fen = sale.buyer_fen;
                                                    rec.fee_fen = sale.fee_fen;
                                                    rec.listing_status = "verified_sold".into();
                                                    rec.confirmation_state =
                                                        Some("approved".into());
                                                    rec.verified_on_mylistings = false;
                                                    rec.last_error = None;
                                                    rec.updated_at_ms = ts;
                                                    let _ =
                                                        upsert_market_listing(&ledger_db, &rec);
                                                    report.steam_asset_id = Some(item_id);
                                                    report.market_hash_name =
                                                        rec.market_hash_name.clone();
                                                    report.steam_listing_id =
                                                        Some(sale.listing_id.clone());
                                                    report.verified_on_mylistings = false;
                                                    report.ok = true;
                                                    return Ok(());
                                                }
                                                let ts = now_ms();
                                                const RESUME_ABSENT_EXPIRE_MS: i64 =
                                                    24 * 3600 * 1000;
                                                if rec.created_at_ms > 0
                                                    && ts.saturating_sub(rec.created_at_ms)
                                                        >= RESUME_ABSENT_EXPIRE_MS
                                                {
                                                    rec.listing_status =
                                                        "unresolved_expired".into();
                                                    rec.verified_on_mylistings = false;
                                                    rec.last_error = Some(
                                                        "resumable listing absent from complete inventory, mylistings, and recent myhistory for >=24h; archived as unresolved_expired"
                                                            .into(),
                                                    );
                                                    rec.updated_at_ms = ts;
                                                    let _ =
                                                        upsert_market_listing(&ledger_db, &rec);
                                                    report.steam_asset_id = Some(item_id);
                                                    report.market_hash_name =
                                                        rec.market_hash_name.clone();
                                                    report.ok = true;
                                                    return Ok(());
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                return Err(select_err);
            }
        };
        let asset = selected.asset;
        report.steam_asset_id = Some(asset.assetid.clone());
        report.market_hash_name = Some(asset.hash.clone());

        // Asset is confirmed present in target AppID Steam inventory; now enforce strict
        // per-AppID publisher fee verification before pricing or submitting `sellitem`.
        let verified_wallet = if fresh_wallet.app_publisher_rate_verified {
            verify_wallet_for_listing(&fresh_wallet)
                .map_err(|e| format!("wallet verification failed: {e}"))?
        } else {
            let rechecked = a3_market::read_wallet_profile_for_app_with_session(
                session_kind,
                selected.app_id,
                &canonical_steam_id,
                &cookies_header,
                &proxy,
                &gate,
                comm_origin,
            )
            .await
            .map_err(|e| format!("recheck read_wallet_profile failed: {e}"))?;
            let verified = verify_wallet_for_listing(&rechecked)
                .map_err(|e| format!("wallet verification failed: {e}"))?;
            if !args.dry_run {
                let _ = upsert_account_wallet_cache(
                    &ledger_db,
                    &AccountWalletCacheRecord {
                        profile: canonical_profile.clone(),
                        steam_id: canonical_steam_id.clone(),
                        currency: verified.currency,
                        market_minimum: Some(verified.market_minimum),
                        currency_increment: Some(verified.currency_increment),
                        balance_minor: rechecked.balance_minor,
                        delayed_balance_minor: rechecked.delayed_balance_minor,
                        updated_at_ms: now_ms(),
                    },
                );
            }
            verified
        };

        let effective_min_buyer_minor = a3_market::resolve_effective_min_buyer_minor(
            &verified_wallet,
            &args.currency_min_floors,
            Some(args.min_buyer_minor),
            args.expected_currency,
            args.require_explicit_currency_floor,
        )
        .map_err(|e| format!("currency floor rejected: {e}"))?;

        let book = a3_market::read_order_book_for_app_with_session(
            session_kind,
            selected.app_id,
            &canonical_steam_id,
            &asset.hash,
            currency,
            &cookies_header,
            &proxy,
            &gate,
            comm_origin,
        )
        .await
        .map_err(|e| format!("read_order_book failed: {e}"))?;
        report.quoted_lowest_buyer_fen = book.sell_fen;

        let rule = ListingPricingRule {
            underprice_price: format_minor_units(args.undercut_minor),
            buy_mode_enabled: args.buy_mode_enabled,
            buy_mode_threshold_percent: args.buy_mode_threshold_percent,
            buy_mode_min_buy_count: args.buy_mode_min_buy_count,
            min_buyer_price: if currency == 23 {
                format_minor_units(effective_min_buyer_minor)
            } else {
                "0".into()
            },
            ..ListingPricingRule::default()
        };
        let target_buyer = if book.sell_fen.is_some() {
            let dec = compute_target_buyer_fen(&book, &rule, &verified_wallet, None, now_ms())
                .map_err(|e| format!("pricing computation failed: {e}"))?;
            dec.buyer_fen.max(effective_min_buyer_minor)
        } else if let Some(fb) = args.fallback_buyer_minor {
            fb.max(effective_min_buyer_minor)
        } else {
            let (overview_median, overview_lowest) = match a3_market::read_price_overview_for_app_with_session(
                session_kind,
                selected.app_id,
                &canonical_steam_id,
                currency,
                &asset.hash,
                &cookies_header,
                &proxy,
                &gate,
                comm_origin,
            )
            .await
            {
                Ok(po) => (po.median_price_minor, po.lowest_price_minor),
                Err(
                    err @ (a3_market::CommunityError::Throttled { .. }
                    | a3_market::CommunityError::GateThrottled { .. }
                    | a3_market::CommunityError::GateTimeout { .. }
                    | a3_market::CommunityError::Cancelled(_)),
                ) => {
                    return Err(format!("read_price_overview throttled/cancelled: {err}"));
                }
                Err(_) => (None, None),
            };
            let local_baseline = lookup_local_baseline_for_hash_in_currency(
                &data_dir,
                selected.app_id,
                comm_origin.is_some(),
                &asset.hash,
                currency,
                now_ms(),
            );
            if let Some(premium_buyer) = compute_no_sell_offers_buyer_minor(
                overview_median,
                overview_lowest,
                local_baseline,
                book.buy_fen,
                verified_wallet.currency_increment,
                effective_min_buyer_minor,
            ) {
                report.steps.push(format!(
                    "no_sell_offers_premium_10pct(overview_median={overview_median:?},overview_lowest={overview_lowest:?},local={local_baseline:?},buy={:?},target={premium_buyer})",
                    book.buy_fen
                ));
                premium_buyer
            } else {
                return Err(
                    "order book has no sell offers and no priceoverview/local baseline fallback"
                        .into(),
                );
            }
        };
        let quote = fee_quote(target_buyer, &verified_wallet)
            .map_err(|e| format!("fee_quote failed: {e}"))?;
        // B-P1-4: Steam's discrete fee rounding can yield `quote.buyer_fen < target_buyer`.
        // Enforce effective floor AFTER `fee_quote` and BEFORE creating any write intent.
        if quote.buyer_fen < effective_min_buyer_minor {
            return Err(format!(
                "post-fee-quote buyer price {} is below effective floor {} for currency {}",
                quote.buyer_fen, effective_min_buyer_minor, currency
            ));
        }
        let total_fee = quote.steam_fee_fen + quote.publisher_fee_fen;
        report.target_buyer_fen = Some(quote.buyer_fen);
        report.seller_receive_fen = Some(quote.seller_fen);
        report.total_fee_fen = Some(total_fee);

        if args.dry_run {
            report.ok = true;
            report.steps.push("dry_run_ready".into());
            return Ok(());
        }

        let req_id = args
            .resume_request_id
            .clone()
            .unwrap_or_else(|| format!("sell:{}:{}", canonical_steam_id, asset.assetid));
        let dispatched_at_ms = now_ms();
        let attempt_request_id = format!(
            "sell_attempt:{}:{}:{}:{}",
            req_id,
            asset.assetid,
            dispatched_at_ms,
            Uuid::new_v4().simple()
        );
        let intent_payload = json!({
            "listingRequestId": req_id,
            "steamId": canonical_steam_id,
            "appId": selected.app_id,
            "contextId": selected.context_id,
            "assetId": asset.assetid,
            "marketHashName": asset.hash,
            "sellerReceiveFen": quote.seller_fen,
            "buyerFen": quote.buyer_fen,
            "currency": currency,
        });
        let mut ledger_rec = MarketListingLedgerRecord {
            request_id: req_id.clone(),
            profile: canonical_profile.clone(),
            asset_kind: selected.prior_asset_kind,
            instance_id: asset.assetid.clone(),
            export_status: "granted".into(),
            grant_id: selected.prior_grant_id,
            steam_item_id: Some(asset.assetid.clone()),
            market_hash_name: Some(asset.hash.clone()),
            available_at_ms: selected.prior_available_at_ms.or(Some(dispatched_at_ms)),
            steam_listing_id: None,
            currency: Some(currency),
            buyer_fen: Some(quote.buyer_fen),
            seller_fen: Some(quote.seller_fen),
            fee_fen: Some(total_fee),
            listing_status: "sellitem_dispatched".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: selected.prior_created_at_ms.unwrap_or(dispatched_at_ms),
            updated_at_ms: dispatched_at_ms,
        };
        let attempt_req = MarketSellAttemptRequest {
            profile: canonical_profile.clone(),
            listing_request_id: req_id.clone(),
            attempt_request_id: attempt_request_id.clone(),
            asset_id: asset.assetid.clone(),
            payload_hash: payload_hash(&intent_payload),
            listing: ledger_rec.clone(),
            now_ms: dispatched_at_ms,
        };
        match begin_market_sell_attempt(&ledger_db, &attempt_req)
            .map_err(|e| format!("begin_market_sell_attempt failed: {e}"))?
        {
            WriteIntentDecision::New => {}
            WriteIntentDecision::AlreadyCommitted(_) => {
                report.ok = true;
                report.steps.push("already_committed".into());
                return Ok(());
            }
            WriteIntentDecision::InFlightUnknown(_) => {
                return Err(format!(
                    "sell intent for asset {} ({req_id}) already in_flight (fail-closed)",
                    asset.assetid
                ));
            }
        }

        let mut expected = ExpectedListingOrder {
            app_id: selected.app_id,
            steam_id: canonical_steam_id.clone(),
            asset_id: asset.assetid.clone(),
            hash: asset.hash.clone(),
            amount: 1,
            seller_fen: quote.seller_fen,
            steam_fee_fen: quote.steam_fee_fen,
            publisher_fee_fen: quote.publisher_fee_fen,
            currency,
            listing_id: None,
        };

        let sell_out = match submit_sell_item_for_app_with_session(
            session_kind,
            selected.app_id,
            &selected.context_id,
            &canonical_steam_id,
            &session_id,
            &asset.assetid,
            quote.seller_fen,
            &cookies_header,
            &proxy,
            &gate,
            comm_origin,
        )
        .await
        {
            Ok(out) => out,
            Err(e) => {
                let clean = sanitize_public_error(&e.to_string());
                ledger_rec.listing_status = selected.prior_listing_status;
                ledger_rec.last_error = Some(clean.clone());
                ledger_rec.updated_at_ms = now_ms();
                abort_market_sell_attempt(
                    &ledger_db,
                    &canonical_profile,
                    &attempt_request_id,
                    &ledger_rec,
                    None,
                    &json!({"error": clean}),
                    ledger_rec.updated_at_ms,
                )
                .map_err(|abort_err| {
                    format!(
                        "submit_sell_item failed ({e}) AND abort_market_sell_attempt failed: {abort_err}"
                    )
                })?;
                return Err(format!("submit_sell_item failed: {e}"));
            }
        };

        let (mut listing_id_opt, requires_confirmation) = match sell_out {
            SellItemOutcome::Accepted {
                listing_id,
                requires_confirmation,
                ..
            } => {
                let ts = now_ms();
                ledger_rec.steam_listing_id = listing_id.clone();
                ledger_rec.confirmation_state = if requires_confirmation {
                    Some("pending".into())
                } else {
                    None
                };
                ledger_rec.listing_status = if requires_confirmation {
                    "awaiting_confirmation".into()
                } else {
                    "listed_pending_verify".into()
                };
                ledger_rec.last_error = None;
                ledger_rec.updated_at_ms = ts;
                commit_market_sell_attempt(
                    &ledger_db,
                    &canonical_profile,
                    &attempt_request_id,
                    &ledger_rec,
                    200,
                    &json!({
                        "listingId": listing_id,
                        "requiresConfirmation": requires_confirmation
                    }),
                    ts,
                )
                .map_err(|e| format!("commit_market_sell_attempt failed: {e}"))?;
                report.requires_confirmation = requires_confirmation;
                (listing_id, requires_confirmation)
            }
            SellItemOutcome::Rejected { message } => {
                let ts = now_ms();
                // Transient Steam Community Market maintenance/rate-limit rejections stay resumable
                // in `inventory_ready` (rotated behind fresh rows via `last_error`); permanent
                // item/account restrictions transition to terminal `sellitem_rejected`.
                ledger_rec.listing_status = if is_transient_sellitem_rejection(&message) {
                    "inventory_ready".into()
                } else {
                    "sellitem_rejected".into()
                };
                ledger_rec.last_error = Some(message.clone());
                ledger_rec.updated_at_ms = ts;
                abort_market_sell_attempt(
                    &ledger_db,
                    &canonical_profile,
                    &attempt_request_id,
                    &ledger_rec,
                    Some(400),
                    &json!({"rejected": message}),
                    ts,
                )
                .map_err(|e| {
                    format!("Steam rejected sellitem ({message}) AND abort persistence failed: {e}")
                })?;
                return Err(format!("Steam rejected sellitem: {message}"));
            }
            SellItemOutcome::Unknown { reason } => {
                let ts = now_ms();
                ledger_rec.listing_status = "sellitem_unknown".into();
                ledger_rec.last_error = Some(reason.clone());
                ledger_rec.updated_at_ms = ts;
                upsert_market_listing(&ledger_db, &ledger_rec)
                    .map_err(|e| format!("failed to persist sellitem_unknown: {e}"))?;
                let observed = crate::sellitem_readback::observe_unknown_sell(
                    &expected,
                    dispatched_at_ms,
                    &cookies_header,
                    &proxy,
                    &gate,
                    comm_origin,
                )
                .await;
                match observed {
                    crate::sellitem_readback::ReadbackObservation::Active { listing_id: id } => {
                        let ts_done = now_ms();
                        ledger_rec.steam_listing_id = Some(id.clone());
                        ledger_rec.listing_status = "verified_active".into();
                        ledger_rec.confirmation_state = Some("approved".into());
                        ledger_rec.verified_on_mylistings = true;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts_done;
                        commit_market_sell_attempt_with_sale(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_request_id,
                            &ledger_rec,
                            None,
                            200,
                            &json!({"listingId": id, "reconciled": true, "observedStatus": "verified_active"}),
                            ts_done,
                        )
                        .map_err(|e| format!("commit_market_sell_attempt (readback active) failed: {e}"))?;
                        report.steam_listing_id = Some(id);
                        report.verified_on_mylistings = true;
                        report.ok = true;
                        return Ok(());
                    }
                    crate::sellitem_readback::ReadbackObservation::Sold {
                        listing_id: id,
                        sale,
                    } => {
                        let ts_done = now_ms();
                        let sale_rec = market_sale_record(&canonical_profile, &sale, ts_done);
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
                        ledger_rec.updated_at_ms = ts_done;
                        commit_market_sell_attempt_with_sale(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_request_id,
                            &ledger_rec,
                            Some(&sale_rec),
                            200,
                            &json!({"listingId": id, "reconciled": true, "observedStatus": "verified_sold", "purchaseId": sale.purchase_id}),
                            ts_done,
                        )
                        .map_err(|e| format!("commit_market_sell_attempt (readback sold) failed: {e}"))?;
                        report.steam_listing_id = Some(id);
                        report.verified_on_mylistings = false;
                        report.ok = true;
                        return Ok(());
                    }
                    crate::sellitem_readback::ReadbackObservation::AwaitingConfirmation {
                        listing_id: id,
                    } => {
                        let ts_done = now_ms();
                        ledger_rec.steam_listing_id = Some(id.clone());
                        ledger_rec.listing_status = "awaiting_confirmation".into();
                        ledger_rec.confirmation_state = Some("pending".into());
                        ledger_rec.verified_on_mylistings = false;
                        ledger_rec.last_error = None;
                        ledger_rec.updated_at_ms = ts_done;
                        commit_market_sell_attempt_with_sale(
                            &ledger_db,
                            &canonical_profile,
                            &attempt_request_id,
                            &ledger_rec,
                            None,
                            200,
                            &json!({"listingId": id, "reconciled": true, "requiresConfirmation": true, "observedStatus": "awaiting_confirmation"}),
                            ts_done,
                        )
                        .map_err(|e| format!("commit_market_sell_attempt (confirmation readback) failed: {e}"))?;
                        report.requires_confirmation = true;
                        (Some(id), true)
                    }
                    crate::sellitem_readback::ReadbackObservation::Unknown => {
                        return Err(format!(
                            "submit_sell_item unknown (kept in_flight): {reason}"
                        ));
                    }
                }
            }
        };

        expected.listing_id = listing_id_opt.clone();

        let mut confirmation_unknown = false;
        if requires_confirmation && args.auto_confirm_2fa {
            if let (Some(secret), Some(lid)) =
                (resolved_identity_secret.as_deref(), listing_id_opt.as_deref())
            {
                let offset = query_steam_time_offset(
                    &canonical_steam_id,
                    &proxy,
                    &gate,
                    steam_api_origin,
                )
                .await
                .unwrap_or(0);
                let t_now = chrono::Utc::now().timestamp() + offset;
                let confs = fetch_mobile_confirmations_with_session(
                    session_kind,
                    &canonical_steam_id,
                    secret,
                    t_now,
                    &cookies_header,
                    &proxy,
                    &gate,
                    comm_origin,
                )
                .await
                .map_err(|e| format!("fetch_mobile_confirmations failed: {e}"))?;

                let conf_ts = now_ms();
                let conf_attempt_id = format!(
                    "confirm_attempt:{}:{}:{}",
                    req_id,
                    lid,
                    Uuid::new_v4().simple()
                );
                let conf_hash = payload_hash(&json!({
                    "profile": canonical_profile,
                    "listingRequestId": req_id,
                    "steamListingId": lid,
                }));
                match begin_market_confirmation_attempt(
                    &ledger_db,
                    &canonical_profile,
                    &req_id,
                    lid,
                    &conf_attempt_id,
                    &conf_hash,
                    conf_ts,
                )
                .map_err(|e| format!("begin_market_confirmation_attempt failed: {e}"))?
                {
                    WriteIntentDecision::New => {
                        match approve_mobile_confirmation_with_session(
                            session_kind,
                            &canonical_steam_id,
                            secret,
                            t_now,
                            &confs,
                            lid,
                            &cookies_header,
                            &proxy,
                            &gate,
                            comm_origin,
                        )
                        .await
                        {
                            Ok(ApproveConfirmationOutcome::Accepted) => {
                                report.confirmation_approved = true;
                                ledger_rec.confirmation_state = Some("approved".into());
                                ledger_rec.updated_at_ms = now_ms();
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &canonical_profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::Accepted,
                                    &json!({"outcome": "accepted"}),
                                    ledger_rec.updated_at_ms,
                                )
                                .map_err(|e| {
                                    format!("finish_market_confirmation_attempt (accepted) failed: {e}")
                                })?;
                            }
                            Ok(ApproveConfirmationOutcome::Unknown { reason }) => {
                                confirmation_unknown = true;
                                ledger_rec.confirmation_state = Some("unknown".into());
                                ledger_rec.last_error = Some(sanitize_public_error(&format!(
                                    "2fa confirmation unknown (read-only verification required): {reason}"
                                )));
                                ledger_rec.updated_at_ms = now_ms();
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &canonical_profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::Unknown,
                                    &json!({"outcome": "unknown", "reason": sanitize_public_error(&reason)}),
                                    ledger_rec.updated_at_ms,
                                )
                                .map_err(|e| {
                                    format!("finish_market_confirmation_attempt (unknown) failed: {e}")
                                })?;
                            }
                            Err(e) => {
                                let clean = sanitize_public_error(&e.to_string());
                                ledger_rec.confirmation_state = Some("pending".into());
                                ledger_rec.last_error = Some(clean.clone());
                                ledger_rec.updated_at_ms = now_ms();
                                finish_market_confirmation_attempt(
                                    &ledger_db,
                                    &canonical_profile,
                                    &conf_attempt_id,
                                    &ledger_rec,
                                    MarketConfirmAttemptOutcome::RejectedBeforeDispatch,
                                    &json!({"outcome": "pre_dispatch_error", "error": clean}),
                                    ledger_rec.updated_at_ms,
                                )
                                .map_err(|fe| {
                                    format!("finish_market_confirmation_attempt (abort) failed: {fe}")
                                })?;
                            }
                        }
                    }
                    WriteIntentDecision::AlreadyCommitted(_) => {
                        report.confirmation_approved = true;
                    }
                    WriteIntentDecision::InFlightUnknown(_) => {
                        confirmation_unknown = true;
                    }
                }
            }
        }

        if let Ok(listings) = read_listings_with_session(
            session_kind,
            &canonical_steam_id,
            &cookies_header,
            &proxy,
            &gate,
            comm_origin,
        )
        .await
        {
            let after = dispatched_at_ms.saturating_sub(60_000);
            if let crate::sellitem_readback::ListingAdoptionDecision::Matched(matched) =
                crate::sellitem_readback::adopt_unique_listing_from_snapshot(
                    &listings, &expected, after, false,
                )
            {
                listing_id_opt = Some(matched.listing_id.clone());
                expected.listing_id = listing_id_opt.clone();
                report.verified_on_mylistings = matched.state == "listed";
            }
        }
        report.steam_listing_id = listing_id_opt.clone();

        ledger_rec.steam_listing_id = listing_id_opt.clone();
        ledger_rec.verified_on_mylistings = report.verified_on_mylistings;
        ledger_rec.confirmation_state = if report.verified_on_mylistings || report.confirmation_approved {
            Some("approved".into())
        } else if confirmation_unknown {
            Some("unknown".into())
        } else if requires_confirmation {
            Some("pending".into())
        } else {
            None
        };
        ledger_rec.listing_status = if report.verified_on_mylistings {
            "verified_active".into()
        } else if requires_confirmation && !report.confirmation_approved {
            "awaiting_confirmation".into()
        } else {
            "listed_pending_verify".into()
        };
        ledger_rec.updated_at_ms = now_ms();
        if report.verified_on_mylistings {
            if let Some(ref lid) = listing_id_opt {
                a3_ledger::settle_market_confirmation_readback(
                    &ledger_db,
                    &canonical_profile,
                    &ledger_rec,
                    lid,
                    true,
                    &json!({"reconciledVia": "post_sell_mylistings_listed"}),
                    ledger_rec.updated_at_ms,
                )
                .map_err(|e| format!("failed to persist final verified_active listing state: {e}"))?;
            } else {
                upsert_market_listing(&ledger_db, &ledger_rec)
                    .map_err(|e| format!("failed to persist final market listing state: {e}"))?;
            }
        } else {
            upsert_market_listing(&ledger_db, &ledger_rec)
                .map_err(|e| format!("failed to persist final market listing state: {e}"))?;
        }
        report.ok = true;
        Ok(())
    }
    .await;

    if let Some(gid) = clash_group_id {
        mihomo_pool.stop_group(&gid);
    }

    if let Err(err) = inner_res {
        report.error = Some(sanitize_public_error(&err));
        report.ok = false;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_minor_units_handles_positive_zero_and_negative() {
        assert_eq!(format_minor_units(0), "0.00");
        assert_eq!(format_minor_units(5), "0.05");
        assert_eq!(format_minor_units(1234), "12.34");
        assert_eq!(format_minor_units(-42), "-0.42");
    }

    #[test]
    fn stale_unresolved_export_requires_24h_and_no_fingerprint() {
        let now = 2_000_000_000_000i64;
        let old = now - 25 * 3_600_000;
        let recent = now - 5 * 3_600_000;
        assert!(should_archive_stale_unresolved_export(
            "unresolved",
            &json!({}),
            old,
            now
        ));
        assert!(!should_archive_stale_unresolved_export(
            "unresolved",
            &json!({"fingerprint": "abc"}),
            old,
            now
        ));
        assert!(!should_archive_stale_unresolved_export(
            "unresolved",
            &json!({}),
            recent,
            now
        ));
        assert!(!should_archive_stale_unresolved_export(
            "granting",
            &json!({}),
            old,
            now
        ));
    }

    #[test]
    fn enqueue_exported_asset_is_idempotent_and_discovered_by_market_batch() {
        let root = std::env::temp_dir().join(format!("pm_enqueue_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000123";
        let profile = format!("m-{steam_id}");
        let accounts_payload = json!({
            "schema": "a3-accounts-v1",
            "accounts": {
                steam_id: {
                    "profile": profile,
                    "steamId": steam_id,
                    "account": "enqueue_tester",
                    "source": "unit-test",
                    "importedAtMs": 1_700_000_000_000i64,
                    "disabled": false
                }
            }
        });
        let encrypted = a3_win::dpapi::dpapi_protect_json(&accounts_payload).unwrap();
        let envelope = json!({
            "format": "a3-dpapi-v1",
            "schema": "a3-accounts-v1",
            "encrypted": encrypted,
        });
        std::fs::write(
            root.join("accounts.dpapi.json"),
            serde_json::to_vec_pretty(&envelope).unwrap(),
        )
        .unwrap();

        let req = MarketEnqueueRequest {
            worker_id: "worker-a3-1".into(),
            steam_id: steam_id.into(),
            app_id: platform_ipc::APP_ID_A3,
            asset_id: "987654321".into(),
            market_hash_name: "Experience Bread (King)".into(),
            target_price_minor: 55,
            currency: 1,
        };
        let first = enqueue_exported_asset(&root, &req).unwrap();
        assert!(first.ok);
        assert!(!first.deduplicated);
        assert_eq!(first.key, "hub:76561198000000123:5045040:987654321");
        assert_eq!(first.state, "inventory_ready");
        assert_eq!(first.queue_depth, 1);

        // Must be discovered by market_batch readiness discovery.
        let (ready, _, _, _, _, _) =
            crate::market_batch::discover_ready_resumable_listings(&root, now_ms() + 1_000, false, None)
                .unwrap();
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].request_id, first.key);
        assert_eq!(ready[0].listing_status, "inventory_ready");

        let second = enqueue_exported_asset(&root, &req).unwrap();
        assert!(second.ok);
        assert!(second.deduplicated);
        assert_eq!(second.key, first.key);
        assert_eq!(second.state, "inventory_ready");
        assert_eq!(second.queue_depth, 1);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn enqueue_exported_asset_never_clobbers_existing_sellitem_unknown_or_verified_active() {
        let root = std::env::temp_dir().join(format!("pm_enqueue_noclbr_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000124";
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id)).unwrap();
        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();

        let now = now_ms();
        // 1. Existing `sellitem_unknown` row (hub-prefixed key)
        let unk_key = format!("hub:{steam_id}:{}:111222", platform_ipc::APP_ID_A3);
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: unk_key.clone(),
                profile: profile.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "111222".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("111222".into()),
                market_hash_name: Some("Bread A".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: Some(80),
                seller_fen: None,
                fee_fen: None,
                listing_status: "sellitem_unknown".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: Some("timeout".into()),
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();

        // 2. Existing legacy (non-hub) `verified_active` row for A3
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "legacy-req-999".into(),
                profile: profile.clone(),
                asset_kind: "consumable".into(),
                instance_id: "333444".into(),
                export_status: "granted".into(),
                grant_id: Some("g1".into()),
                steam_item_id: Some("333444".into()),
                market_hash_name: Some("Bread B".into()),
                available_at_ms: Some(now),
                steam_listing_id: Some("listing-999".into()),
                currency: Some(1),
                buyer_fen: Some(90),
                seller_fen: Some(78),
                fee_fen: Some(12),
                listing_status: "verified_active".into(),
                confirmation_state: Some("approved".into()),
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();

        let retry_unk = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "111222".into(),
                market_hash_name: "Bread A".into(),
                target_price_minor: 55,
                currency: 1,
            },
        )
        .unwrap();
        assert!(retry_unk.deduplicated);
        assert_eq!(retry_unk.key, unk_key);
        assert_eq!(retry_unk.state, "sellitem_unknown");

        let retry_active = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "333444".into(),
                market_hash_name: "Bread B".into(),
                target_price_minor: 55,
                currency: 1,
            },
        )
        .unwrap();
        assert!(retry_active.deduplicated);
        assert_eq!(retry_active.key, "legacy-req-999");
        assert_eq!(retry_active.state, "verified_active");

        let rows = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        let active_row = rows.iter().find(|r| r.request_id == "legacy-req-999").unwrap();
        assert_eq!(active_row.listing_status, "verified_active");
        assert!(active_row.verified_on_mylistings);
        assert_eq!(active_row.buyer_fen, Some(90));
        let unk_row = rows.iter().find(|r| r.request_id == unk_key).unwrap();
        assert_eq!(unk_row.listing_status, "sellitem_unknown");
        assert_eq!(unk_row.buyer_fen, Some(80));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn enqueue_exported_asset_repairs_synthetic_hash_only_when_undispatched() {
        let root = std::env::temp_dir().join(format!("pm_enqueue_repair_hash_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000129";
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id)).unwrap();
        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        let now = now_ms();

        let mk_row = |req_id: &str,
                      asset: &str,
                      hash: Option<&str>,
                      status: &str,
                      lid: Option<&str>,
                      conf: Option<&str>,
                      verified: bool| MarketListingLedgerRecord {
            request_id: req_id.into(),
            profile: profile.clone(),
            asset_kind: "app:5045040".into(),
            instance_id: asset.into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some(asset.into()),
            market_hash_name: hash.map(String::from),
            available_at_ms: Some(now),
            steam_listing_id: lid.map(String::from),
            currency: Some(23),
            buyer_fen: Some(150),
            seller_fen: None,
            fee_fen: None,
            listing_status: status.into(),
            confirmation_state: conf.map(String::from),
            verified_on_mylistings: verified,
            last_error: None,
            created_at_ms: now,
            updated_at_ms: now,
        };

        let undispatched_key = format!("hub:{steam_id}:{}:10001", platform_ipc::APP_ID_A3);
        let active_key = format!("hub:{steam_id}:{}:10002", platform_ipc::APP_ID_A3);
        let unknown_key = format!("hub:{steam_id}:{}:10003", platform_ipc::APP_ID_A3);

        upsert_market_listing(
            &ledger_db,
            &mk_row(
                &undispatched_key,
                "10001",
                Some("monster:inst-1"),
                "inventory_ready",
                None,
                None,
                false,
            ),
        )
        .unwrap();
        upsert_market_listing(
            &ledger_db,
            &mk_row(
                &active_key,
                "10002",
                Some("monster:inst-active"),
                "verified_active",
                Some("777002"),
                Some("approved"),
                true,
            ),
        )
        .unwrap();
        upsert_market_listing(
            &ledger_db,
            &mk_row(
                &unknown_key,
                "10003",
                Some("monster:inst-unk"),
                "sellitem_unknown",
                None,
                None,
                false,
            ),
        )
        .unwrap();

        // Incoming synthetic hash must NOT overwrite the undispatched row.
        let r_syn = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "10001".into(),
                market_hash_name: "monster:inst-other".into(),
                target_price_minor: 150,
                currency: 23,
            },
        )
        .unwrap();
        assert!(r_syn.deduplicated);
        let rows = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        assert_eq!(
            rows.iter()
                .find(|r| r.request_id == undispatched_key)
                .unwrap()
                .market_hash_name
                .as_deref(),
            Some("monster:inst-1")
        );

        // Incoming valid non-synthetic hash repairs undispatched row to "Superior Noxrea".
        let r_fix = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "10001".into(),
                market_hash_name: "Superior Noxrea".into(),
                target_price_minor: 150,
                currency: 23,
            },
        )
        .unwrap();
        assert!(r_fix.deduplicated);
        assert_eq!(r_fix.state, "inventory_ready");

        // Dispatched/active rows MUST stay completely untouched.
        let r_act = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "10002".into(),
                market_hash_name: "Superior Noxrea".into(),
                target_price_minor: 150,
                currency: 23,
            },
        )
        .unwrap();
        assert!(r_act.deduplicated);
        let r_unk = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "10003".into(),
                market_hash_name: "Superior Noxrea".into(),
                target_price_minor: 150,
                currency: 23,
            },
        )
        .unwrap();
        assert!(r_unk.deduplicated);

        let after_rows = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        assert_eq!(
            after_rows
                .iter()
                .find(|r| r.request_id == undispatched_key)
                .unwrap()
                .market_hash_name
                .as_deref(),
            Some("Superior Noxrea")
        );
        assert_eq!(
            after_rows
                .iter()
                .find(|r| r.request_id == active_key)
                .unwrap()
                .market_hash_name
                .as_deref(),
            Some("monster:inst-active")
        );
        assert_eq!(
            after_rows
                .iter()
                .find(|r| r.request_id == unknown_key)
                .unwrap()
                .market_hash_name
                .as_deref(),
            Some("monster:inst-unk")
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn enqueue_exported_asset_isolates_same_asset_id_across_distinct_app_ids() {
        let root = std::env::temp_dir().join(format!("pm_enqueue_apps_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000125";

        let r1 = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "777888999".into(),
                market_hash_name: "A3 Item".into(),
                target_price_minor: 50,
                currency: 1,
            },
        )
        .unwrap();
        assert!(!r1.deduplicated);
        assert_eq!(r1.key, "hub:76561198000000125:5045040:777888999");

        let r2 = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-tbh-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_TBH,
                asset_id: "777888999".into(),
                market_hash_name: "TBH Item".into(),
                target_price_minor: 60,
                currency: 1,
            },
        )
        .unwrap();
        assert!(!r2.deduplicated);
        assert_eq!(r2.key, "hub:76561198000000125:3678970:777888999");
        assert_eq!(r2.queue_depth, 2);

        // Retrying app 1 must still deduplicate cleanly against app 1 (not app 2)
        let r1_dup = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "777888999".into(),
                market_hash_name: "A3 Item".into(),
                target_price_minor: 50,
                currency: 1,
            },
        )
        .unwrap();
        assert!(r1_dup.deduplicated);
        assert_eq!(r1_dup.key, r1.key);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn enqueue_exported_asset_promotes_exported_ready_and_ignores_app_prefix_collisions() {
        let root = std::env::temp_dir().join(format!("pm_enqueue_promote_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000126";
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id)).unwrap();
        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        let now = now_ms();

        // 1. Legacy stranded `exported_ready` row for A3 -> must be promoted to `inventory_ready`
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "legacy-stranded-001".into(),
                profile: profile.clone(),
                asset_kind: "consumable".into(),
                instance_id: "555666".into(),
                export_status: "granted".into(),
                grant_id: Some("g-stranded".into()),
                steam_item_id: Some("555666".into()),
                market_hash_name: Some("Bread Stranded".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: Some(70),
                seller_fen: None,
                fee_fen: None,
                listing_status: "exported_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();

        // 2. Old multi-app `app:` row with same asset_id as a new A3 item -> must NOT collide
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "app:3678970:888999".into(),
                profile: profile.clone(),
                asset_kind: "app:3678970".into(),
                instance_id: "888999".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("888999".into()),
                market_hash_name: Some("Other App Item".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: Some(99),
                seller_fen: None,
                fee_fen: None,
                listing_status: "verified_active".into(),
                confirmation_state: None,
                verified_on_mylistings: true,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();

        let promoted = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "555666".into(),
                market_hash_name: "Bread Stranded".into(),
                target_price_minor: 70,
                currency: 1,
            },
        )
        .unwrap();
        assert!(promoted.deduplicated);
        assert_eq!(promoted.key, "legacy-stranded-001");
        assert_eq!(promoted.state, "inventory_ready");

        let rows = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        let promoted_row = rows
            .iter()
            .find(|r| r.request_id == "legacy-stranded-001")
            .unwrap();
        assert_eq!(promoted_row.listing_status, "inventory_ready");

        // Enqueuing A3 with asset_id 888999 must NOT collide with `app:3678970:888999`
        let fresh_a3 = enqueue_exported_asset(
            &root,
            &MarketEnqueueRequest {
                worker_id: "worker-a3-1".into(),
                steam_id: steam_id.into(),
                app_id: platform_ipc::APP_ID_A3,
                asset_id: "888999".into(),
                market_hash_name: "A3 Item 888999".into(),
                target_price_minor: 50,
                currency: 1,
            },
        )
        .unwrap();
        assert!(!fresh_a3.deduplicated);
        assert_eq!(
            fresh_a3.key,
            format!("hub:{steam_id}:{}:888999", platform_ipc::APP_ID_A3)
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn resume_request_id_asset_selection_fails_closed_without_first_fallback() {
        let root = std::env::temp_dir().join(format!("pm_resume_fc_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000127";
        let (profile, _) = canonicalize_account_identity(steam_id, Some(steam_id)).unwrap();
        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();

        let marketable = vec![
            SteamCommunityAsset {
                assetid: "10001".into(),
                classid: "c1".into(),
                instanceid: "i1".into(),
                amount: "1".into(),
                name: "Wrong First Item".into(),
                hash: "Wrong First Item".into(),
                tradable: true,
                marketable: true,
            },
            SteamCommunityAsset {
                assetid: "20002".into(),
                classid: "c2".into(),
                instanceid: "i2".into(),
                amount: "1".into(),
                name: "Target Item".into(),
                hash: "Target Item".into(),
                tradable: true,
                marketable: true,
            },
        ];

        // 1. Unreadable/corrupt ledger must fail closed (never fall back to marketable.first())
        std::fs::write(&ledger_db, b"not a valid sqlite database").unwrap();
        let err = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-any"),
            None,
            &marketable,
        )
        .unwrap_err();
        assert!(err.contains("failed to read account ledger"), "unexpected err: {err}");

        // Recreate valid ledger
        let _ = std::fs::remove_file(&ledger_db);
        a3_ledger::initialize(&ledger_db).unwrap();
        let now = now_ms();

        // 2. Unknown resume_request_id not in ledger must fail closed
        let err = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-missing"),
            None,
            &marketable,
        )
        .unwrap_err();
        assert!(
            err.contains("resume request_id not found in account ledger"),
            "unexpected err: {err}"
        );

        // 3. Resume row with missing steam_item_id MUST fail closed even if market_hash_name matches!
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-name-only".into(),
                profile: profile.clone(),
                asset_kind: "consumable".into(),
                instance_id: "99999".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("   ".into()),
                market_hash_name: Some("Target Item".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();
        let err = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-name-only"),
            None,
            &marketable,
        )
        .unwrap_err();
        assert!(err.contains("missing exact steam_item_id"), "unexpected err: {err}");

        // 4. Resume row whose steam_item_id is absent from inventory must fail closed (never pick 10001)
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-absent-asset".into(),
                profile: profile.clone(),
                asset_kind: "consumable".into(),
                instance_id: "99999".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("99999".into()),
                market_hash_name: Some("Wrong First Item".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();
        let err = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-absent-asset"),
            None,
            &marketable,
        )
        .unwrap_err();
        assert!(
            err.contains("no matching marketable Steam asset"),
            "unexpected err: {err}"
        );

        // 4b. Non-A3 app_id row MUST be rejected before sell dispatch!
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-non-a3".into(),
                profile: profile.clone(),
                asset_kind: "app:730".into(),
                instance_id: "20002".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("20002".into()),
                market_hash_name: Some("Target Item".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();
        let err = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-non-a3"),
            None,
            &marketable,
        )
        .unwrap_err();
        assert!(err.contains("unsupported app_id=730"), "unexpected err: {err}");

        // 4c. Matching steam_item_id with MISMATCHED market_hash_name MUST fail closed!
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-wrong-hash".into(),
                profile: profile.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "20002".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("20002".into()),
                market_hash_name: Some("Different Item Name".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();
        assert!(select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-wrong-hash"),
            None,
            &marketable,
        )
        .is_err());

        // 4d. Mismatched inventory steam_id MUST fail closed!
        assert!(select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            "76561198000000999",
            "egg",
            Some("req-match-id"),
            None,
            &marketable,
        )
        .is_err());

        // 5. Resume row with exact matching steam_item_id + market_hash_name + A3 app_id succeeds
        upsert_market_listing(
            &ledger_db,
            &MarketListingLedgerRecord {
                request_id: "req-match-id".into(),
                profile: profile.clone(),
                asset_kind: "app:5045040".into(),
                instance_id: "20002".into(),
                export_status: "granted".into(),
                grant_id: None,
                steam_item_id: Some("20002".into()),
                market_hash_name: Some("Target Item".into()),
                available_at_ms: Some(now),
                steam_listing_id: None,
                currency: Some(1),
                buyer_fen: None,
                seller_fen: None,
                fee_fen: None,
                listing_status: "inventory_ready".into(),
                confirmation_state: None,
                verified_on_mylistings: false,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
        )
        .unwrap();
        let picked = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "egg",
            Some("req-match-id"),
            None,
            &marketable,
        )
        .unwrap();
        assert_eq!(picked.asset.assetid, "20002");
        assert_eq!(picked.app_id, A3_STEAM_APP_ID);
        assert_eq!(picked.context_id, "2");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn run_market_sell_loopback_rejects_missing_fixture_without_reading_pool_credentials() {
        let root = std::env::temp_dir().join(format!("pm_lb_nofix_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000211";
        let args = MarketSellArgs {
            data_dir: root.clone(),
            profile: format!("m-{steam_id}"),
            enable_live_session: false,
            enable_live_market: false,
            dry_run: true,
            skip_export: true,
            resume_request_id: None,
            asset_kind: "egg".into(),
            instance_id: Some("20002".into()),
            undercut_minor: 0,
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_minor: 5,
            currency_min_floors: BTreeMap::new(),
            expected_currency: None,
            require_explicit_currency_floor: false,
            fallback_buyer_minor: Some(10),
            auto_confirm_2fa: false,
            export_poll_timeout_secs: 30,
            steam_id: Some(steam_id.into()),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base: Some("http://127.0.0.1:18080".into()),
            loopback_community_origin: Some("http://127.0.0.1:18081".into()),
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: None,
            fixture_session_id: None,
            fixture_identity_secret: None,
            fast_poll_for_test: true,
            stop_rx: None,
            shared_gate: None,
        };
        let err = run_market_sell(args).await.unwrap_err();
        assert!(
            err.contains("fixture_cookies_header"),
            "missing fixture cookies must fail closed before credential load: {err}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn run_market_sell_rejects_post_fee_quote_buyer_fen_below_floor_before_write_intent() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let root = std::env::temp_dir().join(format!("pm_floor_round_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000222";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&root, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let sell_hits = Arc::new(AtomicUsize::new(0));
        let sell_hits_srv = Arc::clone(&sell_hits);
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
                let sell_hits_req = Arc::clone(&sell_hits_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (ct, body) = if path.contains(&format!("/profiles/{sid}/inventory/")) {
                        let html = format!(
                            r#"<html><script>var g_steamID = "{sid}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                        );
                        ("text/html", html)
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"30001","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        // Lowest sell is 22; with floor=22, 5% + 10% fees & increment=1,
                        // fee_quote(22) rounds down to buyer_fen=21 < 22!
                        (
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":22,"amtMaxBuyOrder":18,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        sell_hits_req.fetch_add(1, Ordering::SeqCst);
                        ("application/json", r#"{"success":true}"#.into())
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

        let args = MarketSellArgs {
            data_dir: root.clone(),
            profile: profile.clone(),
            enable_live_session: false,
            enable_live_market: false,
            dry_run: false,
            skip_export: true,
            resume_request_id: None,
            asset_kind: "egg".into(),
            instance_id: Some("30001".into()),
            undercut_minor: 0,
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_minor: 22,
            currency_min_floors: BTreeMap::from([(23, 22)]),
            expected_currency: Some(23),
            require_explicit_currency_floor: true,
            fallback_buyer_minor: None,
            auto_confirm_2fa: false,
            export_poll_timeout_secs: 30,
            steam_id: Some(steam_id.into()),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base: None,
            loopback_community_origin: Some(origin),
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: Some(format!(
                "sessionid=sid22; steamLoginSecure={steam_id}%7C%7Cfixtok"
            )),
            fixture_session_id: Some("sid22".into()),
            fixture_identity_secret: None,
            fast_poll_for_test: true,
            stop_rx: None,
            shared_gate: Some(SteamRequestGate::new(0, 0, 0, 5_000)),
        };

        let rep = run_market_sell(args).await.unwrap();
        srv.abort();
        assert!(!rep.ok, "quote.buyer_fen=21 < floor=22 MUST be rejected: {rep:?}");
        assert!(
            rep.error
                .as_deref()
                .unwrap_or("")
                .contains("below effective floor"),
            "unexpected error: {:?}",
            rep.error
        );
        assert_eq!(sell_hits.load(Ordering::SeqCst), 0, "must never dispatch sellitem");
        assert!(
            a3_ledger::list_in_flight_intents(&ledger_db, &profile)
                .unwrap()
                .is_empty(),
            "must never create any write_intent when post-fee quote is below floor"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn persist_sales_page_to_ledger_never_fabricates_30d_when_truncated() {
        let root = std::env::temp_dir().join(format!("pm_sales_trunc_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000233";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&root, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let now = 1_770_000_000_000i64;
        let oldest = now - 3_600_000;
        let truncated_page = SteamMarketSalesPage {
            sales: vec![a3_market::SteamMarketSoldRecord {
                steam_id: steam_id.into(),
                appid: i64::from(A3_STEAM_APP_ID),
                purchase_id: "p-9".into(),
                listing_id: "L-9".into(),
                asset_id: "A-9".into(),
                hash: "Mythic Egg".into(),
                amount: 1,
                currency: 23,
                seller_fen: 80,
                fee_fen: Some(12),
                buyer_fen: Some(92),
                sold_at_ms: oldest,
                funds_held: false,
            }],
            incomplete_seller_sales: Vec::new(),
            raw_events_seen: 100,
            total_count: Some(500),
            reached_history_end: false,
            truncated: true,
            oldest_observed_event_ms: Some(oldest),
            newest_observed_event_ms: Some(oldest),
            source: "legacy_myhistory".into(),
        };

        let written =
            persist_sales_page_to_ledger(&ledger_db, &profile, steam_id, &truncated_page, now)
                .unwrap();
        assert_eq!(written, 1);
        let sync = a3_ledger::get_market_sales_sync_readonly(&ledger_db, &profile)
            .unwrap()
            .unwrap();
        assert!(!sync.complete, "truncated history MUST NOT be marked complete=true");
        assert_eq!(
            sync.covered_from_ms,
            Some(oldest),
            "truncated history MUST report observed oldest timestamp, NOT fabricated 30d"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn shared_web_cookie_provider_short_circuits_steamkit_probe_and_fails_closed_on_managed_error(
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct MockSharedProvider {
            managed_ok_sid: String,
            managed_err_sid: String,
            calls: Arc<AtomicUsize>,
        }

        impl SharedWebCookieProvider for MockSharedProvider {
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
                        let pair = format_steam_web_cookie_pair(&sid, "shared_broker_tok_abc")?;
                        Ok(Some(pair))
                    } else if sid == err_sid {
                        Err("broker CM session unavailable (accessToken=\"leak_secret_999\")".into())
                    } else {
                        Ok(None)
                    }
                })
            }
        }

        let root = std::env::temp_dir().join(format!("pm_shared_wc_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let orch = crate::daemon::PoolOrchestrator::new(root.clone());
        let calls = Arc::new(AtomicUsize::new(0));
        let ok_sid = "76561198000000301";
        let err_sid = "76561198000000302";
        let unmanaged_sid = "76561198000000303";

        orch.set_shared_web_cookie_provider(Some(Arc::new(MockSharedProvider {
            managed_ok_sid: ok_sid.into(),
            managed_err_sid: err_sid.into(),
            calls: Arc::clone(&calls),
        })));

        let fake_probe = root.join("definitely-missing-steamkit-probe.exe");
        let make_cred = |sid: &str| LoadedSteamCredential {
            steam_id: sid.into(),
            account: format!("acct_{sid}"),
            password: None,
            refresh_token: Some("rtok".into()),
            identity_secret: None,
            endpoint: None,
        };

        // 1. Managed account succeeds directly via SharedWebCookieProvider without touching SteamKitProbe.
        let wc = acquire_market_web_cookies(
            &root,
            ok_sid,
            &make_cred(ok_sid),
            &ProxySpec::Direct,
            Some(&fake_probe),
            None,
            "test-managed-ok",
        )
        .await
        .expect("managed account must short-circuit SteamKitProbe");
        assert!(wc
            .cookies_header
            .starts_with(&format!("steamLoginSecure={ok_sid}%7C%7Cshared_broker_tok_abc; sessionid=")));
        assert_eq!(wc.steam_login_secure, format!("{ok_sid}%7C%7Cshared_broker_tok_abc"));
        assert!(!wc.session_id.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // 2. Managed account error MUST fail closed (no duplicate SteamKitProbe fallback) and sanitize secrets.
        let err = acquire_market_web_cookies(
            &root,
            err_sid,
            &make_cred(err_sid),
            &ProxySpec::Direct,
            Some(&fake_probe),
            None,
            "test-managed-err",
        )
        .await
        .expect_err("managed error must surface without falling back to SteamKitProbe");
        assert!(
            err.contains("shared SteamBroker web cookies failed"),
            "expected shared broker failure, got: {err}"
        );
        assert!(
            !err.contains("leak_secret_999"),
            "managed error must be sanitized: {err}"
        );
        assert!(
            !err.contains("SteamKitProbe"),
            "managed error must never fall back to SteamKitProbe: {err}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // 3. Unmanaged account returning Ok(None) falls through to standalone SteamKitProbe resolution.
        let unmanaged_err = acquire_market_web_cookies(
            &root,
            unmanaged_sid,
            &make_cred(unmanaged_sid),
            &ProxySpec::Direct,
            Some(&fake_probe),
            None,
            "test-unmanaged-fallback",
        )
        .await
        .expect_err("missing fake probe exe must fail in standalone fallback");
        assert!(
            !unmanaged_err.contains("shared SteamBroker web cookies failed"),
            "Ok(None) must fall through to standalone path, got: {unmanaged_err}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Dropping orchestrator cleans up registry entry
        drop(orch);
        assert!(current_shared_web_cookie_provider(&root).is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn loopback_fixture_market_sell_never_invokes_shared_live_web_cookie_provider() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        struct MustNotBeCalledProvider {
            calls: Arc<AtomicUsize>,
        }

        impl SharedWebCookieProvider for MustNotBeCalledProvider {
            fn fetch_web_cookie_for_account<'a>(
                &'a self,
                _steam_id: &'a str,
                _account: &'a str,
            ) -> SharedWebCookieFuture<'a> {
                let calls = Arc::clone(&self.calls);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err("BUG: loopback fixture mode called live SharedWebCookieProvider".into())
                })
            }
        }

        let root = std::env::temp_dir().join(format!("pm_loopback_no_shared_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000309";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&root, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let _provider_guard = install_shared_web_cookie_provider(
            &root,
            Arc::new(MustNotBeCalledProvider {
                calls: Arc::clone(&calls),
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let sid_owned = steam_id.to_string();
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
                        .unwrap_or("");
                    let (ct, body) = if path.contains(&format!("/profiles/{sid}/inventory/")) {
                        let html = format!(
                            r#"<html><script>var g_steamID = "{sid}"; var g_rgWalletInfo = {{"wallet_currency":23,"wallet_fee":1,"wallet_fee_minimum":1,"wallet_fee_percent":"0.05","wallet_publisher_fee_percent_default":"0.10","wallet_market_minimum":1,"wallet_currency_increment":1,"wallet_trade_max_balance":1400000,"wallet_fee_base":0,"wallet_balance":"1000"}}; var g_rgAppContextData = {{"5045040":{{"appid":5045040,"market_pubfee_rate":"0.10"}}}};</script></html>"#
                        );
                        ("text/html", html)
                    } else if path.contains(&format!("/inventory/{sid}/5045040/2")) {
                        (
                            "application/json",
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"40001","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":50,"amtMaxBuyOrder":40,"cBuyOrders":3}}}"#.into(),
                        )
                    } else {
                        ("application/json", r#"{"success":true}"#.into())
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let args = MarketSellArgs {
            data_dir: root.clone(),
            profile: profile.clone(),
            enable_live_session: false,
            enable_live_market: false,
            dry_run: true,
            skip_export: true,
            resume_request_id: None,
            asset_kind: "egg".into(),
            instance_id: Some("40001".into()),
            undercut_minor: 0,
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_minor: 10,
            currency_min_floors: BTreeMap::from([(23, 10)]),
            expected_currency: Some(23),
            require_explicit_currency_floor: true,
            fallback_buyer_minor: None,
            auto_confirm_2fa: false,
            export_poll_timeout_secs: 30,
            steam_id: Some(steam_id.into()),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base: None,
            loopback_community_origin: Some(origin),
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: Some(format!(
                "sessionid=fixsid309; steamLoginSecure={steam_id}%7C%7Cfixtok309"
            )),
            fixture_session_id: Some("fixsid309".into()),
            fixture_identity_secret: None,
            fast_poll_for_test: true,
            stop_rx: None,
            shared_gate: Some(SteamRequestGate::new(0, 0, 0, 5_000)),
        };

        let rep = run_market_sell(args).await.unwrap();
        srv.abort();
        assert!(rep.ok, "loopback fixture dry-run sell should succeed: {rep:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "loopback fixture mode MUST NEVER invoke live SharedWebCookieProvider"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn inline_unknown_sell_readback_settles_listing_sale_and_intent_in_one_tx() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let root = std::env::temp_dir().join(format!("a3-inline-rb-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000311";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&root, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let sid_owned = steam_id.to_string();
        let sold_ts_sec = chrono::Utc::now().timestamp() + 2;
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
                            r#"{"success":1,"total_inventory_count":1,"assets":[{"appid":5045040,"contextid":"2","assetid":"41001","classid":"10","instanceid":"0","amount":"1"}],"descriptions":[{"appid":5045040,"classid":"10","instanceid":"0","market_hash_name":"Mythic Egg","name":"Mythic Egg","tradable":1,"marketable":1}]}"#.into(),
                        )
                    } else if path.contains("/market/orderbook") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"data":{"success":true,"data":{"eCurrency":23,"amtMinSellOrder":150,"amtMaxBuyOrder":140,"cBuyOrders":3}}}"#.into(),
                        )
                    } else if path.contains("/market/sellitem") {
                        // Return HTTP 500 -> SellItemOutcome::Unknown!
                        ("500 Internal Server Error", "text/plain", "gateway timeout".into())
                    } else if path.contains("/market/mylistings") {
                        (
                            "200 OK",
                            "application/json",
                            r#"{"success":true,"start":0,"pagesize":100,"total_count":0,"listings":[],"listings_to_confirm":[],"listings_on_hold":[]}"#.into(),
                        )
                    } else if path.contains("/market/myhistory") {
                        (
                            "200 OK",
                            "application/json",
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 500,
                                "total_count": 1,
                                "events": [{ "listingid": "799001", "purchaseid": "899001", "event_type": 3, "time_event": sold_ts_sec }],
                                "listings": {
                                    "799001": {
                                        "listingid": "799001",
                                        "steamid_lister": sid,
                                        "currencyid": 2023,
                                        "price": 131,
                                        "fee": 19,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "41001", "amount": "1" }
                                    }
                                },
                                "purchases": {
                                    "799001_899001": {
                                        "listingid": "799001",
                                        "purchaseid": "899001",
                                        "time_sold": sold_ts_sec,
                                        "steamid_purchaser": "76561190000009999",
                                        "currencyid": 2023,
                                        "received_currencyid": 2023,
                                        "received_amount": 131,
                                        "paid_amount": 131,
                                        "paid_fee": 19,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "41001", "amount": "1" }
                                    }
                                },
                                "assets": {
                                    "5045040": { "2": { "41001": { "id": "41001", "market_hash_name": "Mythic Egg", "name": "Mythic Egg" } } }
                                }
                            })
                            .to_string(),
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

        let args = MarketSellArgs {
            data_dir: root.clone(),
            profile: profile.clone(),
            enable_live_session: false,
            enable_live_market: false,
            dry_run: false,
            skip_export: true,
            resume_request_id: None,
            asset_kind: "egg".into(),
            instance_id: Some("41001".into()),
            undercut_minor: 0,
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_minor: 10,
            currency_min_floors: BTreeMap::from([(23, 10)]),
            expected_currency: Some(23),
            require_explicit_currency_floor: true,
            fallback_buyer_minor: None,
            auto_confirm_2fa: false,
            export_poll_timeout_secs: 30,
            steam_id: Some(steam_id.into()),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base: None,
            loopback_community_origin: Some(origin),
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: Some(format!(
                "sessionid=fixsid311; steamLoginSecure={steam_id}%7C%7Cfixtok311"
            )),
            fixture_session_id: Some("fixsid311".into()),
            fixture_identity_secret: None,
            fast_poll_for_test: true,
            stop_rx: None,
            shared_gate: Some(SteamRequestGate::new(0, 0, 0, 5_000)),
        };

        let rep = run_market_sell(args).await.unwrap();
        srv.abort();
        assert!(rep.ok, "inline unknown sell readback should settle sold cleanly: {rep:?}");
        assert_eq!(rep.steam_listing_id.as_deref(), Some("799001"));

        let listings = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        assert_eq!(listings.len(), 1);
        assert_eq!(listings[0].listing_status, "verified_sold");
        assert_eq!(listings[0].steam_listing_id.as_deref(), Some("799001"));
        assert!(
            !a3_ledger::has_unresolved_market_write_intents(&ledger_db, &profile).unwrap(),
            "inline unknown sell readback must atomically close its market_sell_item intent"
        );
        assert_eq!(
            a3_ledger::list_market_sales_readonly(&ledger_db, Some(&profile))
                .unwrap()
                .len(),
            1
        );
        assert!(
            a3_ledger::get_market_sales_sync_readonly(&ledger_db, &profile)
                .unwrap()
                .is_none(),
            "inline sell readback must not touch market_sales_sync cursor"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn run_market_sell_blocks_different_asset_when_unresolved_or_legacy_intent_exists() {
        let root = std::env::temp_dir().join(format!("a3-acct-guard-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000000312";
        let profile = format!("m-{steam_id}");
        let ledger_db = account_ledger_path_for_mode(&root, &profile, true).unwrap();
        std::fs::create_dir_all(ledger_db.parent().unwrap()).unwrap();
        a3_ledger::initialize(&ledger_db).unwrap();

        // Seed a legacy swapped-argument `market_sell_item` intent for asset `42001`.
        a3_ledger::begin_write_intent(
            &ledger_db,
            "req-old-42001",
            &profile,
            "market_sell_item",
            "42001",
            "hash-legacy",
            now_ms(),
        )
        .unwrap();

        // Attempting a fresh sell on a DIFFERENT asset (`42002`) MUST fail closed under `market.lock`
        // BEFORE making any Steam HTTP requests!
        let args = MarketSellArgs {
            data_dir: root.clone(),
            profile: profile.clone(),
            enable_live_session: false,
            enable_live_market: false,
            dry_run: false,
            skip_export: true,
            resume_request_id: None,
            asset_kind: "egg".into(),
            instance_id: Some("42002".into()),
            undercut_minor: 0,
            buy_mode_enabled: false,
            buy_mode_threshold_percent: 20,
            buy_mode_min_buy_count: 1,
            min_buyer_minor: 10,
            currency_min_floors: BTreeMap::from([(23, 10)]),
            expected_currency: Some(23),
            require_explicit_currency_floor: true,
            fallback_buyer_minor: None,
            auto_confirm_2fa: false,
            export_poll_timeout_secs: 30,
            steam_id: Some(steam_id.into()),
            tbh_vault_dir: None,
            steamkit_exe: None,
            cm_endpoint: None,
            device_id: None,
            proxy: None,
            clash_node: None,
            clash_config: None,
            allow_insecure_tls: false,
            loopback_api_base: None,
            loopback_community_origin: Some("http://127.0.0.1:1".into()),
            loopback_steam_api_origin: None,
            fixture_ticket_hex: None,
            fixture_cookies_header: Some(format!(
                "sessionid=fixsid312; steamLoginSecure={steam_id}%7C%7Cfixtok312"
            )),
            fixture_session_id: Some("fixsid312".into()),
            fixture_identity_secret: None,
            fast_poll_for_test: true,
            stop_rx: None,
            shared_gate: Some(SteamRequestGate::new(0, 0, 0, 5_000)),
        };

        // Per-subject unresolved-intent guard: unrelated asset `42002` is NOT bricked by an
        // unresolved intent on asset `42001`, while re-attempting the SAME asset `42001` IS blocked!
        let mut same_asset_args = args.clone();
        same_asset_args.instance_id = Some("42001".into());
        let same_err = run_market_sell(same_asset_args).await.unwrap_err();
        assert!(
            same_err.contains("UNRESOLVED_MARKET_WRITE_INTENT"),
            "expected same-subject UNRESOLVED_MARKET_WRITE_INTENT guard, got: {same_err}"
        );
        let diff_res = run_market_sell(args).await.unwrap();
        assert!(
            !diff_res.error.as_deref().unwrap_or("").contains("UNRESOLVED_MARKET_WRITE_INTENT"),
            "unrelated asset must not be blocked by another asset's unresolved intent: {:?}",
            diff_res.error
        );

        // Incidental sale helper MUST NOT touch existing `market_sales_sync` cursor!
        let sync_ts = now_ms() - 60_000;
        a3_ledger::upsert_market_sales_sync(
            &ledger_db,
            &a3_ledger::MarketSalesSyncRecord {
                profile: profile.clone(),
                steam_id: steam_id.into(),
                last_checked_at_ms: Some(sync_ts),
                covered_from_ms: Some(sync_ts - 86_400_000),
                covered_through_ms: Some(sync_ts),
                complete: true,
                message: "full".into(),
                updated_at_ms: sync_ts,
            },
        )
        .unwrap();
        let sale = a3_market::SteamMarketSoldRecord {
            steam_id: steam_id.into(),
            appid: i64::from(A3_STEAM_APP_ID),
            purchase_id: "p-inc-1".into(),
            listing_id: "778899".into(),
            asset_id: "42009".into(),
            hash: "Mythic Egg".into(),
            amount: 1,
            currency: 23,
            seller_fen: 100,
            fee_fen: Some(15),
            buyer_fen: Some(115),
            sold_at_ms: now_ms(),
            funds_held: false,
        };
        assert_eq!(
            persist_myhistory_sales_to_ledger(&ledger_db, &profile, steam_id, &[sale], now_ms())
                .unwrap(),
            1
        );
        let sync_after = a3_ledger::get_market_sales_sync_readonly(&ledger_db, &profile)
            .unwrap()
            .unwrap();
        assert!(sync_after.complete);
        assert_eq!(sync_after.last_checked_at_ms, Some(sync_ts));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn enqueue_exported_asset_with_empty_hash_is_discovered_and_resolved_from_steam_inventory() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join(".private")
            .join("tmp")
            .join(format!("enqueue-empty-hash-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000054321";
        let profile = format!("m-{steam_id}");

        let req = MarketEnqueueRequest {
            worker_id: "worker-a3-g1".into(),
            steam_id: steam_id.into(),
            app_id: platform_ipc::APP_ID_A3,
            asset_id: "501750654219083947".into(),
            market_hash_name: String::new(),
            target_price_minor: 0,
            currency: 1,
        };
        let enq = enqueue_exported_asset(&root, &req).unwrap();
        assert!(enq.ok);
        assert!(!enq.deduplicated);
        assert_eq!(enq.state, "inventory_ready");

        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        let rows = list_market_listings_readonly(&ledger_db, Some(&profile)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].steam_item_id.as_deref(), Some("501750654219083947"));
        assert_eq!(rows[0].market_hash_name, None);

        // `select_marketable_asset_for_sell` resolves the authoritative Steam `market_hash_name`
        // strictly by exact `assetid == steam_item_id` when ledger `market_hash_name` is None.
        let marketable = vec![
            SteamCommunityAsset {
                assetid: "999999999".into(),
                classid: "1".into(),
                instanceid: "0".into(),
                hash: "Other Item".into(),
                name: "Other Item".into(),
                amount: "1".into(),
                marketable: true,
                tradable: true,
            },
            SteamCommunityAsset {
                assetid: "501750654219083947".into(),
                classid: "2".into(),
                instanceid: "0".into(),
                hash: "Mythic Egg".into(),
                name: "Mythic Egg".into(),
                amount: "1".into(),
                marketable: true,
                tradable: true,
            },
        ];
        let selected = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "app:5045040",
            Some(&enq.key),
            None,
            &marketable,
        )
        .unwrap();
        assert_eq!(selected.asset.assetid, "501750654219083947");
        assert_eq!(selected.asset.hash, "Mythic Egg");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn multi_appid_bos_enqueue_select_and_checkpoint_isolation() {
        assert_eq!(
            resolve_supported_app_id_for_asset_kind("app:5367810").unwrap(),
            a3_market::BOS_STEAM_APP_ID
        );
        assert!(resolve_supported_app_id_for_asset_kind("app:3678970").is_err());
        assert!(resolve_supported_app_id_for_asset_kind("app:730").is_err());

        let root = std::env::temp_dir().join(format!(
            "steamhub_bos_multi_app_{}_{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let steam_id = "76561198000011001";
        let profile = format!("m-{steam_id}");

        let a3_req = MarketEnqueueRequest {
            worker_id: "worker-a3-g1".into(),
            steam_id: steam_id.into(),
            app_id: A3_STEAM_APP_ID,
            asset_id: "111222333".into(),
            market_hash_name: "Mythic Egg".into(),
            target_price_minor: 120,
            currency: 1,
        };
        let bos_req = MarketEnqueueRequest {
            worker_id: "worker-bos-g1".into(),
            steam_id: steam_id.into(),
            app_id: a3_market::BOS_STEAM_APP_ID,
            asset_id: "444555666".into(),
            market_hash_name: "Mythril Blade".into(),
            target_price_minor: 250,
            currency: 23,
        };
        let a3_enq = enqueue_exported_asset(&root, &a3_req).unwrap();
        let bos_enq = enqueue_exported_asset(&root, &bos_req).unwrap();
        assert_ne!(a3_enq.key, bos_enq.key);
        assert!(bos_enq.key.contains(":5367810:444555666"));

        let ledger_db = account_ledger_path_for_mode(&root, &profile, false).unwrap();
        let bos_marketable = vec![SteamCommunityAsset {
            assetid: "444555666".into(),
            classid: "9".into(),
            instanceid: "0".into(),
            hash: "Mythril Blade".into(),
            name: "Mythril Blade".into(),
            amount: "1".into(),
            marketable: true,
            tradable: true,
        }];
        let selected = select_marketable_asset_for_sell(
            &ledger_db,
            &profile,
            steam_id,
            steam_id,
            "app:5367810",
            Some(&bos_enq.key),
            None,
            &bos_marketable,
        )
        .unwrap();
        assert_eq!(selected.app_id, a3_market::BOS_STEAM_APP_ID);
        assert_eq!(selected.context_id, "2");
        assert_eq!(selected.asset.assetid, "444555666");

        // Verify begin_market_sell_attempt records appId=5367810 in the write_intent checkpoint.
        let ts = now_ms();
        let rec = MarketListingLedgerRecord {
            request_id: bos_enq.key.clone(),
            profile: profile.clone(),
            asset_kind: "app:5367810".into(),
            instance_id: "444555666".into(),
            export_status: "granted".into(),
            grant_id: None,
            steam_item_id: Some("444555666".into()),
            market_hash_name: Some("Mythril Blade".into()),
            available_at_ms: Some(ts),
            steam_listing_id: None,
            currency: Some(23),
            buyer_fen: Some(250),
            seller_fen: Some(218),
            fee_fen: Some(32),
            listing_status: "sellitem_dispatched".into(),
            confirmation_state: None,
            verified_on_mylistings: false,
            last_error: None,
            created_at_ms: ts,
            updated_at_ms: ts,
        };
        let attempt_id = format!("attempt-bos-{ts}");
        let decision = begin_market_sell_attempt(
            &ledger_db,
            &MarketSellAttemptRequest {
                profile: profile.clone(),
                listing_request_id: bos_enq.key.clone(),
                attempt_request_id: attempt_id.clone(),
                asset_id: "444555666".into(),
                payload_hash: "deadbeef".into(),
                listing: rec,
                now_ms: ts,
            },
        )
        .unwrap();
        assert_eq!(decision, WriteIntentDecision::New);
        let intent = a3_ledger::find_in_flight_market_sell_intent_readonly(
            &ledger_db,
            &profile,
            &bos_enq.key,
            "444555666",
        )
        .unwrap()
        .expect("in-flight intent exists");
        assert_eq!(
            intent
                .receipt
                .as_ref()
                .and_then(|v| v.get("appId"))
                .and_then(|v| v.as_u64()),
            Some(u64::from(a3_market::BOS_STEAM_APP_ID))
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn no_sell_offers_buyer_minor_applies_10pct_premium_and_fails_closed_when_unpriced() {
        // 1. Official priceoverview median ($2.23) -> +10% ceil = $2.46
        assert_eq!(
            compute_no_sell_offers_buyer_minor(Some(223), None, None, Some(150), 1, 3),
            Some(246)
        );
        // 2. Local baseline ($2.23) higher than priceoverview ($2.10) -> anchors on $2.23 -> $2.46
        assert_eq!(
            compute_no_sell_offers_buyer_minor(Some(210), None, Some(223), Some(180), 1, 3),
            Some(246)
        );
        // 3. Hot demand: buy order ($2.50) exceeds historical median ($2.23) -> +10% above buy order = $2.75
        assert_eq!(
            compute_no_sell_offers_buyer_minor(Some(223), None, Some(218), Some(250), 1, 3),
            Some(275)
        );
        // 4. Non-unit currency increment (e.g. KRW/JPY step=100): aligns upward to increment
        assert_eq!(
            compute_no_sell_offers_buyer_minor(Some(1000), None, None, None, 100, 100),
            Some(1100)
        );
        assert_eq!(
            compute_no_sell_offers_buyer_minor(Some(1050), None, None, None, 100, 100),
            Some(1200)
        );
        // 5. Fail-closed when neither priceoverview nor local baseline exists (even if a lowball buy order exists)
        assert_eq!(
            compute_no_sell_offers_buyer_minor(None, None, None, Some(5), 1, 3),
            None
        );
    }

    #[test]
    fn lookup_local_baseline_for_bos_hash_uses_24h_window_and_fx() {
        let dir = std::env::temp_dir().join(format!(
            "steamhub-local-fallback-{}",
            Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = market_prices_db_path_for_app(&dir, a3_market::BOS_STEAM_APP_ID, false);
        let now = now_ms();
        let one_hour_ago = now - 3_600_000;
        let items = vec![a3_market::MarketSearchItem {
            hash_name: "Supreme Sapphire".into(),
            currency_id: 1,
            lowest_minor: 218,
            sell_listings: 2,
            canonical_keys: vec!["Supreme Sapphire".into()],
            tags: Vec::new(),
            sampled_at_ms: one_hour_ago,
        }];
        a3_market::record_scan_samples(&db, &items, one_hour_ago, 72 * 3_600_000).unwrap();

        // Direct USD lookup succeeds without needing FX file.
        assert_eq!(
            lookup_local_baseline_for_hash_in_currency(
                &dir,
                a3_market::BOS_STEAM_APP_ID,
                false,
                "Supreme Sapphire",
                1,
                now,
            ),
            Some(218)
        );
        // Non-USD lookup without FX cache fails closed (None).
        assert_eq!(
            lookup_local_baseline_for_hash_in_currency(
                &dir,
                a3_market::BOS_STEAM_APP_ID,
                false,
                "Supreme Sapphire",
                23,
                now,
            ),
            None
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
