//! Traymon World (A3) Steam Community Market client, pricing cache, and 2-stage export state machine.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

pub mod community;
pub mod export_flow;
pub mod gift;
pub mod listing;
pub mod price_store;
pub mod scanner;

pub use community::{
    build_price_overview_path, build_price_overview_path_for_app, extract_assigned_json,
    extract_g_steam_id, parse_myhistory_sales_page, parse_retry_after_ms,
    parse_steam_display_price_minor, parse_wallet_and_app_context,
    parse_wallet_and_app_context_for_app, read_inventory, read_inventory_for_app_with_session,
    read_listings, read_price_overview, read_price_overview_for_app_with_session,
    read_recent_market_sales, read_wallet_profile,
    read_wallet_profile_for_app_with_session, validate_readonly_community_path, CommunityError,
    CommunityResult, PriceOverviewQuote, SteamCommunityAsset, SteamGateSnapshot,
    SteamInventoryReadResult, SteamListingsReadResult, SteamMarketListingRecord,
    SteamMarketSoldRecord, SteamRequestGate, SteamWalletProfile, DEFAULT_429_COOLDOWN_MS,
    DEFAULT_ACCOUNT_GAP_MS, DEFAULT_INVENTORY_GAP_MS, DEFAULT_MAX_WAIT_MS, DEFAULT_MIN_GAP_MS,
};
pub use export_flow::{
    ExportPollOutcome, MarketExportRecord, MarketExportStatus, DEFAULT_EXPORT_HOLD_WINDOW_MS,
    MIN_EXPORT_RETRY_AFTER_SEC,
};
pub use gift::{
    approve_gift_confirmation, assert_gift_quote_matches_wallet, build_gift_orderbook_path,
    compute_gift_affordable, extract_steam_access_token, is_valid_numeric_id, matches_gift_offer,
    parse_gift_orderbook_json, parse_gift_reserve_minor, parse_gift_target_html,
    parse_purchased_receipts, parse_tradable_after_ms, parse_trade_link, query_econ_service,
    read_buy_order_status, read_gift_billing, read_gift_inventory, read_gift_orderbook,
    read_gift_purchase_history, read_gift_target, read_gift_wallet, read_open_buy_orders,
    sanitize_gift_message, select_unique_confirmation_by_type, submit_cancel_buy_order,
    submit_create_buy_order, submit_gift_trade_offer, BuyOrderStatusReply, CreateBuyOrderOutcome,
    GiftBillingInfo, GiftInventoryItem, GiftOfferAsset, GiftOrderBookQuote, GiftProduct,
    GiftPurchaseHistoryEntry, GiftPurchaseHistoryProof, GiftResponseSummary, GiftTargetIdentity,
    GiftWalletInfo, OpenBuyOrder, ParsedTradeLink, PurchasedReceipt, SendGiftOfferOutcome,
    MARKET_CONFIRMATION_TYPE_BUY_ORDER, MARKET_CONFIRMATION_TYPE_TRADE_OFFER, STEAM_ID64_BASE,
};
pub use listing::{
    approve_mobile_confirmation, compute_target_buyer_fen, confirmation_device_id,
    confirmation_query, currency_id, fee_quote, fetch_mobile_confirmations, matches_order,
    order_book_path, order_book_path_for_app, parse_currency_min_floors, parse_positive_price_minor,
    parse_price_minor_allow_zero, query_steam_time_offset, read_order_book,
    read_order_book_for_app_with_session, resolve_effective_min_buyer_minor,
    select_unique_market_confirmation, submit_cancel_listing, submit_sell_item,
    validate_identity_secret_b64, verify_wallet_for_listing, verify_wallet_for_preflight,
    wallet_min_valid_buyer_minor, ApproveConfirmationOutcome, CancelListingOutcome,
    ExpectedListingOrder, ListingError, ListingPricingRule, ListingResult, MarketFeeQuote,
    MobileConfirmationItem, OrderBookQuote, SellItemOutcome, TargetPriceDecision,
    VerifiedListingWallet, MARKET_CONFIRMATION_TYPE_LISTING, ORDERBOOK_MAX_AGE_MS,
};
pub use price_store::{
    compact_price_history_points, compute_integer_median, hydrate_price_cache,
    load_fresh_baselines, load_price_history_series, record_scan_samples, PriceStoreError,
    PriceStoreResult, PriceStoreUpdateSummary, StoredPriceBaseline, DEFAULT_BASELINE_MAX_AGE_MS,
    DEFAULT_MIN_LISTINGS_FOR_DISPOSAL, DEFAULT_PRICE_HISTORY_RETENTION_MS, DEFAULT_RETENTION_MS,
    MARKET_PRICES_DB_FILENAME,
};
pub use scanner::{
    build_market_search_action_path, derive_canonical_keys_from_tags,
    derive_canonical_keys_with_facets, fetch_app_facets, fetch_market_search_page,
    infer_currency_from_price_text, parse_app_facets_json, parse_market_search_page,
    parse_market_search_page_at, parse_market_search_page_at_with_facets, rarity_from_name_color,
    resolve_item_currency, scan_app_market_with_proxies, MarketFacetDictionary, MarketScanConfig,
    MarketScanReport, MarketSearchItem, MarketSearchPage, MarketTag, ScannerError, ScannerResult,
    DEFAULT_PROXY_429_COOLDOWN_MS, DEFAULT_SCAN_CURRENCY_ID, DEFAULT_SCAN_MAX_PAGES,
    DEFAULT_SCAN_ORIGIN, DEFAULT_SCAN_PAGE_GAP_MS, DEFAULT_SCAN_PAGE_SIZE, DEFAULT_SCAN_TIMEOUT_MS,
    MAX_FACETS_BODY_BYTES, MAX_SCAN_BODY_BYTES, MAX_SCAN_MAX_PAGES, MAX_SCAN_PAGE_SIZE,
    MIN_SCAN_MAX_PAGES, MIN_SCAN_PAGE_SIZE,
};

/// Legacy secondary Steam AppID placeholder (unused in DKO standalone mode).
pub const A3_STEAM_APP_ID: u32 = 5_045_040;

/// Legacy tertiary Steam AppID placeholder (unused in DKO standalone mode).
pub const BOS_STEAM_APP_ID: u32 = 5_367_810;

/// Dungekon Online (DKO) Steam AppID.
pub const DKO_STEAM_APP_ID: u32 = 5_639_130;

/// Closed allowlist of Steam AppIDs authorized for SteamHub market operations (context `"2"`).
/// Prevents accidental or cross-game access to unrelated inventories (e.g. CS2/TF2/TBH).
pub const SUPPORTED_MARKET_APP_IDS: &[u32] =
    &[A3_STEAM_APP_ID, BOS_STEAM_APP_ID, DKO_STEAM_APP_ID];

pub fn is_supported_market_app_id(app_id: u32) -> bool {
    SUPPORTED_MARKET_APP_IDS.contains(&app_id)
}

/// Namespaced price SQLite filename per AppID: preserves `<data_dir>/market-prices.sqlite`
/// untouched for live A3 (`5045040`) and isolates every additional game in its own file.
pub fn market_prices_db_filename_for_app(app_id: u32) -> String {
    if app_id == A3_STEAM_APP_ID {
        MARKET_PRICES_DB_FILENAME.to_string()
    } else {
        format!("market-prices-{app_id}.sqlite")
    }
}

/// Default Steam wallet currency ID (CNY = 23).
pub const DEFAULT_MARKET_CURRENCY_ID: i64 = 23;

/// Default TTL for the pool-level shared Steam Market price cache (10 minutes).
pub const DEFAULT_PRICE_CACHE_TTL_MS: i64 = 600_000;

/// Default maximum anti-dump lift (in minor units, e.g. `+$0.02` in USD) applied ONLY to
/// in-game export/disassembly valuation for liquid non-collided items whose instantaneous
/// `lowest_price_minor` is depressed below their 72h `median_price_minor`.
/// Never affects live Steam order-book listing prices.
pub const DEFAULT_EXPORT_VALUATION_ANTI_DUMP_CAP_MINOR: i64 = 2;

/// Maximum tolerated future clock skew for cached price entries (5 seconds).
const PRICE_CACHE_MAX_FUTURE_SKEW_MS: i64 = 5_000;

#[derive(Debug, Error)]
pub enum MarketError {
    #[error("reference buyer price {reference_fen} is at or below threshold {threshold_fen}")]
    BelowPriceFloor {
        reference_fen: i64,
        threshold_fen: i64,
    },
    #[error("anti-dump guardrail rejected final buyer price {lowest_fen} against median {median_fen} (floor ratio {floor_ratio_bps} bps)")]
    AntiDumpRejected {
        lowest_fen: i64,
        median_fen: i64,
        floor_ratio_bps: u32,
    },
    #[error("invalid market price parameters: {0}")]
    InvalidPrice(String),
    #[error("market gate rate-limited; retry after {retry_after_ms}ms")]
    RateLimited { retry_after_ms: i64 },
    #[error("MARKET_SESSION_OR_AUTHORIZATION_REQUIRED: {0}")]
    AuthorizationRequired(String),
    #[error("MARKET_EXPORT_REVIEW_REQUIRED (request_id={request_id}): {reason}")]
    ReviewRequired { request_id: String, reason: String },
    #[error("community error: {0}")]
    Community(#[from] CommunityError),
    #[error("listing error: {0}")]
    Listing(#[from] ListingError),
}

pub type Result<T> = std::result::Result<T, MarketError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConservativeListingQuote {
    pub buyer_total_fen: i64,
    pub seller_receive_fen: i64,
    pub steam_fee_fen: i64,
    pub game_fee_fen: i64,
}

fn steam_forward_fees_for_seller_i128(seller_receive_fen: i128) -> (i128, i128, i128) {
    let seller = seller_receive_fen.max(0);
    let steam_fee = ((seller * 5) / 100).max(1);
    let game_fee = ((seller * 10) / 100).max(1);
    let buyer_total = seller + steam_fee + game_fee;
    (buyer_total, steam_fee, game_fee)
}

/// Computes exact forward Steam Community Market fees for a given `seller_receive_fen`
/// (`steam_fee = max(floor(seller * 0.05), 1)`, `game_fee = max(floor(seller * 0.10), 1)`)
/// using `i128` intermediate arithmetic to prevent integer overflow.
pub fn steam_forward_fees_for_seller(seller_receive_fen: i64) -> (i64, i64, i64) {
    let (buyer_total, steam_fee, game_fee) =
        steam_forward_fees_for_seller_i128(i128::from(seller_receive_fen.max(0)));
    (
        i64::try_from(buyer_total).unwrap_or(i64::MAX),
        i64::try_from(steam_fee).unwrap_or(i64::MAX),
        i64::try_from(game_fee).unwrap_or(i64::MAX),
    )
}

/// Computes a conservative Steam Community Market listing price and fee split via exact
/// integer binary search over Steam's forward fee formula (`buyer = seller + steamFee + gameFee`),
/// enforcing both `threshold_fen` and the `median_floor_ratio_bps` anti-dump guardrail.
///
/// All binary-search arithmetic runs in `i128` to prevent `i64::MAX` overflow/saturation.
/// The `median_floor_ratio_bps` check is enforced on the **final** rounded `buyer_total_fen`
/// after undercut and Steam fee discretization, guaranteeing that the actual listed buyer price
/// satisfies `buyer_total_fen * 10_000 >= median * median_floor_ratio_bps`.
pub fn compute_conservative_listing_price(
    lowest_buyer_fen: i64,
    median_buyer_fen: Option<i64>,
    threshold_fen: i64,
    undercut_fen: i64,
    median_floor_ratio_bps: u32,
) -> Result<ConservativeListingQuote> {
    if threshold_fen < 0 {
        return Err(MarketError::InvalidPrice(
            "threshold_fen must be non-negative".into(),
        ));
    }
    if lowest_buyer_fen <= 0 {
        return Err(MarketError::InvalidPrice(
            "lowest_buyer_fen must be positive".into(),
        ));
    }
    if undercut_fen < 0 {
        return Err(MarketError::InvalidPrice(
            "undercut_fen must be non-negative".into(),
        ));
    }
    if median_floor_ratio_bps > 10_000 {
        return Err(MarketError::InvalidPrice(
            "median_floor_ratio_bps must be in 0..=10000".into(),
        ));
    }
    if let Some(median) = median_buyer_fen {
        if median < 0 {
            return Err(MarketError::InvalidPrice(
                "median_buyer_fen must be non-negative".into(),
            ));
        }
    }
    if lowest_buyer_fen <= threshold_fen {
        return Err(MarketError::BelowPriceFloor {
            reference_fen: lowest_buyer_fen,
            threshold_fen,
        });
    }

    let lowest_128 = i128::from(lowest_buyer_fen);
    let threshold_128 = i128::from(threshold_fen);
    let undercut_128 = i128::from(undercut_fen);

    let target_buyer_128 = (lowest_128 - undercut_128)
        .max(threshold_128 + 1)
        .max(3);

    // Binary search in i128 for the largest `seller >= 1` such that `buyer(seller) <= target_buyer_128`.
    let mut lo: i128 = 1;
    let mut hi: i128 = target_buyer_128;
    let mut best_seller: i128 = 1;
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let (buyer, _, _) = steam_forward_fees_for_seller_i128(mid);
        if buyer <= target_buyer_128 {
            best_seller = mid;
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }

    // If Steam's discrete fee jump placed `buyer(best_seller) <= threshold_128`,
    // step `best_seller` upward until `buyer_total > threshold_128` strictly holds.
    let (mut buyer_total_128, mut steam_fee_128, mut game_fee_128) =
        steam_forward_fees_for_seller_i128(best_seller);
    while buyer_total_128 <= threshold_128 {
        best_seller += 1;
        (buyer_total_128, steam_fee_128, game_fee_128) =
            steam_forward_fees_for_seller_i128(best_seller);
    }

    if best_seller < 1 {
        return Err(MarketError::InvalidPrice(
            "seller net proceeds dropped below 1 fen".into(),
        ));
    }

    let buyer_total_fen = i64::try_from(buyer_total_128).map_err(|_| {
        MarketError::InvalidPrice("computed buyer_total_fen exceeds i64::MAX".into())
    })?;
    let seller_receive_fen = i64::try_from(best_seller).map_err(|_| {
        MarketError::InvalidPrice("computed seller_receive_fen exceeds i64::MAX".into())
    })?;
    let steam_fee_fen = i64::try_from(steam_fee_128).map_err(|_| {
        MarketError::InvalidPrice("computed steam_fee_fen exceeds i64::MAX".into())
    })?;
    let game_fee_fen = i64::try_from(game_fee_128).map_err(|_| {
        MarketError::InvalidPrice("computed game_fee_fen exceeds i64::MAX".into())
    })?;

    // Post-undercut & post-rounding anti-dump guardrail on the ACTUAL final buyer price.
    if let Some(median) = median_buyer_fen {
        if median > 0 && median_floor_ratio_bps > 0 {
            let lhs = buyer_total_128 * 10_000;
            let rhs = i128::from(median) * i128::from(median_floor_ratio_bps);
            if lhs < rhs {
                return Err(MarketError::AntiDumpRejected {
                    lowest_fen: buyer_total_fen,
                    median_fen: median,
                    floor_ratio_bps: median_floor_ratio_bps,
                });
            }
        }
    }

    Ok(ConservativeListingQuote {
        buyer_total_fen,
        seller_receive_fen,
        steam_fee_fen,
        game_fee_fen,
    })
}

/// Cached Steam Community Market price entry shared across all accounts in a pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedMarketPrice {
    pub market_hash_name: String,
    pub currency: i64,
    pub lowest_price_minor: Option<i64>,
    pub median_price_minor: Option<i64>,
    pub volume: Option<i64>,
    pub fetched_at_ms: i64,
    #[serde(default)]
    pub sell_listings: u32,
    #[serde(default)]
    pub hash_name: Option<String>,
    #[serde(default)]
    pub collided: bool,
}

impl CachedMarketPrice {
    /// Conservative reference minor price used for valuation snapshots:
    /// prefers `lowest_price_minor`, falling back to `median_price_minor` (strictly > 0).
    pub fn reference_price_minor(&self) -> Option<i64> {
        self.lowest_price_minor
            .filter(|&v| v > 0)
            .or_else(|| self.median_price_minor.filter(|&v| v > 0))
    }

    /// Anti-dump export/disassembly valuation price:
    /// - For liquid (`sell_listings >= min_listings_for_disposal`), non-collided entries when
    ///   `max_anti_dump_lift_minor > 0` and both `lowest_price_minor > 0` & `median_price_minor > 0`:
    ///   computes `max(lowest, min(median, lowest + max_anti_dump_lift_minor))`.
    /// - Protects steady items from being prematurely disassembled by a single lowball listing,
    ///   never exceeds the 72h rolling median, and never alters live Steam order-book listing pricing.
    pub fn export_valuation_price_minor(
        &self,
        min_listings_for_disposal: u32,
        max_anti_dump_lift_minor: i64,
    ) -> Option<i64> {
        let lowest = self.lowest_price_minor.filter(|&v| v > 0);
        let median = self.median_price_minor.filter(|&v| v > 0);
        match (lowest, median) {
            (Some(lo), Some(med))
                if max_anti_dump_lift_minor > 0
                    && !self.collided
                    && self.sell_listings >= min_listings_for_disposal =>
            {
                let capped_median = med.min(lo.saturating_add(max_anti_dump_lift_minor));
                Some(lo.max(capped_median))
            }
            (Some(lo), _) => Some(lo),
            (None, Some(med)) => Some(med),
            (None, None) => None,
        }
    }

    pub fn is_fresh(&self, now_ms: i64, ttl_ms: i64) -> bool {
        if ttl_ms <= 0 {
            return false;
        }
        if self.fetched_at_ms > now_ms.saturating_add(PRICE_CACHE_MAX_FUTURE_SKEW_MS) {
            return false;
        }
        now_ms.saturating_sub(self.fetched_at_ms) <= ttl_ms
    }
}

/// Pool-level thread-safe Steam Market price cache keyed by `(currency_id, market_hash_name)`
/// so quotes from different wallet currencies never collide or contaminate each other.
#[derive(Debug, Clone)]
pub struct SharedPriceCache {
    ttl_ms: i64,
    inner: Arc<RwLock<BTreeMap<(i64, String), CachedMarketPrice>>>,
}

impl Default for SharedPriceCache {
    fn default() -> Self {
        Self::new(DEFAULT_PRICE_CACHE_TTL_MS)
    }
}

impl SharedPriceCache {
    pub fn new(ttl_ms: i64) -> Self {
        Self {
            ttl_ms: ttl_ms.max(0),
            inner: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    pub fn ttl_ms(&self) -> i64 {
        self.ttl_ms
    }

    pub fn put(&self, mut entry: CachedMarketPrice) {
        let Some(norm_cur) = currency_id(entry.currency) else {
            return;
        };
        let key = entry.market_hash_name.trim().to_string();
        if key.is_empty() {
            return;
        }
        entry.currency = norm_cur;
        entry.market_hash_name = key.clone();
        if let Ok(mut guard) = self.inner.write() {
            guard.insert((norm_cur, key), entry);
        }
    }

    pub fn get_fresh(
        &self,
        currency: i64,
        market_hash_name: &str,
        now_ms: i64,
    ) -> Option<CachedMarketPrice> {
        let norm_cur = currency_id(currency)?;
        let key = market_hash_name.trim();
        let guard = self.inner.read().ok()?;
        let entry = guard.get(&(norm_cur, key.to_string()))?;
        entry.is_fresh(now_ms, self.ttl_ms).then(|| entry.clone())
    }

    pub fn is_fresh(&self, currency: i64, market_hash_name: &str, now_ms: i64) -> bool {
        self.get_fresh(currency, market_hash_name, now_ms).is_some()
    }

    pub fn prune_expired(&self, now_ms: i64) -> usize {
        let Ok(mut guard) = self.inner.write() else {
            return 0;
        };
        let before = guard.len();
        guard.retain(|_, v| v.is_fresh(now_ms, self.ttl_ms));
        before.saturating_sub(guard.len())
    }

    /// Exports a pure read-only snapshot (`market_hash_name -> minor_price`) strictly filtered
    /// to `currency` (normalized `1..=47`) and non-expired entries with positive price (`> 0`).
    pub fn snapshot_prices_for_currency(
        &self,
        currency: i64,
        now_ms: i64,
    ) -> BTreeMap<String, i64> {
        let Some(norm_cur) = currency_id(currency) else {
            return BTreeMap::new();
        };
        let Ok(guard) = self.inner.read() else {
            return BTreeMap::new();
        };
        let mut out = BTreeMap::new();
        for ((cur, name), v) in guard.iter() {
            if *cur == norm_cur && v.is_fresh(now_ms, self.ttl_ms) {
                if let Some(price) = v.reference_price_minor() {
                    out.insert(name.clone(), price);
                }
            }
        }
        out
    }

    /// Atomically replaces all cached entries for `currency` (normalized `1..=47`), clearing any
    /// stale or withdrawn quotes previously cached for that currency.
    pub fn replace_currency_entries(
        &self,
        currency: i64,
        entries: Vec<(String, CachedMarketPrice)>,
    ) {
        let Some(norm_cur) = currency_id(currency) else {
            return;
        };
        let Ok(mut guard) = self.inner.write() else {
            return;
        };
        guard.retain(|(cur, _), _| *cur != norm_cur);
        for (raw_key, mut entry) in entries {
            let key = raw_key.trim().to_string();
            if key.is_empty() {
                continue;
            }
            entry.currency = norm_cur;
            entry.market_hash_name = key.clone();
            guard.insert((norm_cur, key), entry);
        }
    }

    /// Exports a read-only valuation snapshot `(all_prices, thin_market_keys)` strictly filtered to
    /// `currency` (normalized `1..=47`) and non-expired entries with positive price (`> 0`).
    ///
    /// Fail-closed disposal guardrails: any key is placed into `thin_market_keys` (blocking
    /// automated release/disassembly/free-hatch) when ANY of the following holds:
    /// - `collided == true` (multiple distinct items mapped to the same canonical key)
    /// - `sell_listings < min_listings_for_disposal` (thin market depth)
    /// - `median_price_minor > lowest_price_minor * 2` (flash-crash / fat-finger protection)
    pub fn snapshot_valuation_quotes(
        &self,
        currency: i64,
        now_ms: i64,
        min_listings_for_disposal: u32,
    ) -> (BTreeMap<String, i64>, BTreeSet<String>) {
        self.snapshot_valuation_quotes_with_anti_dump(
            currency,
            now_ms,
            min_listings_for_disposal,
            0,
        )
    }

    /// Exports a read-only valuation snapshot `(all_prices, thin_market_keys)` with an explicit
    /// bounded anti-dump lift (`max_anti_dump_lift_minor`, e.g. `2` = `+$0.02` in USD) for
    /// liquid non-collided entries. Disposal guardrails (`thin_market_keys`) continue to evaluate
    /// against raw `lowest_price_minor` vs `median_price_minor`.
    pub fn snapshot_valuation_quotes_with_anti_dump(
        &self,
        currency: i64,
        now_ms: i64,
        min_listings_for_disposal: u32,
        max_anti_dump_lift_minor: i64,
    ) -> (BTreeMap<String, i64>, BTreeSet<String>) {
        let Some(norm_cur) = currency_id(currency) else {
            return (BTreeMap::new(), BTreeSet::new());
        };
        let Ok(guard) = self.inner.read() else {
            return (BTreeMap::new(), BTreeSet::new());
        };
        let mut all_prices = BTreeMap::new();
        let mut thin_market_keys = BTreeSet::new();
        for ((cur, name), v) in guard.iter() {
            if *cur == norm_cur && v.is_fresh(now_ms, self.ttl_ms) {
                if let Some(price) = v
                    .export_valuation_price_minor(min_listings_for_disposal, max_anti_dump_lift_minor)
                {
                    all_prices.insert(name.clone(), price);
                    let flash_crash_guard = match (
                        v.lowest_price_minor.filter(|&l| l > 0),
                        v.median_price_minor.filter(|&m| m > 0),
                    ) {
                        (Some(lowest), Some(median)) => {
                            i128::from(median) > i128::from(lowest) * 2
                        }
                        _ => false,
                    };
                    if v.collided
                        || v.sell_listings < min_listings_for_disposal
                        || flash_crash_guard
                    {
                        thin_market_keys.insert(name.clone());
                    }
                }
            }
        }
        (all_prices, thin_market_keys)
    }

    pub fn snapshot_entries_for_currency(
        &self,
        currency: i64,
        now_ms: i64,
    ) -> BTreeMap<String, CachedMarketPrice> {
        let Some(norm_cur) = currency_id(currency) else {
            return BTreeMap::new();
        };
        let Ok(guard) = self.inner.read() else {
            return BTreeMap::new();
        };
        guard
            .iter()
            .filter(|((cur, _), v)| *cur == norm_cur && v.is_fresh(now_ms, self.ttl_ms))
            .map(|((_, name), v)| (name.clone(), v.clone()))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.inner.read().map(|g| g.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn is_sensitive_market_key(key: &str) -> bool {
    let norm: String = key
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect();
    matches!(
        norm.as_str(),
        "cookie"
            | "cookies"
            | "steamloginsecure"
            | "sessionid"
            | "accesstoken"
            | "refreshtoken"
            | "sharedsecret"
            | "identitysecret"
            | "password"
            | "mafile"
            | "webcookie"
    )
}

/// Recursively strips Steam cookies, OAuth/refresh tokens, passwords, and maFile secrets
/// from market diagnostics or API responses before persistence/serialization.
pub fn sanitize_market_value(v: &Value) -> Value {
    match v {
        Value::Object(map) => {
            let mut clean = Map::with_capacity(map.len());
            for (k, val) in map {
                if !is_sensitive_market_key(k) {
                    clean.insert(k.clone(), sanitize_market_value(val));
                }
            }
            Value::Object(clean)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_market_value).collect()),
        other => other.clone(),
    }
}

/// Fail-closed gate ensuring Steam Community `listing` / `confirm` actions never run without an
/// explicitly authorized Steam Community web session and account authorization.
pub fn require_authorized_market_session(has_authorized_session: bool, action: &str) -> Result<()> {
    if !has_authorized_session {
        return Err(MarketError::AuthorizationRequired(format!(
            "market action '{action}' requires explicit authorized community session"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn conservative_pricing_binary_search_and_post_rounding_anti_dump_guardrail() {
        // At or below floor -> BelowPriceFloor
        let below = compute_conservative_listing_price(60, None, 60, 1, 7_000);
        assert!(matches!(
            below,
            Err(MarketError::BelowPriceFloor {
                reference_fen: 60,
                threshold_fen: 60
            })
        ));

        // Anti-dump guardrail: lowest 50 vs median 100 with 7000 bps (70%) -> rejected!
        let dump = compute_conservative_listing_price(50, Some(100), 10, 1, 7_000);
        assert!(matches!(
            dump,
            Err(MarketError::AntiDumpRejected {
                median_fen: 100,
                floor_ratio_bps: 7_000,
                ..
            })
        ));

        // Post-undercut check: lowest 70 vs median 100 with 7000 bps and undercut 1 ->
        // final buyer_total_fen <= 69 < 70 -> MUST be rejected by post-rounding guardrail!
        let undercut_breach = compute_conservative_listing_price(70, Some(100), 10, 1, 7_000);
        assert!(matches!(
            undercut_breach,
            Err(MarketError::AntiDumpRejected {
                lowest_fen,
                median_fen: 100,
                floor_ratio_bps: 7_000
            }) if lowest_fen < 70
        ));

        // lowest 72 vs median 100 with 7000 bps and undercut 1 -> final buyer_total_fen >= 70 -> allowed
        let edge_ok = compute_conservative_listing_price(72, Some(100), 10, 1, 7_000).unwrap();
        assert!(edge_ok.buyer_total_fen >= 70 && edge_ok.buyer_total_fen <= 71);

        // Exact fee-rounding gap check: 61 fen floor 60 undercut 5 -> seller 54 -> buyer 61
        let just_above = compute_conservative_listing_price(61, Some(65), 60, 5, 7_000).unwrap();
        assert_eq!(just_above.seller_receive_fen, 54);
        assert_eq!(just_above.steam_fee_fen, 2);
        assert_eq!(just_above.game_fee_fen, 5);
        assert_eq!(just_above.buyer_total_fen, 61);
        assert!(just_above.buyer_total_fen > 60);

        // Minimum possible 3 fen listing (1 seller + 1 steam + 1 game)
        let small = compute_conservative_listing_price(3, None, 0, 1, 0).unwrap();
        assert_eq!(small.buyer_total_fen, 3);
        assert_eq!(small.seller_receive_fen, 1);
        assert_eq!(small.steam_fee_fen, 1);
        assert_eq!(small.game_fee_fen, 1);

        // High price check
        let high = compute_conservative_listing_price(1000, Some(1050), 60, 1, 7_000).unwrap();
        assert_eq!(high.seller_receive_fen, 869);
        assert_eq!(high.steam_fee_fen, 43);
        assert_eq!(high.game_fee_fen, 86);
        assert_eq!(high.buyer_total_fen, 998);
        assert!(high.buyer_total_fen > 60 && high.buyer_total_fen <= 999);

        // Large seller value does not overflow i64 arithmetic
        let (buyer_big, steam_big, game_big) = steam_forward_fees_for_seller(i64::MAX / 2);
        assert!(buyer_big > 0 && steam_big > 0 && game_big > 0);

        // i64::MAX extreme boundary: binary search runs cleanly in i128 without overflow/saturation
        let max_quote = compute_conservative_listing_price(i64::MAX, None, 0, 0, 0).unwrap();
        assert!(max_quote.buyer_total_fen <= i64::MAX);
        assert_eq!(
            max_quote.seller_receive_fen
                + max_quote.steam_fee_fen
                + max_quote.game_fee_fen,
            max_quote.buyer_total_fen
        );

        // Invalid parameters rejected
        assert!(matches!(
            compute_conservative_listing_price(100, None, 0, 1, 10_001),
            Err(MarketError::InvalidPrice(_))
        ));
    }

    #[test]
    fn shared_price_cache_isolates_currencies_and_enforces_ttl() {
        let cache = SharedPriceCache::new(60_000);
        assert!(cache.is_empty());

        cache.put(CachedMarketPrice {
            market_hash_name: "Traymon Golden Box".into(),
            currency: 23, // CNY
            lowest_price_minor: Some(350),
            median_price_minor: Some(380),
            volume: Some(42),
            fetched_at_ms: 1_000_000,
            sell_listings: 25,
            hash_name: Some("Traymon Golden Box".into()),
            collided: false,
        });
        cache.put(CachedMarketPrice {
            market_hash_name: "Traymon Golden Box".into(),
            currency: 1, // USD - same item name, different currency!
            lowest_price_minor: Some(50),
            median_price_minor: Some(55),
            volume: Some(42),
            fetched_at_ms: 1_000_000,
            sell_listings: 25,
            hash_name: Some("Traymon Golden Box".into()),
            collided: false,
        });
        cache.put(CachedMarketPrice {
            market_hash_name: "Traymon Rare Relic".into(),
            currency: 2023, // Normalized to CNY=23
            lowest_price_minor: None,
            median_price_minor: Some(920),
            volume: Some(5),
            fetched_at_ms: 1_030_000,
            sell_listings: 3,
            hash_name: Some("Traymon Rare Relic".into()),
            collided: false,
        });

        assert_eq!(cache.len(), 3);
        assert!(cache.is_fresh(23, "Traymon Golden Box", 1_060_000));
        assert!(cache.is_fresh(1, "Traymon Golden Box", 1_060_000));

        // CNY snapshot ONLY includes CNY quotes, NEVER USD!
        let snap_cny = cache.snapshot_prices_for_currency(23, 1_060_000);
        assert_eq!(snap_cny.get("Traymon Golden Box"), Some(&350));
        assert_eq!(snap_cny.get("Traymon Rare Relic"), Some(&920));

        // Depth-gated valuation snapshot marks Rare Relic (sell_listings=3 < 10) as thin_market_key
        let (val_prices, thin_keys) = cache.snapshot_valuation_quotes(23, 1_060_000, 10);
        assert_eq!(val_prices.get("Traymon Golden Box"), Some(&350));
        assert_eq!(val_prices.get("Traymon Rare Relic"), Some(&920));
        assert!(!thin_keys.contains("Traymon Golden Box"));
        assert!(thin_keys.contains("Traymon Rare Relic"));

        // USD snapshot ONLY includes USD quotes!
        let snap_usd = cache.snapshot_prices_for_currency(1, 1_060_000);
        assert_eq!(snap_usd.get("Traymon Golden Box"), Some(&50));
        assert!(!snap_usd.contains_key("Traymon Rare Relic"));

        // After 1_060_001, Golden Box entries expire while Rare Relic remains fresh
        assert!(!cache.is_fresh(23, "Traymon Golden Box", 1_060_001));
        assert!(cache.get_fresh(23, "Traymon Golden Box", 1_060_001).is_none());
        let snap_after = cache.snapshot_prices_for_currency(23, 1_060_001);
        assert!(!snap_after.contains_key("Traymon Golden Box"));
        assert_eq!(snap_after.get("Traymon Rare Relic"), Some(&920));

        let pruned = cache.prune_expired(1_060_001);
        assert_eq!(pruned, 2);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn sanitize_strips_sensitive_cookies_tokens_and_credentials() {
        let raw = json!({
            "profile": "a3-76561190000001001",
            "assetid": "123456",
            "hash": "Traymon Golden Box",
            "fen": 250,
            "status": "listed",
            "cookie": "secret",
            "steamLoginSecure": "tok",
            "nested": {
                "sessionid": "abc",
                "refresh_token": "rtok",
                "shared_secret": "ss",
                "identity_secret": "is",
                "maFile": "raw-ma",
                "safeField": 42
            },
            "items": [{ "accessToken": "at", "password": "pw", "webCookie": "wc", "fen": 100 }]
        });
        let clean = sanitize_market_value(&raw);
        let s = clean.to_string();
        for forbidden in [
            "cookie",
            "steamLoginSecure",
            "sessionid",
            "refresh_token",
            "shared_secret",
            "identity_secret",
            "maFile",
            "accessToken",
            "password",
            "webCookie",
        ] {
            assert!(!s.contains(forbidden), "unexpected key kept: {forbidden}");
        }
        assert_eq!(clean["profile"], "a3-76561190000001001");
        assert_eq!(clean["nested"]["safeField"], 42);
        assert_eq!(clean["items"][0]["fen"], 100);
    }

    #[test]
    fn unauthorized_market_actions_fail_closed() {
        let err = require_authorized_market_session(false, "listing").unwrap_err();
        assert!(matches!(err, MarketError::AuthorizationRequired(_)));
        assert!(err
            .to_string()
            .contains("MARKET_SESSION_OR_AUTHORIZATION_REQUIRED"));
        require_authorized_market_session(true, "listing").unwrap();
    }

    #[test]
    fn anti_dump_export_valuation_lifts_liquid_lowball_without_affecting_thin_or_collided() {
        let cache = SharedPriceCache::new(60_000);
        // Liquid item with single lowball ($0.06 lowest vs $0.11 median, 25 listings) -> lifted to $0.08 (+2 max)
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-A:epic".into(),
            currency: 1,
            lowest_price_minor: Some(6),
            median_price_minor: Some(11),
            volume: Some(30),
            fetched_at_ms: 1_000_000,
            sell_listings: 25,
            hash_name: Some("Charm A".into()),
            collided: false,
        });
        // Liquid item with small gap ($0.07 lowest vs $0.08 median) -> lifted only to median $0.08
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-B:epic".into(),
            currency: 1,
            lowest_price_minor: Some(7),
            median_price_minor: Some(8),
            volume: Some(20),
            fetched_at_ms: 1_000_000,
            sell_listings: 12,
            hash_name: Some("Charm B".into()),
            collided: false,
        });
        // Rising price ($0.10 lowest > $0.07 median) -> stays $0.10 (never depressed)
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-UP:epic".into(),
            currency: 1,
            lowest_price_minor: Some(10),
            median_price_minor: Some(7),
            volume: Some(20),
            fetched_at_ms: 1_000_000,
            sell_listings: 18,
            hash_name: Some("Charm Up".into()),
            collided: false,
        });
        // Thin item (sell_listings=4 < 10) -> no lift, marked thin
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-THIN:epic".into(),
            currency: 1,
            lowest_price_minor: Some(6),
            median_price_minor: Some(15),
            volume: Some(5),
            fetched_at_ms: 1_000_000,
            sell_listings: 4,
            hash_name: Some("Charm Thin".into()),
            collided: false,
        });
        // Collided item -> no lift, marked thin
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-COL:epic".into(),
            currency: 1,
            lowest_price_minor: Some(6),
            median_price_minor: Some(15),
            volume: Some(30),
            fetched_at_ms: 1_000_000,
            sell_listings: 40,
            hash_name: Some("Charm Col".into()),
            collided: true,
        });
        // Flash-crash item (lowest 3, median 10 -> median > lowest * 2) -> capped at +2 (=5) AND marked thin!
        cache.put(CachedMarketPrice {
            market_hash_name: "equipment:CHARM-CRASH:epic".into(),
            currency: 1,
            lowest_price_minor: Some(3),
            median_price_minor: Some(10),
            volume: Some(25),
            fetched_at_ms: 1_000_000,
            sell_listings: 20,
            hash_name: Some("Charm Crash".into()),
            collided: false,
        });

        let (prices, thin) = cache.snapshot_valuation_quotes_with_anti_dump(
            1,
            1_030_000,
            DEFAULT_MIN_LISTINGS_FOR_DISPOSAL,
            DEFAULT_EXPORT_VALUATION_ANTI_DUMP_CAP_MINOR,
        );
        assert_eq!(prices.get("equipment:CHARM-A:epic"), Some(&8));
        assert_eq!(prices.get("equipment:CHARM-B:epic"), Some(&8));
        assert_eq!(prices.get("equipment:CHARM-UP:epic"), Some(&10));
        assert_eq!(prices.get("equipment:CHARM-THIN:epic"), Some(&6));
        assert_eq!(prices.get("equipment:CHARM-COL:epic"), Some(&6));
        assert_eq!(prices.get("equipment:CHARM-CRASH:epic"), Some(&5));

        assert!(!thin.contains("equipment:CHARM-A:epic"));
        assert!(!thin.contains("equipment:CHARM-B:epic"));
        assert!(!thin.contains("equipment:CHARM-UP:epic"));
        assert!(thin.contains("equipment:CHARM-THIN:epic"));
        assert!(thin.contains("equipment:CHARM-COL:epic"));
        assert!(thin.contains("equipment:CHARM-CRASH:epic"));

        // Raw lowest-only mode (cap = 0) stays untouched
        let (raw_prices, _) = cache.snapshot_valuation_quotes(1, 1_030_000, 10);
        assert_eq!(raw_prices.get("equipment:CHARM-A:epic"), Some(&6));
    }
}
