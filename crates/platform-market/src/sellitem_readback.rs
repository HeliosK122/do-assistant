use a3_market::community::{
    read_recent_market_sales_page, IncompleteMarketSaleEvent, SteamMarketSalesPage,
};
use a3_market::{
    is_supported_market_app_id, listing::currency_id, matches_order, read_listings,
    ExpectedListingOrder, SteamListingsReadResult, SteamMarketListingRecord,
    SteamMarketSoldRecord, SteamRequestGate,
};
use a3_proxy::ProxySpec;
use std::time::Duration;

pub(crate) const MATCH_CLOCK_SKEW_MS: i64 = 60_000;

/// Returns true when `page`'s observed event boundary covers the entire matching window
/// `[dispatch_ms - MATCH_CLOCK_SKEW_MS, +inf)`. Note that Valve's live SSR `/market/history`
/// returns page 1 (`truncated = !reached_history_end = true`) on 96%+ of accounts; as long as
/// page 1's oldest observed event is at or before `window_start_ms`, the dispatch window is covered.
pub(crate) fn sales_page_covers_through_dispatch(
    page: &SteamMarketSalesPage,
    dispatch_ms: i64,
) -> bool {
    if dispatch_ms <= 0 {
        return false;
    }
    if page.reached_history_end {
        return true;
    }
    let window_start_ms = dispatch_ms.saturating_sub(MATCH_CLOCK_SKEW_MS).max(0);
    match page.oldest_observed_event_ms {
        Some(oldest) if oldest > 0 => oldest <= window_start_ms,
        _ => false,
    }
}

/// Pure read-only Steam observation for an unknown/dispatched `sellitem` attempt.
/// Callers persist the resulting listing transition, optional `market_sales` row, and
/// matching `write_intents` settlement in ONE atomic SQLite transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadbackObservation {
    Active {
        listing_id: String,
    },
    AwaitingConfirmation {
        listing_id: String,
    },
    Sold {
        listing_id: String,
        sale: SteamMarketSoldRecord,
    },
    Unknown,
}

/// Shared decision for adopting or verifying a Steam `/market/mylistings/` entry.
/// For ID-less expectations (`expected.listing_id.is_none()`), adoption strictly requires a
/// complete snapshot (`snapshot.complete == true`), real `created_at > 0` covering the dispatch
/// window, exact quote match, and uniqueness (`matches.len() == 1`). Any compatible remote row
/// with missing/non-positive `created_at <= 0` yields `Incomplete` (never `Absent` or `Matched`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ListingAdoptionDecision<'a> {
    Matched(&'a SteamMarketListingRecord),
    Absent,
    Incomplete,
    Ambiguous(usize),
}

fn is_exact_unique_asset_match(row: &SteamMarketListingRecord, expected: &ExpectedListingOrder) -> bool {
    expected.amount == 1
        && !expected.asset_id.trim().is_empty()
        && row.assetid.trim() == expected.asset_id.trim()
        && matches_order(row, expected)
}

fn is_missing_timestamp_listing_candidate(
    row: &SteamMarketListingRecord,
    expected: &ExpectedListingOrder,
) -> bool {
    if row.created_at > 0 {
        return false;
    }
    // For unique non-stackable items (`amount == 1`) with an exact `assetid` + quote match,
    // allow direct adoption rather than stalling as `Incomplete` when Steam SSR omits `time_created`.
    if is_exact_unique_asset_match(row, expected) {
        return false;
    }
    let expected_asset_id = expected.asset_id.trim();
    if expected.hash.trim().is_empty() || expected_asset_id.is_empty() {
        return false;
    }
    // Check listed, confirmation, AND held listings whenever Steam omits `time_created`.
    if !matches!(row.state.as_str(), "listed" | "confirmation" | "held") {
        return false;
    }
    // Reject known-different asset_id immediately so an unrelated timestamp-less listing for
    // another asset with identical hash/price never blocks unique adoption of `expected`.
    let remote_asset_id = row.assetid.trim();
    if !remote_asset_id.is_empty() && remote_asset_id != expected_asset_id {
        return false;
    }
    if matches_order(row, expected) {
        return true;
    }
    let steam_ok = match row.steamid.as_deref() {
        Some(sid) if !sid.trim().is_empty() => sid.trim() == expected.steam_id,
        _ => true,
    };
    let cur_ok = currency_id(expected.currency).is_some()
        && currency_id(row.currency) == currency_id(expected.currency);
    steam_ok
        && is_supported_market_app_id(expected.app_id)
        && row.appid == i64::from(expected.app_id)
        && row.contextid == "2"
        && (!remote_asset_id.is_empty()
            || (row.hash == expected.hash && row.seller_fen == expected.seller_fen && cur_ok))
}

pub(crate) fn match_orders<'a>(
    rows: &'a [SteamMarketListingRecord],
    expected: &ExpectedListingOrder,
    after: i64,
    include_held: bool,
) -> Vec<&'a SteamMarketListingRecord> {
    if expected.hash.trim().is_empty() || expected.asset_id.trim().is_empty() {
        return Vec::new();
    }
    let has_exact_listing_id = expected
        .listing_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    rows.iter()
        .filter(|row| {
            let state_ok = matches!(row.state.as_str(), "listed" | "confirmation")
                || (include_held && row.state == "held");
            // Require a real timestamp covering the dispatch window unless matched by exact ACK
            // listing_id OR by exact unique `assetid` (AppID 5045040/2 `amount == 1`).
            let time_ok = has_exact_listing_id
                || (row.created_at > 0 && row.created_at >= after)
                || (row.created_at <= 0 && is_exact_unique_asset_match(row, expected));
            state_ok && time_ok && matches_order(row, expected)
        })
        .collect()
}

/// Shared unique-adoption decision over a `/market/mylistings/` snapshot.
/// Never adopts an ID-less listing from an incomplete or ambiguous snapshot, and never classifies
/// a compatible missing-timestamp (`created_at <= 0`) listing as `Absent`.
pub(crate) fn adopt_unique_listing_from_snapshot<'a>(
    snapshot: &'a SteamListingsReadResult,
    expected: &ExpectedListingOrder,
    after: i64,
    include_held: bool,
) -> ListingAdoptionDecision<'a> {
    let has_exact_listing_id = expected
        .listing_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if !has_exact_listing_id && !snapshot.complete {
        return ListingAdoptionDecision::Incomplete;
    }
    if !has_exact_listing_id
        && snapshot
            .listings
            .iter()
            .any(|row| is_missing_timestamp_listing_candidate(row, expected))
    {
        return ListingAdoptionDecision::Incomplete;
    }
    let matches = match_orders(&snapshot.listings, expected, after, include_held);
    match matches.len() {
        0 => {
            if snapshot.complete {
                ListingAdoptionDecision::Absent
            } else {
                ListingAdoptionDecision::Incomplete
            }
        }
        1 => ListingAdoptionDecision::Matched(matches[0]),
        n => ListingAdoptionDecision::Ambiguous(n),
    }
}

/// Returns true if an incomplete seller-side sale event cannot be ruled out as matching `expected`
/// within the dispatch window: every `Some(...)` field present on `ev` matches `expected`, while
/// `None` fields leave compatibility open (fail-closed).
pub(crate) fn incomplete_sale_compatible_with_expected(
    ev: &IncompleteMarketSaleEvent,
    expected: &ExpectedListingOrder,
    after_ms: Option<i64>,
) -> bool {
    if !ev.steam_id.trim().is_empty() && ev.steam_id.trim() != expected.steam_id {
        return false;
    }
    if let Some(ev_appid) = ev.appid {
        if ev_appid != i64::from(expected.app_id) {
            return false;
        }
    }
    if let (Some(exp_lid), Some(ev_lid)) = (
        expected
            .listing_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        ev.listing_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        // Exact listing_id match on the same authenticated account is immediately compatible
        // (fail-closed `InsufficientEvidence`), regardless of missing or contradictory
        // subordinate fields (`asset_id`, `market_hash_name`, `seller_fen`, etc.).
        return ev_lid == exp_lid;
    }
    let mut has_positive_discriminator = false;
    if let Some(ev_aid) = ev
        .asset_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if ev_aid != expected.asset_id {
            return false;
        }
        has_positive_discriminator = true;
    }
    if let Some(ev_hash) = ev
        .market_hash_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if ev_hash != expected.hash {
            return false;
        }
        has_positive_discriminator = true;
    }
    if !has_positive_discriminator {
        // Never allow an all-None malformed history row to wildcard-block every unrelated listing.
        return false;
    }
    if let Some(ev_amt) = ev.amount {
        if ev_amt != expected.amount {
            return false;
        }
    }
    if let Some(ev_cur) = ev.currency.and_then(currency_id) {
        if currency_id(expected.currency) != Some(ev_cur) {
            return false;
        }
    }
    if let Some(ev_sf) = ev.seller_fen {
        if i64::try_from(ev_sf).ok() != Some(expected.seller_fen) {
            return false;
        }
    }
    let expected_fee = expected
        .steam_fee_fen
        .saturating_add(expected.publisher_fee_fen);
    if let Some(ev_ff) = ev.fee_fen {
        if i64::try_from(ev_ff).ok() != Some(expected_fee) {
            return false;
        }
    }
    let expected_buyer = expected.seller_fen.saturating_add(expected_fee);
    if let Some(ev_bf) = ev.buyer_fen {
        if i64::try_from(ev_bf).ok() != Some(expected_buyer) {
            return false;
        }
    }
    if let (Some(ev_ts), Some(after)) = (ev.sold_at_ms.filter(|&t| t > 0), after_ms) {
        if ev_ts < after {
            return false;
        }
    }
    true
}

/// Checks whether `page.incomplete_seller_sales` holds any incomplete seller-side sale compatible
/// with a known `listing_id` (and optional `expected` order fingerprint).
pub(crate) fn has_compatible_incomplete_seller_sale_for_listing(
    page: &SteamMarketSalesPage,
    steam_id: &str,
    listing_id: &str,
    expected: Option<&ExpectedListingOrder>,
    after_ms: Option<i64>,
) -> bool {
    let trimmed_lid = listing_id.trim();
    if let Some(exp) = expected {
        return page.incomplete_seller_sales.iter().any(|ev| {
            if !ev.steam_id.trim().is_empty() && ev.steam_id.trim() != steam_id {
                return false;
            }
            if !trimmed_lid.is_empty() {
                if let Some(ev_lid) = ev
                    .listing_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return ev_lid == trimmed_lid;
                }
            }
            incomplete_sale_compatible_with_expected(ev, exp, after_ms)
        });
    }
    page.incomplete_seller_sales.iter().any(|ev| {
        if !ev.steam_id.trim().is_empty() && ev.steam_id.trim() != steam_id {
            return false;
        }
        if !trimmed_lid.is_empty() {
            if let Some(ev_lid) = ev
                .listing_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return ev_lid == trimmed_lid;
            }
            // Without `expected` order details, an incomplete sale lacking `listing_id` cannot
            // positively identify this listing.
            return false;
        }
        false
    })
}

pub(crate) fn match_sales<'a>(
    rows: &'a [SteamMarketSoldRecord],
    expected: &ExpectedListingOrder,
    after: i64,
) -> Vec<&'a SteamMarketSoldRecord> {
    if expected.hash.trim().is_empty() || expected.asset_id.trim().is_empty() {
        return Vec::new();
    }
    let Some(expected_cur) = currency_id(expected.currency) else {
        return Vec::new();
    };
    let expected_fee = expected
        .steam_fee_fen
        .saturating_add(expected.publisher_fee_fen);
    let expected_buyer = expected.seller_fen.saturating_add(expected_fee);
    rows.iter()
        .filter(|sale| {
            sale.steam_id == expected.steam_id
                && is_supported_market_app_id(expected.app_id)
                && sale.appid == i64::from(expected.app_id)
                && sale.asset_id == expected.asset_id
                && !sale.hash.trim().is_empty()
                && sale.hash == expected.hash
                && sale.amount == expected.amount
                && currency_id(sale.currency) == Some(expected_cur)
                && sale.seller_fen == expected.seller_fen
                && sale.fee_fen.is_none_or(|f| f == expected_fee)
                && sale.buyer_fen.is_none_or(|b| b == expected_buyer)
                && sale.sold_at_ms > 0
                && sale.sold_at_ms >= after
                && expected
                    .listing_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none_or(|id| sale.listing_id == id)
        })
        .collect()
}

/// Shared page-aware decision for recovering a Steam `/market/myhistory/` sale.
/// For ID-less recovery, strictly requires durable `dispatch_ms > 0`, full non-truncated page
/// coverage of the dispatch window, exact quote fields (`seller_fen`, `Some(fee_fen)`,
/// `Some(buyer_fen)`), real `sold_at_ms > 0`, and uniqueness (`matches.len() == 1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IdlessSaleDecision<'a> {
    UniqueMatch(&'a SteamMarketSoldRecord),
    Ambiguous(usize),
    AbsentCovered,
    InsufficientEvidence { reason: &'static str },
}

/// Evaluates an ID-less sale against a paginated `SteamMarketSalesPage`.
/// Never settles `UniqueMatch` or `AbsentCovered` when `dispatch_ms` is missing/non-positive,
/// when the page is truncated or omits part of the dispatch window, when any candidate sale lacks
/// `fee_fen`/`buyer_fen`/`sold_at_ms`, or when multiple sales match.
pub(crate) fn decide_idless_sale_from_page<'a>(
    page: &'a SteamMarketSalesPage,
    expected: &ExpectedListingOrder,
    dispatch_ms: Option<i64>,
) -> IdlessSaleDecision<'a> {
    let Some(dispatch_ms) = dispatch_ms.filter(|&d| d > 0) else {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "missing durable sell dispatch timestamp",
        };
    };
    if expected.hash.trim().is_empty() || expected.asset_id.trim().is_empty() {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "incomplete order fingerprint",
        };
    }
    let Some(expected_cur) = currency_id(expected.currency) else {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "unsupported order currency",
        };
    };
    if !sales_page_covers_through_dispatch(page, dispatch_ms) {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "myhistory page truncated or does not cover dispatch window",
        };
    }
    let after = dispatch_ms.saturating_sub(MATCH_CLOCK_SKEW_MS);
    let expected_fee = expected
        .steam_fee_fen
        .saturating_add(expected.publisher_fee_fen);
    let expected_buyer = expected.seller_fen.saturating_add(expected_fee);

    // Live Steam SSR `/market/history` omits `fee_fen` and `buyer_fen` on 100% of sales, so only
    // `sold_at_ms` and `hash` are required when checking for incomplete candidate sales.
    let has_incomplete_candidate = page.sales.iter().any(|sale| {
        let missing_required = sale.sold_at_ms <= 0 || sale.hash.trim().is_empty();
        missing_required
            && sale.steam_id == expected.steam_id
            && is_supported_market_app_id(expected.app_id)
            && sale.appid == i64::from(expected.app_id)
            && sale.asset_id == expected.asset_id
            && (sale.hash.trim().is_empty() || sale.hash == expected.hash)
            && sale.amount == expected.amount
            && currency_id(sale.currency) == Some(expected_cur)
            && sale.seller_fen == expected.seller_fen
            && sale.fee_fen.is_none_or(|f| f == expected_fee)
            && sale.buyer_fen.is_none_or(|b| b == expected_buyer)
            && (sale.sold_at_ms <= 0 || sale.sold_at_ms >= after)
    });
    if has_incomplete_candidate {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "candidate myhistory sale missing fee_fen, buyer_fen, hash, or sold_at_ms",
        };
    }

    // Partially decoded seller-side sale events (e.g. SSR rows missing `time_event` or
    // `market_hash_name`) that remain compatible with `expected` MUST prevent both
    // `AbsentCovered` and `UniqueMatch`.
    if page
        .incomplete_seller_sales
        .iter()
        .any(|ev| incomplete_sale_compatible_with_expected(ev, expected, Some(after)))
    {
        return IdlessSaleDecision::InsufficientEvidence {
            reason: "incomplete seller-side myhistory sale event compatible with expected order",
        };
    }

    let matches = match_sales(&page.sales, expected, after);
    match matches.len() {
        0 => IdlessSaleDecision::AbsentCovered,
        1 => IdlessSaleDecision::UniqueMatch(matches[0]),
        n => IdlessSaleDecision::Ambiguous(n),
    }
}

/// Evaluates a sale against a paginated `SteamMarketSalesPage`, preserving the exact ACK
/// `steam_listing_id` fast path when present and routing ID-less matching strictly through
/// `decide_idless_sale_from_page`.
pub(crate) fn decide_sale_from_page<'a>(
    page: &'a SteamMarketSalesPage,
    expected: &ExpectedListingOrder,
    dispatch_ms: Option<i64>,
) -> IdlessSaleDecision<'a> {
    if let Some(lid) = expected
        .listing_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let by_lid: Vec<_> = page
            .sales
            .iter()
            .filter(|s| s.steam_id == expected.steam_id && s.listing_id == lid)
            .collect();
        return match by_lid.len() {
            1 => IdlessSaleDecision::UniqueMatch(by_lid[0]),
            n if n > 1 => IdlessSaleDecision::Ambiguous(n),
            _ => match dispatch_ms.filter(|&d| d > 0) {
                Some(d) if sales_page_covers_through_dispatch(page, d) => {
                    let after = d.saturating_sub(MATCH_CLOCK_SKEW_MS);
                    if page.incomplete_seller_sales.iter().any(|ev| {
                        incomplete_sale_compatible_with_expected(ev, expected, Some(after))
                    }) {
                        IdlessSaleDecision::InsufficientEvidence {
                            reason: "incomplete seller-side myhistory sale event compatible with expected listing",
                        }
                    } else {
                        IdlessSaleDecision::AbsentCovered
                    }
                }
                Some(_) => IdlessSaleDecision::InsufficientEvidence {
                    reason: "myhistory page truncated or does not cover dispatch window",
                },
                None => IdlessSaleDecision::InsufficientEvidence {
                    reason: "missing durable sell dispatch timestamp",
                },
            },
        };
    }
    decide_idless_sale_from_page(page, expected, dispatch_ms)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InlineListingStep {
    Resolved(ReadbackObservation),
    CheckHistory,
    RetryLater,
    StopUnresolved,
}

/// Evaluates a single `/market/mylistings/` snapshot during inline `sellitem` readback.
/// - `Ambiguous` or `held` stops immediately with `StopUnresolved` (never falls through to history).
/// - `Incomplete` never falls through to ID-less history; exact ACK `steam_listing_id` may still
///   check history by primary key.
pub(crate) fn evaluate_inline_mylistings_step(
    snapshot: &SteamListingsReadResult,
    expected: &ExpectedListingOrder,
    dispatched_at_ms: i64,
) -> InlineListingStep {
    let has_exact_listing_id = expected
        .listing_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if !has_exact_listing_id && dispatched_at_ms <= 0 {
        return InlineListingStep::StopUnresolved;
    }
    let after = dispatched_at_ms.saturating_sub(MATCH_CLOCK_SKEW_MS);
    match adopt_unique_listing_from_snapshot(snapshot, expected, after, true) {
        ListingAdoptionDecision::Matched(row) => match row.state.as_str() {
            "listed" => InlineListingStep::Resolved(ReadbackObservation::Active {
                listing_id: row.listing_id.clone(),
            }),
            "confirmation" => {
                InlineListingStep::Resolved(ReadbackObservation::AwaitingConfirmation {
                    listing_id: row.listing_id.clone(),
                })
            }
            // Positive live `held` listing: never fall through to history or misclassify.
            _ => InlineListingStep::StopUnresolved,
        },
        ListingAdoptionDecision::Ambiguous(_) => InlineListingStep::StopUnresolved,
        ListingAdoptionDecision::Incomplete => {
            if has_exact_listing_id {
                InlineListingStep::CheckHistory
            } else {
                InlineListingStep::RetryLater
            }
        }
        ListingAdoptionDecision::Absent => InlineListingStep::CheckHistory,
    }
}

/// Pure read-only Steam readback for an unknown `sellitem` outcome while the same cookies and
/// `market.lock` are held. Performs ZERO ledger writes; absence returns `Unknown`.
pub async fn observe_unknown_sell(
    expected: &ExpectedListingOrder,
    dispatched_at_ms: i64,
    cookies: &str,
    proxy: &ProxySpec,
    gate: &SteamRequestGate,
    origin: Option<&str>,
) -> ReadbackObservation {
    if gate.snapshot().throttled {
        return ReadbackObservation::Unknown;
    }
    let has_exact_listing_id = expected
        .listing_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if !has_exact_listing_id && dispatched_at_ms <= 0 {
        return ReadbackObservation::Unknown;
    }
    let durable_dispatch_ms = (dispatched_at_ms > 0).then_some(dispatched_at_ms);
    tokio::time::timeout(Duration::from_secs(45), async {
        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            if gate.snapshot().throttled {
                break;
            }
            let step = match read_listings(&expected.steam_id, cookies, proxy, gate, origin).await {
                Ok(listings) => {
                    evaluate_inline_mylistings_step(&listings, expected, dispatched_at_ms)
                }
                Err(_) => {
                    if has_exact_listing_id {
                        InlineListingStep::CheckHistory
                    } else {
                        InlineListingStep::RetryLater
                    }
                }
            };
            match step {
                InlineListingStep::Resolved(obs) => return obs,
                InlineListingStep::StopUnresolved => return ReadbackObservation::Unknown,
                InlineListingStep::RetryLater => continue,
                InlineListingStep::CheckHistory => {}
            }
            if gate.snapshot().throttled {
                break;
            }
            if let Ok(sales_page) =
                read_recent_market_sales_page(&expected.steam_id, cookies, proxy, gate, origin)
                    .await
            {
                match decide_sale_from_page(&sales_page, expected, durable_dispatch_ms) {
                    IdlessSaleDecision::UniqueMatch(sale) => {
                        return ReadbackObservation::Sold {
                            listing_id: sale.listing_id.clone(),
                            sale: sale.clone(),
                        };
                    }
                    IdlessSaleDecision::Ambiguous(_) => {
                        return ReadbackObservation::Unknown;
                    }
                    IdlessSaleDecision::AbsentCovered
                    | IdlessSaleDecision::InsufficientEvidence { .. } => {}
                }
            }
        }
        ReadbackObservation::Unknown
    })
    .await
    .unwrap_or(ReadbackObservation::Unknown)
}

#[cfg(test)]
mod tests {
    use super::*;
    use a3_market::A3_STEAM_APP_ID;

    fn mk_listing(lid: &str, state: &str, created_at: i64) -> SteamMarketListingRecord {
        SteamMarketListingRecord {
            listing_id: lid.into(),
            state: state.into(),
            steamid: Some("76561198000000101".into()),
            appid: i64::from(A3_STEAM_APP_ID),
            contextid: "2".into(),
            assetid: "500001".into(),
            classid: "10".into(),
            instanceid: "0".into(),
            hash: "Superior Noxrea".into(),
            name: "Superior Noxrea".into(),
            created_at,
            amount: 1,
            seller_fen: 130,
            fee_fen: 20,
            currency: 23,
        }
    }

    fn mk_expected(listing_id: Option<&str>) -> ExpectedListingOrder {
        ExpectedListingOrder {
            app_id: A3_STEAM_APP_ID,
            steam_id: "76561198000000101".into(),
            asset_id: "500001".into(),
            hash: "Superior Noxrea".into(),
            amount: 1,
            seller_fen: 130,
            steam_fee_fen: 7,
            publisher_fee_fen: 13,
            currency: 23,
            listing_id: listing_id.map(String::from),
        }
    }

    #[test]
    fn adopt_unique_listing_requires_complete_snapshot_real_timestamp_and_preserves_ack_id() {
        let dispatch_ms = 1_770_000_100_000i64;
        let after = dispatch_ms - 60_000;

        // 1. Incomplete snapshot MUST NEVER adopt an ID-less listing even with 1 match.
        let incomplete_snap = SteamListingsReadResult {
            steam_id: "76561198000000101".into(),
            listings: vec![mk_listing("90001", "confirmation", dispatch_ms)],
            total: 2,
            pages: 1,
            complete: false,
            checked_at: dispatch_ms + 1_000,
        };
        assert_eq!(
            adopt_unique_listing_from_snapshot(&incomplete_snap, &mk_expected(None), after, false),
            ListingAdoptionDecision::Incomplete
        );

        // 2. Complete snapshot with `created_at == 0` and exact unique `assetid` (AppID 5045040/2
        //    `amount == 1`) adopts cleanly across `listed`, `confirmation`, and `held`; stackable
        //    (`amount > 1`) zero-timestamp rows still stay `Incomplete`.
        for st in ["listed", "confirmation", "held"] {
            let zero_ts_snap = SteamListingsReadResult {
                steam_id: "76561198000000101".into(),
                listings: vec![mk_listing("90001", st, 0)],
                total: 1,
                pages: 1,
                complete: true,
                checked_at: dispatch_ms + 1_000,
            };
            assert!(
                matches!(
                    adopt_unique_listing_from_snapshot(&zero_ts_snap, &mk_expected(None), after, true),
                    ListingAdoptionDecision::Matched(r) if r.listing_id == "90001"
                ),
                "unique exact-assetid zero-timestamp {st} listing should adopt cleanly"
            );
            let mut stack_exp = mk_expected(None);
            stack_exp.amount = 2;
            let mut stack_row = mk_listing("90001", st, 0);
            stack_row.amount = 2;
            let stack_snap = SteamListingsReadResult {
                listings: vec![stack_row],
                ..zero_ts_snap.clone()
            };
            assert_eq!(
                adopt_unique_listing_from_snapshot(&stack_snap, &stack_exp, after, true),
                ListingAdoptionDecision::Incomplete,
                "stackable zero-timestamp {st} listing MUST stay Incomplete"
            );
        }
        // Two matching rows for the same asset yield Ambiguous (never adopted).
        let mixed_zero_ts_snap = SteamListingsReadResult {
            steam_id: "76561198000000101".into(),
            listings: vec![
                mk_listing("90001", "confirmation", dispatch_ms),
                mk_listing("90002", "held", 0),
            ],
            total: 2,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 1_000,
        };
        assert_eq!(
            adopt_unique_listing_from_snapshot(&mixed_zero_ts_snap, &mk_expected(None), after, true),
            ListingAdoptionDecision::Ambiguous(2)
        );
        let _ = (mixed_zero_ts_snap, after);

        // 3. Complete snapshot with 2 matching ID-less listings MUST return Ambiguous(2).
        let ambig_snap = SteamListingsReadResult {
            steam_id: "76561198000000101".into(),
            listings: vec![
                mk_listing("90001", "confirmation", dispatch_ms),
                mk_listing("90002", "confirmation", dispatch_ms + 1_000),
            ],
            total: 2,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 2_000,
        };
        assert_eq!(
            adopt_unique_listing_from_snapshot(&ambig_snap, &mk_expected(None), after, false),
            ListingAdoptionDecision::Ambiguous(2)
        );

        // 4. Complete snapshot with 1 matching fresh listing adopts uniquely.
        let unique_snap = SteamListingsReadResult {
            steam_id: "76561198000000101".into(),
            listings: vec![mk_listing("90001", "confirmation", dispatch_ms)],
            total: 1,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 2_000,
        };
        assert!(matches!(
            adopt_unique_listing_from_snapshot(&unique_snap, &mk_expected(None), after, false),
            ListingAdoptionDecision::Matched(r) if r.listing_id == "90001"
        ));

        // 5. Exact ACK listing_id selects ONLY that exact ID (even if another listing appears first
        //    or `created_at == 0`) and NEVER adopts a different listing ID.
        let ack_expected = mk_expected(Some("90002"));
        assert!(matches!(
            adopt_unique_listing_from_snapshot(&ambig_snap, &ack_expected, after, false),
            ListingAdoptionDecision::Matched(r) if r.listing_id == "90002"
        ));
        let ack_zero_ts_snap = SteamListingsReadResult {
            steam_id: "76561198000000101".into(),
            listings: vec![mk_listing("90002", "listed", 0)],
            total: 1,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 2_000,
        };
        assert!(matches!(
            adopt_unique_listing_from_snapshot(&ack_zero_ts_snap, &ack_expected, after, false),
            ListingAdoptionDecision::Matched(r) if r.listing_id == "90002"
        ));
        assert_eq!(
            adopt_unique_listing_from_snapshot(&unique_snap, &ack_expected, after, false),
            ListingAdoptionDecision::Absent
        );
    }

    #[test]
    fn match_sales_enforces_exact_dispatched_quote_and_rejects_inflated_seller_fen() {
        let dispatch_ms = 1_770_000_100_000i64;
        let after = dispatch_ms - 60_000;
        let expected = mk_expected(None);

        let mk_sale = |lid: &str, seller: i64, fee: Option<i64>, buyer: Option<i64>, sold_at: i64| {
            SteamMarketSoldRecord {
                steam_id: "76561198000000101".into(),
                appid: i64::from(A3_STEAM_APP_ID),
                purchase_id: format!("p-{lid}"),
                listing_id: lid.into(),
                asset_id: "500001".into(),
                hash: "Superior Noxrea".into(),
                amount: 1,
                currency: 23,
                seller_fen: seller,
                fee_fen: fee,
                buyer_fen: buyer,
                sold_at_ms: sold_at,
                funds_held: false,
            }
        };

        let exact = mk_sale("91001", 130, Some(20), Some(150), dispatch_ms + 500);
        let inflated = mk_sale("91002", 180, Some(20), Some(200), dispatch_ms + 500);
        let wrong_fee = mk_sale("91003", 130, Some(25), Some(155), dispatch_ms + 500);
        let wrong_buyer = mk_sale("91004", 130, Some(20), Some(160), dispatch_ms + 500);
        let zero_ts = mk_sale("91005", 130, Some(20), Some(150), 0);
        let none_fee = mk_sale("91006", 130, None, Some(150), dispatch_ms + 500);
        let none_buyer = mk_sale("91007", 130, Some(20), None, dispatch_ms + 500);

        let sales = [exact, inflated, wrong_fee, wrong_buyer, zero_ts, none_fee, none_buyer];
        let matched = match_sales(&sales, &expected, after);
        // Live Steam SSR omits fee_fen/buyer_fen -> exact + none_fee + none_buyer match; inflated,
        // wrong_fee, wrong_buyer, and zero_ts are rejected.
        assert_eq!(matched.len(), 3);
        assert_eq!(matched[0].listing_id, "91001");
        assert_eq!(matched[1].listing_id, "91006");
        assert_eq!(matched[2].listing_id, "91007");
    }

    #[test]
    fn decide_idless_sale_from_page_enforces_dispatch_coverage_quote_and_uniqueness() {
        let dispatch_ms = 1_770_000_100_000i64;
        let expected_idless = mk_expected(None);

        let mk_sale = |lid: &str, fee: Option<i64>, buyer: Option<i64>, sold_at: i64| {
            SteamMarketSoldRecord {
                steam_id: "76561198000000101".into(),
                appid: i64::from(A3_STEAM_APP_ID),
                purchase_id: format!("p-{lid}"),
                listing_id: lid.into(),
                asset_id: "500001".into(),
                hash: "Superior Noxrea".into(),
                amount: 1,
                currency: 23,
                seller_fen: 130,
                fee_fen: fee,
                buyer_fen: buyer,
                sold_at_ms: sold_at,
                funds_held: false,
            }
        };
        let mk_page = |sales: Vec<SteamMarketSoldRecord>,
                       truncated: bool,
                       reached_end: bool,
                       oldest: Option<i64>| SteamMarketSalesPage {
            sales,
            incomplete_seller_sales: Vec::new(),
            raw_events_seen: 1,
            total_count: Some(if truncated { 50 } else { 1 }),
            reached_history_end: reached_end,
            truncated,
            oldest_observed_event_ms: oldest,
            newest_observed_event_ms: Some(dispatch_ms + 500),
            source: "legacy_myhistory".into(),
        };

        let exact = mk_sale("92001", Some(20), Some(150), dispatch_ms + 500);
        let exact2 = mk_sale("92002", Some(20), Some(150), dispatch_ms + 900);
        let none_fee = mk_sale("92003", None, Some(150), dispatch_ms + 500);
        let none_buyer = mk_sale("92004", Some(20), None, dispatch_ms + 500);

        // 1. Missing or non-positive dispatch_ms MUST stay unresolved (`InsufficientEvidence`).
        let full_exact_page = mk_page(vec![exact.clone()], false, true, Some(dispatch_ms + 500));
        assert!(matches!(
            decide_idless_sale_from_page(&full_exact_page, &expected_idless, None),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));
        assert!(matches!(
            decide_idless_sale_from_page(&full_exact_page, &expected_idless, Some(0)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));

        // 2. Page 1 of SSR history (`truncated = true, reached_end = false`) whose oldest observed
        //    event covers `[dispatch_ms - 60s, +inf)` settles cleanly as `UniqueMatch`!
        let covered_ssr_page = mk_page(vec![exact.clone()], true, false, Some(dispatch_ms - 120_000));
        assert!(matches!(
            decide_idless_sale_from_page(&covered_ssr_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92001"
        ));

        // 3. Page whose oldest event does NOT cover `[dispatch_ms - 60s, +inf)`
        //    MUST NOT settle ID-less sale.
        let partial_window_page =
            mk_page(vec![exact.clone()], false, false, Some(dispatch_ms - 10_000));
        assert!(matches!(
            decide_idless_sale_from_page(&partial_window_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));

        // 4. Live SSR sales omitting `fee_fen` or `buyer_fen` still settle `UniqueMatch` when
        //    `(steam_id, asset_id, hash, amount, currency, seller_fen, sold_at_ms)` match uniquely.
        let none_fee_page = mk_page(vec![none_fee], false, true, Some(dispatch_ms + 500));
        assert!(matches!(
            decide_idless_sale_from_page(&none_fee_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92003"
        ));
        let none_buyer_page = mk_page(vec![none_buyer], false, true, Some(dispatch_ms + 500));
        assert!(matches!(
            decide_idless_sale_from_page(&none_buyer_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92004"
        ));

        // 5. Multiple matching sales MUST return `Ambiguous(2)`.
        let ambig_page = mk_page(vec![exact.clone(), exact2], false, true, Some(dispatch_ms + 500));
        assert_eq!(
            decide_idless_sale_from_page(&ambig_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::Ambiguous(2)
        );

        // 6. Full covered page with 1 exact sale settles `UniqueMatch`.
        assert!(matches!(
            decide_idless_sale_from_page(&full_exact_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92001"
        ));

        // 7. Full covered page with 0 matches returns `AbsentCovered`.
        let empty_covered_page = mk_page(Vec::new(), false, true, None);
        assert_eq!(
            decide_idless_sale_from_page(&empty_covered_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::AbsentCovered
        );

        // 8. Exact ACK `steam_listing_id` path is preserved even on truncated / SSR-style pages.
        let ack_expected = mk_expected(Some("92001"));
        assert!(matches!(
            decide_sale_from_page(&covered_ssr_page, &ack_expected, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92001"
        ));
        let ssr_ack_sale = mk_sale("92001", None, None, dispatch_ms + 500);
        let ssr_page = mk_page(vec![ssr_ack_sale], true, false, Some(dispatch_ms + 500));
        assert!(matches!(
            decide_sale_from_page(&ssr_page, &ack_expected, Some(dispatch_ms)),
            IdlessSaleDecision::UniqueMatch(s) if s.listing_id == "92001"
        ));
    }

    #[test]
    fn ssr_incomplete_seller_sale_never_becomes_absent_covered() {
        use a3_market::community::parse_ssr_history_sales_page_from_route_data;
        use serde_json::json;

        let sid = "76561198000000101";
        let dispatch_ms = 1_770_000_100_000i64;
        let dispatch_sec = dispatch_ms / 1000;
        let expected_idless = mk_expected(None);

        let mk_ssr = |events: Vec<serde_json::Value>| -> String {
            let qd = serde_json::to_string(&json!({
                "queries": [{
                    "queryKey": ["history"],
                    "state": {
                        "data": {
                            "pages": [{
                                "eResult": 1,
                                "more_items": false,
                                "events": events
                            }]
                        }
                    }
                }]
            }))
            .unwrap();
            format!(
                "{}\n{}\n",
                json!({ "steamid": sid, "eresult": 1 }),
                json!({ "queryData": qd })
            )
        };

        // Case 1: Seller-side SSR sale (`event_type == 3`) missing/zero `time_event` ->
        // MUST record in `incomplete_seller_sales` and return `InsufficientEvidence` (NEVER `AbsentCovered`!).
        let missing_ts_body = mk_ssr(vec![json!({
            "event_type": 3,
            "time_event": 0,
            "listing": {
                "listingid": "94001",
                "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1", "market_hash_name": "Superior Noxrea" }
            },
            "purchase": {
                "purchaseid": "84001",
                "received_amount": 130,
                "received_currencyid": 2023
            }
        })]);
        let missing_ts_page = parse_ssr_history_sales_page_from_route_data(&missing_ts_body, sid).unwrap();
        assert!(missing_ts_page.sales.is_empty());
        assert!(!missing_ts_page.truncated);
        assert!(missing_ts_page.reached_history_end);
        assert_eq!(missing_ts_page.incomplete_seller_sales.len(), 1);
        assert!(matches!(
            decide_idless_sale_from_page(&missing_ts_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));
        // Exact ACK listing_id MUST also return `InsufficientEvidence` (not `AbsentCovered`).
        assert!(matches!(
            decide_sale_from_page(&missing_ts_page, &mk_expected(Some("94001")), Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));

        // Case 2: Seller-side SSR sale with empty `market_hash_name` -> `InsufficientEvidence`.
        let missing_hash_body = mk_ssr(vec![json!({
            "event_type": 3,
            "time_event": dispatch_sec + 5,
            "listing": {
                "listingid": "94002",
                "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1", "market_hash_name": "" }
            },
            "purchase": {
                "purchaseid": "84002",
                "received_amount": 130,
                "received_currencyid": 2023
            }
        })]);
        let missing_hash_page =
            parse_ssr_history_sales_page_from_route_data(&missing_hash_body, sid).unwrap();
        assert!(missing_hash_page.sales.is_empty());
        assert_eq!(missing_hash_page.incomplete_seller_sales.len(), 1);
        assert!(matches!(
            decide_idless_sale_from_page(&missing_hash_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));

        // Case 3: Seller-side SSR sale missing `received_amount` (incomplete price) -> `InsufficientEvidence`.
        let missing_price_body = mk_ssr(vec![json!({
            "event_type": 3,
            "time_event": dispatch_sec + 5,
            "listing": {
                "listingid": "94003",
                "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1", "market_hash_name": "Superior Noxrea" }
            },
            "purchase": {
                "purchaseid": "84003",
                "received_currencyid": 2023
            }
        })]);
        let missing_price_page =
            parse_ssr_history_sales_page_from_route_data(&missing_price_body, sid).unwrap();
        assert_eq!(missing_price_page.incomplete_seller_sales.len(), 1);
        assert!(matches!(
            decide_idless_sale_from_page(&missing_price_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));

        // Case 4: Incompatible incomplete seller-side SSR sale (different asset_id) does NOT
        // falsely block `AbsentCovered` for our asset `500001`.
        let other_asset_body = mk_ssr(vec![json!({
            "event_type": 3,
            "time_event": 0,
            "listing": {
                "listingid": "94004",
                "asset": { "appid": 5045040, "contextid": "2", "id": "999999", "amount": "1", "market_hash_name": "Other Item" }
            },
            "purchase": {
                "purchaseid": "84004",
                "received_amount": 999,
                "received_currencyid": 2023
            }
        })]);
        let other_asset_page =
            parse_ssr_history_sales_page_from_route_data(&other_asset_body, sid).unwrap();
        assert_eq!(other_asset_page.incomplete_seller_sales.len(), 1);
        assert_eq!(
            decide_idless_sale_from_page(&other_asset_page, &expected_idless, Some(dispatch_ms)),
            IdlessSaleDecision::AbsentCovered
        );
    }

    #[tokio::test]
    async fn inline_observe_unknown_sell_stops_on_ambiguous_mylistings_and_refuses_truncated_history() {
        use serde_json::json;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dispatch_ms = 1_770_000_100_000i64;
        let dispatch_sec = dispatch_ms / 1000;
        let expected = mk_expected(None);
        let sid = expected.steam_id.clone();

        // Pure helper checks: Ambiguous and Held stop immediately; ID-less Incomplete never checks history.
        let ambig_snap = SteamListingsReadResult {
            steam_id: sid.clone(),
            listings: vec![
                mk_listing("93001", "listed", dispatch_ms),
                mk_listing("93002", "listed", dispatch_ms + 1_000),
            ],
            total: 2,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 2_000,
        };
        assert_eq!(
            evaluate_inline_mylistings_step(&ambig_snap, &expected, dispatch_ms),
            InlineListingStep::StopUnresolved
        );
        let incomplete_snap = SteamListingsReadResult {
            steam_id: sid.clone(),
            listings: Vec::new(),
            total: 5,
            pages: 1,
            complete: false,
            checked_at: dispatch_ms + 2_000,
        };
        assert_eq!(
            evaluate_inline_mylistings_step(&incomplete_snap, &expected, dispatch_ms),
            InlineListingStep::RetryLater
        );

        // Mode 0: ambiguous mylistings + complete matching myhistory -> MUST return Unknown with 0 history calls.
        // Mode 1: empty complete mylistings + truncated matching myhistory -> MUST return Unknown.
        // Mode 2: empty complete mylistings + complete matching myhistory -> MUST return Sold.
        let mode = Arc::new(AtomicUsize::new(0));
        let history_hits = Arc::new(AtomicUsize::new(0));
        let mode_srv = Arc::clone(&mode);
        let history_srv = Arc::clone(&history_hits);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        let sid_srv = sid.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mode_req = Arc::clone(&mode_srv);
                let history_req = Arc::clone(&history_srv);
                let sid_req = sid_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let m = mode_req.load(Ordering::SeqCst);
                    let body = if path.starts_with("/market/mylistings/") {
                        if m == 0 {
                            json!({
                                "success": true,
                                "start": 0,
                                "pagesize": 100,
                                "total_count": 2,
                                "listings": [
                                    {
                                        "listingid": "93001",
                                        "steamid_lister": sid_req,
                                        "price": 130,
                                        "fee": 20,
                                        "currencyid": 2023,
                                        "time_created": dispatch_sec,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                    },
                                    {
                                        "listingid": "93002",
                                        "steamid_lister": sid_req,
                                        "price": 130,
                                        "fee": 20,
                                        "currencyid": 2023,
                                        "time_created": dispatch_sec + 1,
                                        "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1", "market_hash_name": "Superior Noxrea" }
                                    }
                                ],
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
                                "listings_to_confirm": [],
                                "listings_on_hold": []
                            })
                            .to_string()
                        }
                    } else if path.starts_with("/market/myhistory/") {
                        history_req.fetch_add(1, Ordering::SeqCst);
                        let total_count = if m == 1 { 50 } else { 1 };
                        json!({
                            "success": true,
                            "start": 0,
                            "pagesize": 100,
                            "total_count": total_count,
                            "events": [{
                                "event_type": 3,
                                "listingid": "93099",
                                "purchaseid": "993099",
                                "time_event": dispatch_sec + 5
                            }],
                            "listings": {
                                "93099": {
                                    "listingid": "93099",
                                    "steamid_lister": sid_req,
                                    "currencyid": 2023,
                                    "price": 130,
                                    "fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1" }
                                }
                            },
                            "purchases": {
                                "93099_993099": {
                                    "listingid": "93099",
                                    "purchaseid": "993099",
                                    "time_sold": dispatch_sec + 5,
                                    "steamid_purchaser": "76561198999999999",
                                    "currencyid": 2023,
                                    "received_currencyid": 2023,
                                    "received_amount": 130,
                                    "paid_amount": 130,
                                    "paid_fee": 20,
                                    "asset": { "appid": 5045040, "contextid": "2", "id": "500001", "amount": "1" }
                                }
                            },
                            "assets": {
                                "5045040": { "2": { "500001": { "id": "500001", "market_hash_name": "Superior Noxrea" } } }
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

        let gate = SteamRequestGate::new(0, 0, 0, 5_000);
        let cookies = format!("sessionid=abc; steamLoginSecure={sid}%7C%7Ctok");

        // Mode 0: Ambiguous mylistings stops immediately without calling myhistory.
        let obs_ambig = observe_unknown_sell(
            &expected,
            dispatch_ms,
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await;
        assert_eq!(obs_ambig, ReadbackObservation::Unknown);
        assert_eq!(
            history_hits.load(Ordering::SeqCst),
            0,
            "inline recovery must NOT fall through to myhistory after Ambiguous mylistings"
        );

        // Mode 1: Truncated myhistory page refuses ID-less sale settlement.
        mode.store(1, Ordering::SeqCst);
        let obs_trunc = observe_unknown_sell(
            &expected,
            dispatch_ms,
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await;
        assert_eq!(obs_trunc, ReadbackObservation::Unknown);
        assert!(history_hits.load(Ordering::SeqCst) >= 1);

        // Mode 2: Non-truncated complete myhistory page settles unique matching sale.
        mode.store(2, Ordering::SeqCst);
        let obs_ok = observe_unknown_sell(
            &expected,
            dispatch_ms,
            &cookies,
            &ProxySpec::Direct,
            &gate,
            Some(&origin),
        )
        .await;
        assert!(matches!(
            obs_ok,
            ReadbackObservation::Sold { ref listing_id, .. } if listing_id == "93099"
        ));

        srv.abort();
    }

    #[test]
    fn exact_ack_listing_id_incomplete_sale_returns_insufficient_evidence_despite_differing_subfields() {
        use a3_market::community::parse_myhistory_sales_page_with_boundary;
        use serde_json::json;

        let sid = "76561198000000101";
        let dispatch_ms = 1_770_000_100_000i64;
        let dispatch_sec = dispatch_ms / 1000;
        let ack_expected = mk_expected(Some("95001"));

        // 1. Direct contradictory subordinate fields (different asset_id, hash, seller_fen, old timestamp)
        //    with exact matching ACK listing_id on the same authenticated account -> MUST return
        //    InsufficientEvidence (NEVER AbsentCovered) in both decide_sale_from_page and Phase 0A helper!
        let contradictory_page = SteamMarketSalesPage {
            sales: Vec::new(),
            incomplete_seller_sales: vec![IncompleteMarketSaleEvent {
                steam_id: sid.into(),
                appid: Some(i64::from(A3_STEAM_APP_ID)),
                listing_id: Some("95001".into()),
                asset_id: Some("999999".into()),
                market_hash_name: Some("Contradictory Item".into()),
                amount: Some(9),
                currency: Some(1),
                seller_fen: Some(9999),
                fee_fen: Some(999),
                buyer_fen: Some(10998),
                sold_at_ms: Some(dispatch_ms - 500_000),
            }],
            raw_events_seen: 1,
            total_count: Some(1),
            reached_history_end: true,
            truncated: false,
            oldest_observed_event_ms: Some(dispatch_ms - 500_000),
            newest_observed_event_ms: Some(dispatch_ms - 500_000),
            source: "legacy_myhistory".into(),
        };
        assert!(
            matches!(
                decide_sale_from_page(&contradictory_page, &ack_expected, Some(dispatch_ms)),
                IdlessSaleDecision::InsufficientEvidence { .. }
            ),
            "exact ACK listing_id match on IncompleteMarketSaleEvent must NEVER become AbsentCovered"
        );
        assert!(
            has_compatible_incomplete_seller_sale_for_listing(
                &contradictory_page,
                sid,
                "95001",
                Some(&ack_expected),
                Some(dispatch_ms - 60_000),
            ),
            "Phase 0A exact-ID check must treat matching listing_id incomplete sale as compatible"
        );

        // 2. End-to-end legacy parser where seller listing omits asset.id and purchase.asset.id
        //    carries a different buyer asset_id -> must NOT return AbsentCovered for either ACK or ID-less!
        let legacy_json = json!({
            "success": true,
            "start": 0,
            "pagesize": 100,
            "total_count": 1,
            "events": [
                { "listingid": "95001", "purchaseid": "85001", "event_type": 3, "time_event": dispatch_sec + 5 }
            ],
            "listings": {
                "95001": {
                    "listingid": "95001",
                    "steamid_lister": sid,
                    "currencyid": 2023,
                    "price": 130,
                    "fee": 20,
                    "asset": { "appid": 5045040, "contextid": "2", "amount": "1", "market_hash_name": "Superior Noxrea" }
                }
            },
            "purchases": {
                "95001_85001": {
                    "listingid": "95001",
                    "purchaseid": "85001",
                    "steamid_purchaser": "76561198999999999",
                    "time_sold": dispatch_sec + 5,
                    "received_amount": 130,
                    "received_currencyid": 2023,
                    "currencyid": 2023,
                    "paid_amount": 130,
                    "paid_fee": 20,
                    "asset": { "appid": 5045040, "contextid": "2", "id": "888888", "amount": "1" }
                }
            }
        });
        let legacy_page = parse_myhistory_sales_page_with_boundary(&legacy_json, sid).unwrap();
        assert!(legacy_page.sales.is_empty());
        assert_eq!(legacy_page.incomplete_seller_sales.len(), 1);
        assert_eq!(legacy_page.incomplete_seller_sales[0].asset_id, None);
        assert!(matches!(
            decide_sale_from_page(&legacy_page, &ack_expected, Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));
        assert!(matches!(
            decide_idless_sale_from_page(&legacy_page, &mk_expected(None), Some(dispatch_ms)),
            IdlessSaleDecision::InsufficientEvidence { .. }
        ));
    }

    #[test]
    fn unrelated_timestamp_less_held_asset_does_not_block_unique_adoption_of_expected_asset() {
        let dispatch_ms = 1_770_000_100_000i64;
        let after = dispatch_ms - 60_000;
        let expected_a = mk_expected(None); // asset_id = "500001", hash = "Superior Noxrea", seller_fen = 130, currency = 23

        let listing_a = mk_listing("96001", "confirmation", dispatch_ms);
        let mut listing_b_held_no_ts = mk_listing("96002", "held", 0);
        listing_b_held_no_ts.assetid = "500002".into(); // Different asset, identical hash/price/currency!

        let snap = SteamListingsReadResult {
            steam_id: expected_a.steam_id.clone(),
            listings: vec![listing_b_held_no_ts, listing_a],
            total: 2,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 1_000,
        };
        assert!(
            matches!(
                adopt_unique_listing_from_snapshot(&snap, &expected_a, after, true),
                ListingAdoptionDecision::Matched(r) if r.listing_id == "96001" && r.assetid == "500001"
            ),
            "unrelated timestamp-less held asset B with known different asset_id must NOT block unique adoption of asset A"
        );

        // When remote asset_id is empty/unavailable, identical hash+price+currency MUST still fail-closed Incomplete.
        let mut listing_unknown_asset_no_ts = mk_listing("96003", "held", 0);
        listing_unknown_asset_no_ts.assetid = "".into();
        let snap_unknown_asset = SteamListingsReadResult {
            steam_id: expected_a.steam_id.clone(),
            listings: vec![
                listing_unknown_asset_no_ts,
                mk_listing("96001", "confirmation", dispatch_ms),
            ],
            total: 2,
            pages: 1,
            complete: true,
            checked_at: dispatch_ms + 1_000,
        };
        assert_eq!(
            adopt_unique_listing_from_snapshot(&snap_unknown_asset, &expected_a, after, true),
            ListingAdoptionDecision::Incomplete,
            "missing remote asset_id on timestamp-less row with matching hash/price/currency must remain Incomplete"
        );
    }

    #[test]
    fn cross_appid_myhistory_sales_and_incomplete_events_stay_isolated() {
        let dispatch_ms = 1_770_000_100_000i64;
        let after = dispatch_ms - 60_000;
        let expected_a3 = mk_expected(None);

        // Same asset_id, hash, price, currency, and timestamp — but from BoS (5367810)!
        let bos_sale = SteamMarketSoldRecord {
            steam_id: expected_a3.steam_id.clone(),
            appid: i64::from(a3_market::BOS_STEAM_APP_ID),
            purchase_id: "p-bos-1".into(),
            listing_id: "980001".into(),
            asset_id: expected_a3.asset_id.clone(),
            hash: expected_a3.hash.clone(),
            amount: 1,
            currency: 23,
            seller_fen: 130,
            fee_fen: Some(20),
            buyer_fen: Some(150),
            sold_at_ms: dispatch_ms + 1_000,
            funds_held: false,
        };
        let bos_incomplete = IncompleteMarketSaleEvent {
            steam_id: expected_a3.steam_id.clone(),
            appid: Some(i64::from(a3_market::BOS_STEAM_APP_ID)),
            listing_id: None,
            asset_id: Some(expected_a3.asset_id.clone()),
            market_hash_name: Some(expected_a3.hash.clone()),
            amount: Some(1),
            currency: Some(23),
            seller_fen: Some(130),
            fee_fen: Some(20),
            buyer_fen: Some(150),
            sold_at_ms: None,
        };

        // Must NOT match A3 expected order AND must NOT block A3 AbsentCovered decision!
        assert!(match_sales(&[bos_sale.clone()], &expected_a3, after).is_empty());
        assert!(!incomplete_sale_compatible_with_expected(
            &bos_incomplete,
            &expected_a3,
            Some(after),
        ));
        let page = SteamMarketSalesPage {
            sales: vec![bos_sale.clone()],
            incomplete_seller_sales: vec![bos_incomplete.clone()],
            raw_events_seen: 2,
            total_count: Some(2),
            reached_history_end: true,
            truncated: false,
            oldest_observed_event_ms: Some(dispatch_ms - 120_000),
            ..Default::default()
        };
        assert_eq!(
            decide_idless_sale_from_page(&page, &expected_a3, Some(dispatch_ms)),
            IdlessSaleDecision::AbsentCovered
        );

        // And the exact same sale DOES match when expected.app_id == BOS_STEAM_APP_ID!
        let mut expected_bos = expected_a3;
        expected_bos.app_id = a3_market::BOS_STEAM_APP_ID;
        assert_eq!(match_sales(&[bos_sale], &expected_bos, after).len(), 1);
        assert!(incomplete_sale_compatible_with_expected(
            &bos_incomplete,
            &expected_bos,
            Some(after),
        ));
    }
}
