use crate::pool_import::{
    account_ledger_path_for_mode, canonicalize_account_identity, guard_data_dir,
};
use a3_ledger::OperatorResolution;
use a3_market::SharedPriceCache;
use a3_proxy::clash::{
    discover_local_clash_source, parse_clash_config, ParsedClashDocument, ParsedClashNode,
};
use a3_proxy::ProxySpec;
use a3_steam::SteamAccountNetworkProfile;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const LOOPBACK_MARKET_PRICES_DB_FILENAME: &str = "loopback-market-prices.sqlite";
pub const PRICE_SCAN_LOCK_FILENAME: &str = "price-scan.lock";

const BASELINE_MAX_FUTURE_SKEW_MS: i64 = 5_000;
pub const MAX_MASTERY_PURCHASES_PER_CYCLE_LIMIT: u32 = 50;
pub const MAX_PUSH_STALL_CYCLES_LIMIT: u32 = 50;
pub const MAX_MARKET_PRICE_ANCHOR_KEY_LEN: usize = 128;
pub const MAX_CYCLES_LIMIT: u32 = 1000;
pub const MIN_RECONCILE_INTERVAL_SECS: u64 = 30;
pub const MAX_RECONCILE_INTERVAL_SECS: u64 = 300;
pub const MAX_STAGE_PER_DIFFICULTY: u32 = 11;
pub const DIFFICULTY_ORDER: [&str; 5] = ["normal", "hero", "nightmare", "abyss", "chaos"];

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn market_prices_db_path(data_dir: &Path, loopback_mode: bool) -> PathBuf {
    if loopback_mode {
        data_dir.join(LOOPBACK_MARKET_PRICES_DB_FILENAME)
    } else {
        data_dir.join(a3_market::MARKET_PRICES_DB_FILENAME)
    }
}

pub fn market_prices_db_path_for_app(data_dir: &Path, app_id: u32, loopback_mode: bool) -> PathBuf {
    if app_id == a3_market::A3_STEAM_APP_ID {
        market_prices_db_path(data_dir, loopback_mode)
    } else if loopback_mode {
        data_dir.join(format!("loopback-market-prices-{app_id}.sqlite"))
    } else {
        data_dir.join(a3_market::market_prices_db_filename_for_app(app_id))
    }
}

pub fn session_ledger_path(data_dir: &Path) -> PathBuf {
    data_dir.join("session-ledger.sqlite")
}

pub fn check_regular_db_file(db_path: &Path) -> std::result::Result<bool, String> {
    match std::fs::symlink_metadata(db_path) {
        Ok(meta) => {
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(format!(
                    "refusing to read symlink market price database: {}",
                    db_path.display()
                ));
            }
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
                if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    return Err(format!(
                        "refusing to read reparse-point market price database: {}",
                        db_path.display()
                    ));
                }
            }
            if !ft.is_file() {
                return Err(format!(
                    "market price database path is not a regular file: {}",
                    db_path.display()
                ));
            }
            #[cfg(windows)]
            {
                use std::ffi::c_void;
                use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
                #[link(name = "kernel32")]
                extern "system" {
                    fn GetFileInformationByHandle(handle: *mut c_void, info: *mut u32) -> i32;
                }
                const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
                const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
                let handle = std::fs::OpenOptions::new()
                    .access_mode(0)
                    .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                    .open(db_path)
                    .map_err(|e| {
                        format!(
                            "failed to inspect market price database handle {}: {e}",
                            db_path.display()
                        )
                    })?;
                let mut info = [0u32; 13];
                if unsafe { GetFileInformationByHandle(handle.as_raw_handle(), info.as_mut_ptr()) }
                    == 0
                {
                    return Err(format!(
                        "failed to query file information for {}: {}",
                        db_path.display(),
                        std::io::Error::last_os_error()
                    ));
                }
                if (info[0] & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    return Err(format!(
                        "refusing to read reparse-point market price database: {}",
                        db_path.display()
                    ));
                }
                if info[10] > 1 {
                    return Err(format!(
                        "refusing to read hard-linked market price database ({} links): {}",
                        info[10],
                        db_path.display()
                    ));
                }
            }
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!(
            "failed to inspect market price database {}: {e}",
            db_path.display()
        )),
    }
}

/// Exclusive cross-process lock file handle validated against symlinks, reparse points, and hard links.
pub struct ExclusiveLockFile {
    _file: std::fs::File,
}

/// Acquires `<data_dir>/<filename>` with exclusive sharing (`share_mode(0)` on Windows),
/// preventing TOCTOU symlink/reparse traversal and rejecting hard-linked lock files.
pub fn acquire_exclusive_lock_file(
    data_dir: &Path,
    filename: &str,
) -> std::result::Result<ExclusiveLockFile, String> {
    let data_dir = guard_data_dir(data_dir)?;
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("failed to create data_dir for {filename}: {e}"))?;
    let lock_path = data_dir.join(filename);

    match std::fs::symlink_metadata(&lock_path) {
        Ok(meta) => {
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(format!("refusing to acquire symlink lock file: {filename}"));
            }
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
                if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    return Err(format!(
                        "refusing to acquire reparse-point lock file: {filename}"
                    ));
                }
            }
            if !ft.is_file() {
                return Err(format!("lock path is not a regular file: {filename}"));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(format!("failed to inspect lock file {filename}: {e}"));
        }
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        opts.share_mode(0).custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }

    let file = opts.open(&lock_path).map_err(|e| {
        format!("another instance already holds {filename} (or lock unavailable): {e}")
    })?;

    #[cfg(windows)]
    {
        use std::ffi::c_void;
        use std::os::windows::io::AsRawHandle;
        #[link(name = "kernel32")]
        extern "system" {
            fn GetFileInformationByHandle(handle: *mut c_void, info: *mut u32) -> i32;
        }
        const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        let mut info = [0u32; 13];
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
            return Err(format!(
                "failed to verify opened lock handle {filename}: {}",
                std::io::Error::last_os_error()
            ));
        }
        if (info[0] & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(format!(
                "refusing opened reparse-point lock handle: {filename}"
            ));
        }
        if (info[0] & FILE_ATTRIBUTE_DIRECTORY) != 0 {
            return Err(format!(
                "refusing opened directory lock handle: {filename}"
            ));
        }
        if info[10] > 1 {
            return Err(format!(
                "refusing hard-linked lock file {filename} ({} links)",
                info[10]
            ));
        }
    }

    Ok(ExclusiveLockFile { _file: file })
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

fn baselines_to_cache_entries(
    baselines: &[a3_market::StoredPriceBaseline],
) -> Vec<(String, a3_market::CachedMarketPrice)> {
    baselines
        .iter()
        .map(|b| {
            (
                b.canonical_key.clone(),
                a3_market::CachedMarketPrice {
                    market_hash_name: b.canonical_key.clone(),
                    currency: b.currency_id,
                    lowest_price_minor: Some(b.latest_lowest_minor),
                    median_price_minor: Some(b.rolling_median_minor),
                    volume: Some(i64::from(b.sample_count)),
                    fetched_at_ms: b.updated_at_ms,
                    sell_listings: b.sell_listings,
                    hash_name: Some(b.hash_name.clone()),
                    collided: b.collided,
                },
            )
        })
        .collect()
}

pub fn load_local_market_valuation(
    data_dir: &Path,
    market_currency: i64,
    ts_ms: i64,
    max_age_ms: i64,
    min_listings_for_disposal: u32,
    loopback_mode: bool,
    existing_cache: Option<&SharedPriceCache>,
) -> std::result::Result<(BTreeMap<String, i64>, BTreeSet<String>, usize), String> {
    let db_path = market_prices_db_path(data_dir, loopback_mode);
    if !check_regular_db_file(&db_path)? {
        if let Some(cache) = existing_cache {
            cache.replace_currency_entries(market_currency, Vec::new());
        }
        return Ok((BTreeMap::new(), BTreeSet::new(), 0));
    }

    let baselines =
        a3_market::load_fresh_baselines(&db_path, market_currency, ts_ms, max_age_ms).map_err(
            |e| {
                format!(
                    "failed to load local market price baselines from {}: {e}",
                    db_path.display()
                )
            },
        )?;
    let loaded_count = baselines.len();
    let entries = baselines_to_cache_entries(&baselines);
    let anti_dump_lift = if market_currency == 1 {
        a3_market::DEFAULT_EXPORT_VALUATION_ANTI_DUMP_CAP_MINOR
    } else {
        0
    };
    if let Some(cache) = existing_cache {
        cache.replace_currency_entries(market_currency, entries);
        let (prices, thin_keys) = cache.snapshot_valuation_quotes_with_anti_dump(
            market_currency,
            ts_ms,
            min_listings_for_disposal,
            anti_dump_lift,
        );
        return Ok((prices, thin_keys, loaded_count));
    }
    let cache = SharedPriceCache::new(max_age_ms);
    cache.replace_currency_entries(market_currency, entries);
    let (prices, thin_keys) = cache.snapshot_valuation_quotes_with_anti_dump(
        market_currency,
        ts_ms,
        min_listings_for_disposal,
        anti_dump_lift,
    );
    Ok((prices, thin_keys, loaded_count))
}

pub fn count_local_market_baselines(
    data_dir: &Path,
    ts_ms: i64,
    max_age_ms: i64,
) -> std::result::Result<usize, String> {
    count_local_market_baselines_for_app(data_dir, a3_market::A3_STEAM_APP_ID, ts_ms, max_age_ms)
}

pub fn count_local_market_baselines_for_app(
    data_dir: &Path,
    app_id: u32,
    ts_ms: i64,
    max_age_ms: i64,
) -> std::result::Result<usize, String> {
    let db_path = market_prices_db_path_for_app(data_dir, app_id, false);
    if !check_regular_db_file(&db_path)? {
        return Ok(0);
    }
    let conn = a3_win::sqlite::SqliteConnection::open_readonly(&db_path).map_err(|e| {
        format!(
            "failed to open local market price database {}: {e}",
            db_path.display()
        )
    })?;
    let min_updated = ts_ms.saturating_sub(max_age_ms);
    let max_updated = ts_ms.saturating_add(BASELINE_MAX_FUTURE_SKEW_MS);
    let mut stmt = conn
        .prepare(
            "SELECT COUNT(*) FROM price_baselines \
             WHERE latest_lowest_minor > 0 AND updated_at_ms >= ?1 AND updated_at_ms <= ?2;",
        )
        .map_err(|e| {
            format!(
                "failed to query local market price baselines in {}: {e}",
                db_path.display()
            )
        })?;
    let count = stmt
        .query_one_opt(
            &[
                a3_win::sqlite::SqlValue::Int(min_updated),
                a3_win::sqlite::SqlValue::Int(max_updated),
            ],
            |row| row.get_i64(0),
        )
        .map_err(|e| {
            format!(
                "failed to count local market price baselines in {}: {e}",
                db_path.display()
            )
        })?
        .unwrap_or(0);
    Ok(usize::try_from(count.max(0)).unwrap_or(usize::MAX))
}

#[derive(Debug, Clone)]
pub struct ScanMarketPricesArgs {
    pub data_dir: PathBuf,
    pub raw_proxies: Vec<String>,
    pub clash_node: Option<String>,
    pub clash_config: Option<PathBuf>,
    pub max_pages: u32,
    pub page_gap_ms: u64,
    pub currency: i64,
    pub retention_hours: u64,
    pub loopback_market_origin: Option<String>,
    pub cookie_profile: Option<String>,
    pub steamkit_exe: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanMarketPricesReport {
    pub pages_scanned: u32,
    pub items_parsed: usize,
    pub baselines_updated: usize,
    pub target_currency_baselines_updated: usize,
    pub samples_inserted: usize,
    pub currency_id: i64,
    pub observed_currency_ids: Vec<i64>,
    pub throttled: bool,
    pub proxy_switches: u32,
    pub db_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearBlockScope {
    Live,
    Loopback,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearProfileBlockReport {
    pub profile: String,
    pub scope: String,
    pub prior_reason_code: String,
    pub operator_note: String,
    pub resolved_at_ms: i64,
    pub cleared_count: usize,
    pub resolutions: Vec<OperatorResolution>,
}

pub fn account_ledger_path(data_dir: &Path, profile: &str) -> std::result::Result<PathBuf, String> {
    account_ledger_path_for_mode(data_dir, profile, false)
}

pub fn clear_profile_block_with_audit(
    data_dir: &Path,
    profile: &str,
    note: &str,
    ts_ms: i64,
    scope: ClearBlockScope,
) -> std::result::Result<ClearProfileBlockReport, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let (canonical_profile, steam_id) = canonicalize_account_identity(profile, None)?;
    let mut resolutions: Vec<OperatorResolution> = Vec::new();

    match scope {
        ClearBlockScope::Live => {
            let live_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, false)?;
            if live_db.is_file()
                && a3_ledger::get_account_block(&live_db, &canonical_profile)
                    .map_err(|e| format!("failed to inspect live ledger: {e}"))?
                    .is_some()
            {
                let res = a3_ledger::clear_account_block_with_audit(
                    &live_db,
                    &canonical_profile,
                    note,
                    ts_ms,
                )
                .map_err(|e| e.to_string())?;
                resolutions.push(res);
            }
            let shared_db = session_ledger_path(&data_dir);
            if shared_db.is_file() {
                for key in [canonical_profile.as_str(), steam_id.as_str()] {
                    let has_block = a3_ledger::get_account_block(&shared_db, key).map_err(|e| {
                        format!(
                            "failed to inspect legacy session ledger (note: already cleared {} block(s) in primary ledger): {e}",
                            resolutions.len()
                        )
                    })?;
                    if has_block.is_some() {
                        let res = a3_ledger::clear_account_block_with_audit(
                            &shared_db, key, note, ts_ms,
                        )
                        .map_err(|e| {
                            format!(
                                "failed to clear legacy session ledger (note: already cleared {} block(s) in primary ledger): {e}",
                                resolutions.len()
                            )
                        })?;
                        resolutions.push(res);
                    }
                }
            }
            if resolutions.is_empty() {
                let target = if live_db.is_file() { live_db } else { shared_db };
                let _ = a3_ledger::clear_account_block_with_audit(
                    &target,
                    &canonical_profile,
                    note,
                    ts_ms,
                )
                .map_err(|e| e.to_string())?;
            }
        }
        ClearBlockScope::Loopback => {
            let loopback_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, true)?;
            if loopback_db.is_file()
                && a3_ledger::get_account_block(&loopback_db, &canonical_profile)
                    .map_err(|e| format!("failed to inspect loopback ledger: {e}"))?
                    .is_some()
            {
                let res = a3_ledger::clear_account_block_with_audit(
                    &loopback_db,
                    &canonical_profile,
                    note,
                    ts_ms,
                )
                .map_err(|e| e.to_string())?;
                resolutions.push(res);
            } else {
                let _ = a3_ledger::clear_account_block_with_audit(
                    &loopback_db,
                    &canonical_profile,
                    note,
                    ts_ms,
                )
                .map_err(|e| e.to_string())?;
            }
        }
    }

    let first = resolutions
        .first()
        .ok_or_else(|| format!("no active block cleared for {canonical_profile}"))?;
    Ok(ClearProfileBlockReport {
        profile: canonical_profile,
        scope: match scope {
            ClearBlockScope::Live => "live".to_string(),
            ClearBlockScope::Loopback => "loopback".to_string(),
        },
        prior_reason_code: first.prior_reason_code.clone(),
        operator_note: first.operator_note.clone(),
        resolved_at_ms: first.resolved_at_ms,
        cleared_count: resolutions.len(),
        resolutions,
    })
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearProfileBlockCheckedReport {
    pub profile: String,
    pub source: String,
    pub prior_reason_code: String,
    pub operator_note: String,
    pub resolved_at_ms: i64,
    pub aborted_in_flight_count: usize,
}

#[allow(clippy::too_many_arguments)]
pub fn clear_profile_block_with_audit_checked(
    data_dir: &Path,
    profile: &str,
    note: &str,
    ts_ms: i64,
    source: &str,
    expected_reason_code: &str,
    expected_blocked_at_ms: i64,
    abort_in_flight_request_ids: &[String],
) -> std::result::Result<ClearProfileBlockCheckedReport, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let (canonical_profile, steam_id) = canonicalize_account_identity(profile, None)?;
    let live_db = account_ledger_path_for_mode(&data_dir, &canonical_profile, false)?;

    let acct_dir = live_db
        .parent()
        .ok_or_else(|| format!("missing parent directory for {canonical_profile}"))?;
    std::fs::create_dir_all(acct_dir)
        .map_err(|e| format!("failed to prepare account lock directory: {e}"))?;
    let _acct_lock = acquire_exclusive_lock_file(acct_dir, "account.lock")?;
    let _market_lock = acquire_exclusive_lock_file(acct_dir, "market.lock")?;

    match source {
        "primary" => {
            if !check_regular_db_file(&live_db)? {
                return Err(format!("no primary ledger found for {canonical_profile}"));
            }
            let (res, aborted) = a3_ledger::clear_account_block_with_audit_cas(
                &live_db,
                &canonical_profile,
                &[],
                note,
                ts_ms,
                expected_reason_code,
                expected_blocked_at_ms,
                abort_in_flight_request_ids,
            )
            .map_err(|e| e.to_string())?;
            Ok(ClearProfileBlockCheckedReport {
                profile: canonical_profile,
                source: "primary".into(),
                prior_reason_code: res.prior_reason_code,
                operator_note: res.operator_note,
                resolved_at_ms: res.resolved_at_ms,
                aborted_in_flight_count: aborted,
            })
        }
        "legacy" => {
            let shared_db = session_ledger_path(&data_dir);
            if !check_regular_db_file(&shared_db)? {
                return Err(format!("no legacy session ledger found for {canonical_profile}"));
            }
            let (res, aborted) = a3_ledger::clear_account_block_with_audit_cas(
                &shared_db,
                &canonical_profile,
                &[steam_id.as_str()],
                note,
                ts_ms,
                expected_reason_code,
                expected_blocked_at_ms,
                abort_in_flight_request_ids,
            )
            .map_err(|e| e.to_string())?;
            Ok(ClearProfileBlockCheckedReport {
                profile: canonical_profile,
                source: "legacy".into(),
                prior_reason_code: res.prior_reason_code,
                operator_note: res.operator_note,
                resolved_at_ms: res.resolved_at_ms,
                aborted_in_flight_count: aborted,
            })
        }
        other => Err(format!(
            "invalid clear-block source {other:?}: expected \"primary\" or \"legacy\""
        )),
    }
}

/// Whitelist of pure in-game gameplay write intents that are safely covered by an
/// authoritative full save snapshot on reconnect. Market/Steam-economy operations
/// (`marketplace_export`, `market_*`, etc.) are strictly excluded and remain fail-closed.
pub fn is_recoverable_gameplay_op(op_kind: &str) -> bool {
    matches!(
        op_kind,
        "run_reconcile"
            | "push_progression"
            | "purchase_mastery"
            | "open_boxes"
            | "investigate_drops"
            | "start_incubation"
            | "hatch_claim"
            | "instant_hatch"
            | "disassemble_items"
            | "release_monster"
            | "select_starters"
            | "run_start"
            | "run_settle"
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutomationStrategyConfig {
    #[serde(default)]
    pub auto_push_stages: bool,
    #[serde(default)]
    pub auto_mastery: bool,
    #[serde(default)]
    pub auto_open_boxes: bool,
    #[serde(default)]
    pub auto_disassemble_low_value: bool,
    #[serde(default)]
    pub auto_export_market: bool,
    #[serde(default)]
    pub auto_farm_eggs: bool,
    #[serde(default = "default_gold_reserve_floor")]
    pub gold_reserve_floor: u64,
    #[serde(default = "default_max_mastery_purchases_per_cycle")]
    pub max_mastery_purchases_per_cycle: u32,
    #[serde(default = "default_min_market_price_minor")]
    pub min_market_price_minor: i64,
    #[serde(default)]
    pub market_price_anchor_key: Option<String>,
    #[serde(default)]
    pub push_target_difficulty: Option<String>,
    #[serde(default = "default_max_push_stall_cycles")]
    pub max_push_stall_cycles: u32,
    #[serde(default = "default_true")]
    pub egg_low_value_free_hatch: bool,
    #[serde(default = "default_true")]
    pub allow_list_high_tier_assets: bool,
    #[serde(default = "default_true")]
    pub export_equipment: bool,
    #[serde(default = "default_true")]
    pub export_bread: bool,
    #[serde(default = "default_true")]
    pub export_catalysts: bool,
    #[serde(default = "default_true")]
    pub export_monsters: bool,
    #[serde(default = "default_true")]
    pub export_legendary_eggs: bool,
    #[serde(default)]
    pub egg_export_min_price_minor: Option<i64>,
}

fn default_gold_reserve_floor() -> u64 {
    5_000
}
fn default_max_mastery_purchases_per_cycle() -> u32 {
    8
}
fn default_min_market_price_minor() -> i64 {
    5
}
fn default_max_push_stall_cycles() -> u32 {
    3
}
fn default_true() -> bool {
    true
}

impl Default for AutomationStrategyConfig {
    fn default() -> Self {
        Self {
            auto_push_stages: false,
            auto_mastery: false,
            auto_open_boxes: false,
            auto_disassemble_low_value: false,
            auto_export_market: false,
            auto_farm_eggs: false,
            gold_reserve_floor: default_gold_reserve_floor(),
            max_mastery_purchases_per_cycle: default_max_mastery_purchases_per_cycle(),
            min_market_price_minor: default_min_market_price_minor(),
            market_price_anchor_key: None,
            push_target_difficulty: None,
            max_push_stall_cycles: default_max_push_stall_cycles(),
            egg_low_value_free_hatch: true,
            allow_list_high_tier_assets: true,
            export_equipment: true,
            export_bread: true,
            export_catalysts: true,
            export_monsters: true,
            export_legendary_eggs: true,
            egg_export_min_price_minor: None,
        }
    }
}

impl AutomationStrategyConfig {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !(1..=MAX_MASTERY_PURCHASES_PER_CYCLE_LIMIT)
            .contains(&self.max_mastery_purchases_per_cycle)
        {
            return Err(format!(
                "max_mastery_purchases_per_cycle must be within 1..={MAX_MASTERY_PURCHASES_PER_CYCLE_LIMIT}"
            ));
        }
        if self.min_market_price_minor < 1 {
            return Err("min_market_price_minor must be >= 1".into());
        }
        if let Some(egg_min) = self.egg_export_min_price_minor {
            if egg_min < 1 {
                return Err("egg_export_min_price_minor must be >= 1".into());
            }
        }
        if let Some(anchor) = self.market_price_anchor_key.as_deref() {
            let trimmed = anchor.trim();
            if trimmed.is_empty()
                || trimmed.len() > MAX_MARKET_PRICE_ANCHOR_KEY_LEN
                || !trimmed.bytes().all(|b| (0x21..=0x7E).contains(&b))
            {
                return Err(format!(
                    "market_price_anchor_key must be non-empty ASCII printable (<= {MAX_MARKET_PRICE_ANCHOR_KEY_LEN} bytes)"
                ));
            }
        }
        if !(1..=MAX_PUSH_STALL_CYCLES_LIMIT).contains(&self.max_push_stall_cycles) {
            return Err(format!(
                "max_push_stall_cycles must be within 1..={MAX_PUSH_STALL_CYCLES_LIMIT}"
            ));
        }
        if let Some(diff) = self.push_target_difficulty.as_deref() {
            if !DIFFICULTY_ORDER.contains(&diff) {
                return Err(
                    "push_target_difficulty must be one of normal|hero|nightmare|abyss|chaos".into(),
                );
            }
        }
        Ok(())
    }

    pub fn any_enabled(&self) -> bool {
        self.auto_push_stages
            || self.auto_mastery
            || self.auto_open_boxes
            || self.auto_disassemble_low_value
            || self.auto_export_market
            || self.auto_farm_eggs
    }

    pub fn requires_valuation(&self) -> bool {
        self.any_enabled() || self.market_price_anchor_key.is_some()
    }

    pub fn public_view(&self) -> Value {
        json!({
            "autoPushStages": self.auto_push_stages,
            "autoMastery": self.auto_mastery,
            "autoOpenBoxes": self.auto_open_boxes,
            "autoDisassembleLowValue": self.auto_disassemble_low_value,
            "autoExportMarket": self.auto_export_market,
            "autoFarmEggs": self.auto_farm_eggs,
            "goldReserveFloor": self.gold_reserve_floor,
            "maxMasteryPurchasesPerCycle": self.max_mastery_purchases_per_cycle,
            "minMarketPriceMinor": self.min_market_price_minor,
            "marketPriceAnchorKey": self.market_price_anchor_key,
            "pushTargetDifficulty": self.push_target_difficulty,
            "maxPushStallCycles": self.max_push_stall_cycles,
            "eggLowValueFreeHatch": self.egg_low_value_free_hatch,
            "allowListHighTierAssets": self.allow_list_high_tier_assets,
            "exportEquipment": self.export_equipment,
            "exportBread": self.export_bread,
            "exportCatalysts": self.export_catalysts,
            "exportMonsters": self.export_monsters,
            "exportLegendaryEggs": self.export_legendary_eggs,
            "eggExportMinPriceMinor": self.egg_export_min_price_minor,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadlessRunSummary {
    pub ok: bool,
    pub profile: String,
    pub dry_run: bool,
    pub cycles_completed: u32,
    pub run_id: Option<String>,
    pub starters_selected: bool,
    pub reconciles_committed: u32,
    pub incubations_started: u32,
    pub hatches_claimed: u32,
    pub monsters_released: u32,
    pub recovered_intents: u32,
    #[serde(default)]
    pub mastery_purchased: u32,
    #[serde(default)]
    pub boxes_opened: u32,
    #[serde(default)]
    pub equipment_disassembled: u32,
    #[serde(default)]
    pub exports_submitted: u32,
    #[serde(default)]
    pub planned_stage: Option<String>,
    #[serde(default)]
    pub strategy_actions: Vec<String>,
    pub blocked_reason: Option<String>,
    pub actions: Vec<String>,
    pub error: Option<String>,
}

pub type AccountRunSummary = HeadlessRunSummary;

pub fn default_runtime_config_public_view() -> Value {
    json!({
        "liveSessionEnabled": false,
        "gameplayWritesEnabled": false,
        "loopbackOnly": false,
        "apiBaseUrl": "https://api.dungekon.com",
    })
}

pub fn default_automation_config_public_view() -> Value {
    json!({
        "enableLiveGameplay": false,
        "dryRun": true,
        "stage": 1,
        "difficulty": "normal",
        "maxCycles": 1,
        "reconcileIntervalSecs": MIN_RECONCILE_INTERVAL_SECS,
        "autoSelectStarters": false,
        "autoIncubate": true,
        "autoClaimReady": true,
        "autoRecoverGameplayIntents": false,
        "autoReleaseBelowGrade": Value::Null,
        "killsPerCycle": 60,
        "bossKillsPerCycle": 1,
        "goldPerCycle": 120,
        "useStageRewardTable": true,
        "strategy": AutomationStrategyConfig::default().public_view(),
    })
}

#[derive(Debug, Clone)]
pub struct PoolRunArgs {
    pub data_dir: PathBuf,
    pub profiles: Vec<String>,
    pub all: bool,
    pub limit: Option<usize>,
    pub enable_live_session: bool,
    pub enable_live_gameplay: bool,
    pub dry_run: bool,
    pub loopback_api_base: Option<String>,
    pub proxy: Option<String>,
    pub clash_node: Option<String>,
    pub clash_config: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    pub fixture_ticket_hex: Option<String>,
    pub steamkit_exe: Option<PathBuf>,
    pub cm_endpoint: Option<String>,
    pub device_id_prefix: Option<String>,
    pub auth_concurrency: usize,
    pub stagger_ms: u64,
    pub stage: u32,
    pub difficulty: String,
    pub max_cycles: u32,
    pub reconcile_interval_secs: u64,
    pub fast_sleep_for_test: bool,
    pub auto_select_starters: bool,
    pub auto_incubate: bool,
    pub auto_claim_ready: bool,
    pub auto_release_below_grade: Option<String>,
    pub strategy: AutomationStrategyConfig,
    pub market_currency: i64,
    pub market_price_lookup: BTreeMap<String, i64>,
    pub thin_market_keys: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountRuntimeStatus {
    pub profile: String,
    pub steam_id: Option<String>,
    pub state: String,
    pub proxy_route: Option<String>,
    pub clash_node_label: Option<String>,
    pub logout_status: Option<u16>,
    pub blocked_reason: Option<String>,
    pub disconnect_reason: Option<String>,
    pub engine: Option<HeadlessRunSummary>,
    pub session_cycles_completed: u32,
    pub error: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRunSnapshot {
    pub batch_id: u64,
    pub running: bool,
    pub mode: String,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub mihomo_groups: usize,
    pub shared_broker_active: bool,
    pub total_accounts: usize,
    pub completed_accounts: usize,
    pub blocked_accounts: usize,
    pub failed_accounts: usize,
    pub accounts: BTreeMap<String, AccountRuntimeStatus>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRunReport {
    pub ok: bool,
    pub mode: String,
    pub backend_config: Value,
    pub automation_config: Value,
    pub auth_concurrency: usize,
    pub stagger_ms: u64,
    pub mihomo_groups: usize,
    pub total_accounts: usize,
    pub completed_accounts: usize,
    pub blocked_accounts: usize,
    pub failed_accounts: usize,
    pub accounts: Vec<AccountRuntimeStatus>,
    pub error: Option<String>,
}

fn parse_release_grade_loose(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "common" => Some("common"),
        "uncommon" => Some("uncommon"),
        "rare" => Some("rare"),
        "epic" => Some("epic"),
        "legendary" => Some("legendary"),
        "mythic" => Some("mythic"),
        _ => None,
    }
}

pub fn validate_pool_run_args(args: &PoolRunArgs) -> std::result::Result<(), String> {
    let _ = guard_data_dir(&args.data_dir)?;

    if a3_market::currency_id(args.market_currency).is_none() {
        return Err(format!(
            "invalid --market-currency {} (must be Steam currency ID 1..=47)",
            args.market_currency
        ));
    }

    if args.limit == Some(0) {
        return Err("invalid --limit 0 (must be >= 1 when specified)".to_string());
    }

    let loopback_mode = match args.loopback_api_base.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if a3_proxy::parse_loopback_http_url(trimmed).is_none() {
                return Err(format!(
                    "invalid --loopback-api-base {raw:?}: must be a literal loopback http://127.0.0.1[:port] or http://[::1][:port] URL"
                ));
            }
            true
        }
        None => false,
    };

    if !(1..=MAX_STAGE_PER_DIFFICULTY).contains(&args.stage) {
        return Err(format!(
            "stage must be within 1..={MAX_STAGE_PER_DIFFICULTY}"
        ));
    }
    if !DIFFICULTY_ORDER.contains(&args.difficulty.as_str()) {
        return Err("difficulty must be one of normal|hero|nightmare|abyss|chaos".into());
    }
    if args.max_cycles > MAX_CYCLES_LIMIT {
        return Err(format!(
            "max_cycles must be within 0..={MAX_CYCLES_LIMIT} (0 = continuous resident mode)"
        ));
    }
    if !(MIN_RECONCILE_INTERVAL_SECS..=MAX_RECONCILE_INTERVAL_SECS)
        .contains(&args.reconcile_interval_secs)
    {
        return Err(format!(
            "reconcile_interval_secs must be within {MIN_RECONCILE_INTERVAL_SECS}..={MAX_RECONCILE_INTERVAL_SECS}"
        ));
    }
    if args.fast_sleep_for_test && !loopback_mode {
        return Err("fast_sleep_for_test is forbidden outside loopback_only mode".into());
    }
    if !args.dry_run && !args.enable_live_gameplay {
        return Err("non-dry-run gameplay requires explicit enable_live_gameplay=true".into());
    }
    if let Some(raw) = args
        .auto_release_below_grade
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        let grade = parse_release_grade_loose(raw)
            .ok_or_else(|| format!("invalid --auto-release-below-grade {raw:?}"))?;
        if !matches!(grade, "common" | "uncommon" | "rare") {
            return Err("auto_release_below_grade must be <= rare".into());
        }
    }
    args.strategy.validate()?;

    if loopback_mode {
        let raw_hex = args
            .fixture_ticket_hex
            .as_deref()
            .ok_or_else(|| "loopback run-pool requires --fixture-ticket-hex".to_string())?;
        let _ = hex::decode(raw_hex.trim())
            .map_err(|e| format!("invalid --fixture-ticket-hex: {e}"))?;
        if args.clash_config.is_some() || args.clash_node.is_some() {
            return Err(
                "pool clash_config and clash_node are forbidden in loopback mode".to_string(),
            );
        }
        if let Some(raw_proxy) = args.proxy.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            if !is_literal_loopback_proxy(raw_proxy) {
                return Err(format!(
                    "invalid loopback pool proxy {}: host must be literal 127.0.0.1 / [::1] or \"direct\"",
                    redact_proxy_input(raw_proxy)
                ));
            }
            ProxySpec::parse(Some(raw_proxy)).map_err(|e| {
                format!("invalid pool proxy {}: {e}", redact_proxy_input(raw_proxy))
            })?;
        }
    } else if let Some(raw_proxy) = args.proxy.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        ProxySpec::parse(Some(raw_proxy))
            .map_err(|e| format!("invalid pool proxy {}: {e}", redact_proxy_input(raw_proxy)))?;
    }

    if !args.profiles.is_empty() {
        let has_any = args
            .profiles
            .iter()
            .flat_map(|p| p.split(','))
            .any(|part| !part.trim().is_empty());
        if !has_any {
            return Err("no target profiles selected for run-pool".to_string());
        }
    } else if !args.all {
        return Err("run-pool requires --profiles <p1,p2,...> or --all".to_string());
    }

    Ok(())
}

/// Live resident-mode shared Mihomo router & SteamKit broker handles, scoped to a specific
/// `data_dir` so market/reprice/sales/proxy-heal/IPC tasks reuse active processes instead of cold-spawning.
#[derive(Clone)]
pub struct ResidentSharedHandles {
    pub data_dir: PathBuf,
    pub router: Option<Arc<crate::resident_proxy::ResidentProxyRouter>>,
    pub broker: Option<Arc<a3_steam::ManagedSteamBroker>>,
    pub broker_steam_ids: Arc<HashSet<String>>,
}

static RESIDENT_SHARED_HANDLES: std::sync::OnceLock<RwLock<Option<ResidentSharedHandles>>> =
    std::sync::OnceLock::new();

fn normalize_shared_data_dir_key(path: &Path) -> String {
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

pub fn current_resident_shared_handles(data_dir: &Path) -> Option<ResidentSharedHandles> {
    let want = normalize_shared_data_dir_key(data_dir);
    let lock = RESIDENT_SHARED_HANDLES.get_or_init(|| RwLock::new(None));
    let guard = lock.read().unwrap_or_else(|e| e.into_inner());
    guard
        .as_ref()
        .filter(|h| normalize_shared_data_dir_key(&h.data_dir) == want)
        .cloned()
}

pub struct ResidentSharedHandlesGuard {
    data_dir_key: String,
}

impl ResidentSharedHandlesGuard {
    pub fn install(handles: ResidentSharedHandles) -> Self {
        let data_dir_key = normalize_shared_data_dir_key(&handles.data_dir);
        let lock = RESIDENT_SHARED_HANDLES.get_or_init(|| RwLock::new(None));
        *lock.write().unwrap_or_else(|e| e.into_inner()) = Some(handles);
        Self { data_dir_key }
    }
}

impl Drop for ResidentSharedHandlesGuard {
    fn drop(&mut self) {
        if let Some(lock) = RESIDENT_SHARED_HANDLES.get() {
            let mut guard = lock.write().unwrap_or_else(|e| e.into_inner());
            if guard
                .as_ref()
                .is_some_and(|h| normalize_shared_data_dir_key(&h.data_dir) == self.data_dir_key)
            {
                *guard = None;
            }
        }
    }
}

pub struct LoadedSteamCredential {
    pub steam_id: String,
    pub account: String,
    pub refresh_token: Option<String>,
    pub password: Option<String>,
    pub identity_secret: Option<String>,
    pub endpoint: Option<String>,
}

impl Drop for LoadedSteamCredential {
    fn drop(&mut self) {
        if let Some(ref mut t) = self.refresh_token {
            unsafe {
                for b in t.as_bytes_mut() {
                    std::ptr::write_volatile(b, 0);
                }
            }
            t.clear();
        }
        if let Some(ref mut p) = self.password {
            unsafe {
                for b in p.as_bytes_mut() {
                    std::ptr::write_volatile(b, 0);
                }
            }
            p.clear();
        }
        if let Some(ref mut s) = self.identity_secret {
            unsafe {
                for b in s.as_bytes_mut() {
                    std::ptr::write_volatile(b, 0);
                }
            }
            s.clear();
        }
    }
}

/// RAII guard for temporary `TBH_BINDINGS_FILE` JSON files.
pub struct TempBindingsGuard {
    path: Option<PathBuf>,
}

impl TempBindingsGuard {
    pub fn write_json(path: PathBuf, bytes: &[u8]) -> std::result::Result<Self, String> {
        let guard = Self { path: Some(path) };
        std::fs::write(guard.path(), bytes)
            .map_err(|e| format!("failed to write temporary bindings file: {e}"))?;
        Ok(guard)
    }

    pub fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("TempBindingsGuard already disarmed")
    }

    pub fn disarm(&mut self) -> PathBuf {
        self.path
            .take()
            .expect("TempBindingsGuard already disarmed")
    }
}

impl Drop for TempBindingsGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn derive_machine_seed(steam_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"a3-machine-seed-v1:");
    hasher.update(steam_id.as_bytes());
    hex::encode(hasher.finalize())
}

fn derive_profile_uuid(steam_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"a3-profile-id-v1:");
    hasher.update(steam_id.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).hyphenated().to_string()
}

pub fn build_network_profile(steam_id: &str) -> SteamAccountNetworkProfile {
    let suffix = if steam_id.len() >= 6 {
        &steam_id[steam_id.len() - 6..]
    } else {
        steam_id
    };
    SteamAccountNetworkProfile {
        steam_id: steam_id.to_string(),
        profile_id: derive_profile_uuid(steam_id),
        revision: 1,
        steam_device_name: format!("A3-WIN-{suffix}"),
        machine_seed: derive_machine_seed(steam_id),
        mode: "direct".to_string(),
        proxy: None,
    }
}

pub fn read_tbh_cm_hint_endpoint(vault_dir: &Path) -> Option<String> {
    let mut candidates = Vec::new();
    for anc in vault_dir.ancestors().take(6) {
        candidates.push(anc.join("cm-directory-hints.json"));
        candidates.push(anc.join("app-rs").join("cm-directory-hints.json"));
    }
    for path in candidates {
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                if let Some(arr) = val.get("endpoints").and_then(Value::as_array) {
                    for item in arr {
                        if let Some(ep) = item.as_str() {
                            if a3_steam::validate_cm_endpoint(ep).is_ok() {
                                return Some(ep.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

pub fn load_tbh_vault_credential(
    vault_dir: &Path,
    expected_steam_id: &str,
) -> std::result::Result<LoadedSteamCredential, String> {
    if !vault_dir.is_dir() {
        return Err(format!(
            "TBH vault directory does not exist: {}",
            vault_dir.display()
        ));
    }
    let steam_alias = format!("steam-{expected_steam_id}");
    for alias in ["credential", steam_alias.as_str(), expected_steam_id] {
        let file = vault_dir.join(format!("{alias}.dpapi.json"));
        let bytes = match std::fs::read(&file) {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(format!("failed to read {}: {err}", file.display())),
        };
        let envelope: Value = serde_json::from_slice(&bytes)
            .map_err(|_| "TBH credential envelope is malformed JSON".to_string())?;
        if envelope.get("format").and_then(Value::as_str) != Some("tbh-dpapi-v1") {
            return Err("unsupported TBH credential envelope format".to_string());
        }
        let encrypted = envelope
            .get("encrypted")
            .and_then(Value::as_str)
            .ok_or_else(|| "TBH credential envelope missing encrypted payload".to_string())?;
        let inner: Value = a3_win::dpapi::dpapi_unprotect_json(encrypted)
            .map_err(|_| "DPAPI decryption failed for TBH credential".to_string())?;
        if inner.get("namespace").and_then(Value::as_str) != Some("tbh-vault-v1")
            || inner.get("alias").and_then(Value::as_str) != Some(alias)
        {
            return Err("TBH credential namespace/alias mismatch".to_string());
        }
        let payload = inner
            .get("payload")
            .and_then(Value::as_object)
            .ok_or_else(|| "TBH credential missing payload object".to_string())?;
        if let Some(sid) = payload.get("steamId").and_then(Value::as_str) {
            if sid != expected_steam_id {
                return Err(format!(
                    "TBH credential steamId ownership mismatch (expected {expected_steam_id})"
                ));
            }
        }
        let account = payload
            .get("account")
            .or_else(|| payload.get("accountName"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "TBH credential missing Steam account name".to_string())?
            .to_string();
        a3_steam::validate_account_name(&account)
            .map_err(|e| format!("invalid Steam account name in vault: {e}"))?;
        let refresh_token = ["clientRefreshToken", "refreshToken"]
            .iter()
            .find_map(|field| {
                payload
                    .get(*field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .map(String::from);
        let password = payload
            .get("password")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from);
        if refresh_token.is_none() && password.is_none() {
            return Err("TBH credential has neither refreshToken nor password".to_string());
        }
        let identity_secret = ["identitySecret", "identity_secret"]
            .iter()
            .find_map(|field| {
                payload
                    .get(*field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .filter(|s| a3_market::validate_identity_secret_b64(s).is_ok())
            .map(String::from);
        let endpoint = payload
            .get("endpoint")
            .or_else(|| payload.get("cmEndpoint"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        return Ok(LoadedSteamCredential {
            steam_id: expected_steam_id.to_string(),
            account,
            refresh_token,
            password,
            identity_secret,
            endpoint,
        });
    }
    Err(format!(
        "no matching DPAPI credential file found in {} for {expected_steam_id}",
        vault_dir.display()
    ))
}

pub fn load_clash_nodes_from_source(
    clash_config_override: Option<&Path>,
    allow_insecure_tls: bool,
) -> std::result::Result<(Option<PathBuf>, PathBuf, ParsedClashDocument), String> {
    let (executable, path, doc, _) =
        load_clash_nodes_with_stamp(clash_config_override, allow_insecure_tls)?;
    Ok((executable, path, doc))
}

pub fn load_clash_nodes_with_stamp(
    clash_config_override: Option<&Path>,
    allow_insecure_tls: bool,
) -> std::result::Result<(Option<PathBuf>, PathBuf, ParsedClashDocument, String), String> {
    let source = discover_local_clash_source();
    let cfg_path = clash_config_override
        .map(PathBuf::from)
        .or(source.config_path)
        .ok_or_else(|| {
            "unable to locate running Clash Verge/Mihomo YAML config; pass --clash-config".to_string()
        })?;
    let yaml = std::fs::read_to_string(&cfg_path)
        .map_err(|e| format!("failed to read Clash config {}: {e}", cfg_path.display()))?;
    let mut doc = parse_clash_config(&yaml, allow_insecure_tls)
        .map_err(|e| format!("failed to parse Clash config {}: {e}", cfg_path.display()))?;
    let extras = a3_proxy::clash::discover_clash_verge_remote_profile_paths(&cfg_path);
    if !extras.is_empty() {
        let mut seen_fps: HashSet<String> =
            doc.nodes.iter().map(|n| n.fingerprint.clone()).collect();
        for extra_path in extras {
            let Ok(extra_yaml) = std::fs::read_to_string(&extra_path) else {
                continue;
            };
            match parse_clash_config(&extra_yaml, allow_insecure_tls) {
                Ok(extra_doc) => {
                    doc.skipped_info_rows =
                        doc.skipped_info_rows.saturating_add(extra_doc.skipped_info_rows);
                    doc.total_raw_entries =
                        doc.total_raw_entries.saturating_add(extra_doc.total_raw_entries);
                    for node in extra_doc.nodes {
                        if doc.nodes.len() >= a3_proxy::clash::MAX_CLASH_PROXIES {
                            break;
                        }
                        if seen_fps.insert(node.fingerprint.clone()) {
                            doc.nodes.push(node);
                        }
                    }
                }
                Err(err) => {
                    eprintln!(
                        "[platform-clash] skipped unreadable remote profile {}: {}",
                        extra_path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("unknown"),
                        err
                    );
                }
            }
        }
    }
    let stamp = crate::proxy_heal::hash_clash_config_file(&cfg_path)
        .unwrap_or_else(|_| hex::encode(Sha256::digest(yaml.as_bytes())));
    Ok((source.executable, cfg_path, doc, stamp))
}

pub fn select_clash_node<'a>(
    nodes: &'a [ParsedClashNode],
    selector: &str,
) -> std::result::Result<&'a ParsedClashNode, String> {
    let (raw_primary, fallback_label) = match selector.split_once('\n') {
        Some((p, lbl)) => {
            let lbl = lbl.trim();
            (p.trim(), (!lbl.is_empty()).then_some(lbl))
        }
        None => (selector.trim(), None),
    };
    let trimmed = raw_primary;
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        if let Some(lbl) = fallback_label {
            let exact_matches: Vec<&ParsedClashNode> = nodes
                .iter()
                .filter(|n| n.supported && n.label == lbl)
                .collect();
            if let [only] = exact_matches.as_slice() {
                return Ok(*only);
            }
        }
        return nodes
            .iter()
            .find(|n| n.supported)
            .ok_or_else(|| {
                "no supported Clash nodes available (try --allow-insecure-tls if nodes set skip-cert-verify)"
                    .to_string()
            });
    }
    if let Some(by_fp) = nodes
        .iter()
        .find(|n| n.supported && n.fingerprint.eq_ignore_ascii_case(trimmed))
    {
        return Ok(by_fp);
    }
    if let Some(exact) = nodes.iter().find(|n| n.supported && n.label == trimmed) {
        return Ok(exact);
    }
    let looks_like_fp = trimmed.len() >= 16 && trimmed.bytes().all(|b| b.is_ascii_hexdigit());
    if looks_like_fp {
        if let Some(lbl) = fallback_label {
            let exact_matches: Vec<&ParsedClashNode> = nodes
                .iter()
                .filter(|n| n.supported && n.label == lbl)
                .collect();
            match exact_matches.as_slice() {
                [only] => return Ok(*only),
                [] => {
                    return Err(format!(
                        "no supported Clash node matched fingerprint {trimmed:?} or fallback label {lbl:?}"
                    ));
                }
                many => {
                    return Err(format!(
                        "Clash fingerprint {trimmed:?} rotated and fallback label {lbl:?} is ambiguous ({} matching nodes)",
                        many.len()
                    ));
                }
            }
        }
        return Err(format!(
            "no supported Clash node matched fingerprint {trimmed:?}"
        ));
    }
    let needle = trimmed.to_ascii_lowercase();
    let matches: Vec<&ParsedClashNode> = nodes
        .iter()
        .filter(|n| n.supported && n.label.to_ascii_lowercase().contains(&needle))
        .collect();
    match matches.as_slice() {
        [only] => Ok(*only),
        [] => Err(format!("no supported Clash node matched selector {trimmed:?}")),
        many => {
            let preview: Vec<&str> = many.iter().take(4).map(|n| n.label.as_str()).collect();
            Err(format!(
                "ambiguous Clash node selector {trimmed:?} matched {} nodes ({:?}); specify exact label or fingerprint",
                many.len(),
                preview
            ))
        }
    }
}

pub fn resolve_steamkit_exe(explicit: Option<&Path>) -> std::result::Result<PathBuf, String> {
    if let Some(p) = explicit {
        if p.is_file() {
            return Ok(p.to_path_buf());
        }
        return Err(format!("SteamKitProbe.exe not found at {}", p.display()));
    }
    if let Ok(cur_exe) = std::env::current_exe() {
        if let Some(dir) = cur_exe.parent() {
            let siblings = [
                dir.join("SteamKitProbe.exe"),
                dir.join("steamkit").join("SteamKitProbe.exe"),
                dir.join("..")
                    .join("..")
                    .join("release")
                    .join("steamkit")
                    .join("SteamKitProbe.exe"),
            ];
            for s in siblings {
                if s.is_file() {
                    return Ok(s);
                }
            }
        }
    }
    Err("SteamKitProbe.exe not found; pass --steamkit-exe <path>".to_string())
}

pub fn sanitize_public_error(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    const SENSITIVE_KEYS: &[&str] = &[
        "steamloginsecure",
        "sessionid",
        "refreshtoken",
        "refresh_token",
        "accesstoken",
        "access_token",
        "identitysecret",
        "identity_secret",
        "clientrefreshtoken",
        "password",
        "authorization",
        "cookie",
        "x-control-token",
    ];

    let is_token_delim = |b: u8| {
        b.is_ascii_whitespace()
            || matches!(b, b'"' | b'\'' | b')' | b']' | b'>' | b',' | b';' | b'&' | b'}')
    };

    while i < len {
        if i + 7 <= len
            && bytes[i..i + 7].eq_ignore_ascii_case(b"bearer ")
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
        {
            let mut end = i + 7;
            while end < len && bytes[end].is_ascii_whitespace() {
                end += 1;
            }
            while end < len && !is_token_delim(bytes[end]) {
                end += 1;
            }
            out.push_str("Bearer <redacted>");
            i = end;
            continue;
        }

        if i + 10 < len
            && &bytes[i..i + 3] == b"eyJ"
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
        {
            let mut end = i;
            let mut dots = 0usize;
            while end < len
                && (bytes[end].is_ascii_alphanumeric()
                    || matches!(bytes[end], b'-' | b'_' | b'.'))
            {
                if bytes[end] == b'.' {
                    dots += 1;
                }
                end += 1;
            }
            if dots >= 2 && end - i >= 20 {
                out.push_str("<redacted-jwt>");
                i = end;
                continue;
            }
        }

        if bytes[i].is_ascii_alphabetic()
            && (i == 0
                || !(bytes[i - 1].is_ascii_alphanumeric()
                    || bytes[i - 1] == b'_'
                    || bytes[i - 1] == b'-'))
        {
            let mut k_end = i;
            while k_end < len
                && (bytes[k_end].is_ascii_alphanumeric() || matches!(bytes[k_end], b'_' | b'-'))
            {
                k_end += 1;
            }
            let key_lower = raw[i..k_end].to_ascii_lowercase();
            if SENSITIVE_KEYS.iter().any(|k| *k == key_lower) {
                let mut sep = k_end;
                let mut closed_quote: Option<u8> = None;
                if sep < len && (bytes[sep] == b'"' || bytes[sep] == b'\'') {
                    closed_quote = Some(bytes[sep]);
                    sep += 1;
                }
                while sep < len && bytes[sep].is_ascii_whitespace() {
                    sep += 1;
                }
                if sep < len && (bytes[sep] == b'=' || bytes[sep] == b':') {
                    let sep_char = bytes[sep] as char;
                    let mut v_start = sep + 1;
                    let raw_cookie_header = key_lower == "cookie" && closed_quote.is_none();
                    if raw_cookie_header {
                        while v_start < len && matches!(bytes[v_start], b' ' | b'\t') {
                            v_start += 1;
                        }
                    } else {
                        while v_start < len && bytes[v_start].is_ascii_whitespace() {
                            v_start += 1;
                        }
                    }
                    let mut v_end = v_start;
                    if raw_cookie_header {
                        while v_end < len && !matches!(bytes[v_end], b'\r' | b'\n') {
                            v_end += 1;
                        }
                    } else if v_start < len && (bytes[v_start] == b'"' || bytes[v_start] == b'\'') {
                        let quote = bytes[v_start];
                        v_end = v_start + 1;
                        while v_end < len {
                            if bytes[v_end] == b'\\' && v_end + 1 < len {
                                v_end += 2;
                                continue;
                            }
                            if bytes[v_end] == quote {
                                v_end += 1;
                                break;
                            }
                            v_end += 1;
                        }
                    } else if key_lower == "authorization" {
                        while v_end < len && !is_token_delim(bytes[v_end]) {
                            v_end += 1;
                        }
                        if v_end < len && matches!(bytes[v_end], b' ' | b'\t') {
                            let mut next = v_end;
                            while next < len && matches!(bytes[next], b' ' | b'\t') {
                                next += 1;
                            }
                            while next < len && !is_token_delim(bytes[next]) {
                                next += 1;
                            }
                            v_end = next;
                        }
                    } else {
                        while v_end < len && !is_token_delim(bytes[v_end]) {
                            v_end += 1;
                        }
                    }
                    out.push_str(&raw[i..k_end]);
                    if let Some(q) = closed_quote {
                        out.push(q as char);
                    }
                    out.push(sep_char);
                    if closed_quote.is_some() {
                        out.push_str("\"<redacted>\"");
                    } else {
                        out.push_str("<redacted>");
                    }
                    i = v_end;
                    continue;
                }
            }
        }

        if bytes[i].is_ascii_alphabetic() {
            let mut j = i;
            while j < len
                && (bytes[j].is_ascii_alphanumeric()
                    || matches!(bytes[j], b'+' | b'-' | b'.'))
            {
                j += 1;
            }
            if j + 3 <= len && &bytes[j..j + 3] == b"://" {
                let auth_start = j + 3;
                let mut token_end = auth_start;
                while token_end < len
                    && !bytes[token_end].is_ascii_whitespace()
                    && !matches!(
                        bytes[token_end],
                        b'"' | b'\'' | b')' | b']' | b'>' | b',' | b';'
                    )
                {
                    token_end += 1;
                }
                let url_slice = &raw[auth_start..token_end];
                let authority_end = url_slice
                    .find(['/', '?', '#'])
                    .unwrap_or(url_slice.len());
                let authority = &url_slice[..authority_end];
                if let Some(at_pos) = authority.rfind('@') {
                    out.push_str(&raw[i..auth_start]);
                    out.push_str("<redacted>@");
                    out.push_str(&url_slice[at_pos + 1..]);
                    i = token_end;
                    continue;
                }
            }
        }

        let scan_win_path_end = |start: usize| -> usize {
            let mut end = start;
            let mut open_parens: usize = 0;
            loop {
                while end < len && !bytes[end].is_ascii_whitespace() {
                    let b = bytes[end];
                    if matches!(b, b'"' | b'\'' | b']' | b'>' | b',' | b';') {
                        break;
                    }
                    if b == b'(' {
                        open_parens += 1;
                    } else if b == b')' {
                        if open_parens > 0 {
                            open_parens -= 1;
                        } else {
                            break;
                        }
                    }
                    end += 1;
                }
                if end + 1 < len && bytes[end] == b' ' {
                    let mut look = end + 1;
                    let mut look_parens = open_parens;
                    let mut has_path_hint = false;
                    while look < len && !bytes[look].is_ascii_whitespace() {
                        let b = bytes[look];
                        if matches!(b, b'"' | b'\'' | b']' | b'>' | b',' | b';') {
                            break;
                        }
                        if b == b'(' {
                            look_parens += 1;
                        } else if b == b')' {
                            if look_parens > 0 {
                                look_parens -= 1;
                            } else {
                                break;
                            }
                        }
                        if b == b'\\' || b == b'/' || b == b'.' {
                            has_path_hint = true;
                        }
                        look += 1;
                    }
                    if has_path_hint && look > end + 1 {
                        end = look;
                        open_parens = look_parens;
                        continue;
                    }
                }
                break;
            }
            end
        };

        if i + 2 < len && bytes[i] == b'\\' && bytes[i + 1] == b'\\' {
            let end = scan_win_path_end(i + 2);
            out.push_str("<redacted-path>");
            i = end;
            continue;
        }

        if i + 2 < len
            && bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && (bytes[i + 2] == b'\\' || bytes[i + 2] == b'/')
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
        {
            let end = scan_win_path_end(i + 3);
            out.push_str("<redacted-path>");
            i = end;
            continue;
        }

        let ch = raw[i..].chars().next().expect("valid UTF-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

pub fn sanitize_pool_run_snapshot(snap: &mut PoolRunSnapshot) {
    for acct in snap.accounts.values_mut() {
        if let Some(err) = acct.error.as_deref() {
            acct.error = Some(sanitize_public_error(err));
        }
        if let Some(reason) = acct.blocked_reason.as_deref() {
            acct.blocked_reason = Some(sanitize_public_error(reason));
        }
        if let Some(reason) = acct.disconnect_reason.as_deref() {
            acct.disconnect_reason = Some(sanitize_public_error(reason));
        }
        if let Some(label) = acct.clash_node_label.as_deref() {
            acct.clash_node_label = Some(sanitize_public_error(label));
        }
        if let Some(ref mut eng) = acct.engine {
            if let Some(err) = eng.error.as_deref() {
                eng.error = Some(sanitize_public_error(err));
            }
            for act in &mut eng.strategy_actions {
                *act = sanitize_public_error(act);
            }
        }
    }
}

pub fn log_and_sanitize_error(context: &str, raw: &str) -> String {
    let clean = sanitize_public_error(raw);
    eprintln!("[daemon] {context}: {clean}");
    clean
}
