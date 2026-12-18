use crate::pool_types::{
    load_clash_nodes_from_source, load_clash_nodes_with_stamp, load_tbh_vault_credential,
    read_tbh_cm_hint_endpoint, session_ledger_path, LoadedSteamCredential,
};
use a3_proxy::clash::{ManagedMihomoPool, ParsedClashNode};
use a3_proxy::network_store::{
    AccountNetworkBinding, AccountNetworkData, AccountNetworkStore, ManagedProxy,
    ManagedProxyProtocol, ProxyCheckRecord, ProxyVerificationRecord,
};
use a3_proxy::probe::{double_probe_proxy_with_endpoints, ProbeEndpoints};
use a3_proxy::ProxySpec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Write as _;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ACCOUNTS_STORE_FILE: &str = "accounts.dpapi.json";
const ACCOUNTS_STORE_SCHEMA: &str = "a3-accounts-v1";

pub fn is_valid_steam_id64(raw: &str) -> bool {
    raw.starts_with("7656119") && raw.len() == 17 && raw.bytes().all(|b| b.is_ascii_digit())
}

/// Canonicalizes `(profile, optional steam_id)` into `("m-<17-digit>", "<17-digit>")`.
/// Fails closed if both are provided and disagree, or if neither yields a valid SteamID64.
pub fn canonicalize_account_identity(
    profile: &str,
    steam_id_opt: Option<&str>,
) -> std::result::Result<(String, String), String> {
    let profile_trimmed = profile.trim();
    let opt_trimmed = steam_id_opt.map(str::trim).filter(|s| !s.is_empty());

    let profile_sid = if profile_trimmed.is_empty() {
        None
    } else {
        let candidate = profile_trimmed
            .strip_prefix("m-")
            .unwrap_or(profile_trimmed);
        if !is_valid_steam_id64(candidate) {
            return Err(format!(
                "invalid profile {profile:?}: expected m-<17-digit SteamID64> or <17-digit SteamID64>"
            ));
        }
        Some(candidate)
    };

    let opt_sid = match opt_trimmed {
        Some(s) => {
            if !is_valid_steam_id64(s) {
                return Err(format!("invalid steam_id {s:?}: expected 17-digit SteamID64"));
            }
            Some(s)
        }
        None => None,
    };

    let sid = match (profile_sid, opt_sid) {
        (Some(p), Some(s)) if p != s => {
            return Err(format!(
                "profile ({profile_trimmed}) and steam_id ({s}) identity mismatch"
            ));
        }
        (Some(p), _) => p,
        (None, Some(s)) => s,
        (None, None) => {
            return Err("missing account identity: provide profile or steam_id".to_string());
        }
    };

    Ok((format!("m-{sid}"), sid.to_string()))
}

fn reject_if_redirected_entry(path: &Path) -> std::result::Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing symlinked path inside data_dir: {}",
                    path.display()
                ));
            }
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt as _;
                const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
                if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(format!(
                        "refusing reparse-point path inside data_dir: {}",
                        path.display()
                    ));
                }
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("failed to inspect {}: {err}", path.display())),
    }
}

/// Returns the isolated per-account SQLite ledger path:
/// - Live mode: `<data_dir>/accounts/<canonical_profile>/ledger.sqlite`
/// - Loopback/fixture mode: `<data_dir>/loopback-accounts/<canonical_profile>/ledger.sqlite`
/// Rejects symlinks/reparse points on bucket, account dir, and ledger file, and enforces bucket containment.
pub fn account_ledger_path_for_mode(
    data_dir: &Path,
    canonical_profile: &str,
    loopback_mode: bool,
) -> std::result::Result<PathBuf, String> {
    let (norm_profile, _) = canonicalize_account_identity(canonical_profile, None)?;
    let base = guard_data_dir(data_dir)?;
    let bucket = if loopback_mode {
        "loopback-accounts"
    } else {
        "accounts"
    };
    let raw_bucket_dir = base.join(bucket);
    reject_if_redirected_entry(&raw_bucket_dir)?;
    let guarded_bucket_dir = guard_data_dir(&raw_bucket_dir)?;
    if !a3_win::layout::contains_location(&base, &guarded_bucket_dir)
        || guarded_bucket_dir
            .file_name()
            .and_then(|n| n.to_str())
            .is_none_or(|n| !n.eq_ignore_ascii_case(bucket))
    {
        return Err(format!(
            "refusing redirected ledger bucket path: {} is not {bucket} under {}",
            guarded_bucket_dir.display(),
            base.display()
        ));
    }

    let raw_acct_dir = guarded_bucket_dir.join(&norm_profile);
    reject_if_redirected_entry(&raw_acct_dir)?;
    let guarded_acct_dir = guard_data_dir(&raw_acct_dir)?;
    if !a3_win::layout::contains_location(&guarded_bucket_dir, &guarded_acct_dir)
        || a3_win::layout::same_location(&guarded_bucket_dir, &guarded_acct_dir)
    {
        return Err(format!(
            "refusing cross-bucket account ledger path: {} is not inside {}",
            guarded_acct_dir.display(),
            guarded_bucket_dir.display()
        ));
    }

    let ledger_path = guarded_acct_dir.join("ledger.sqlite");
    reject_if_redirected_entry(&ledger_path)?;
    match std::fs::symlink_metadata(&ledger_path) {
        Ok(meta) if !meta.is_file() => {
            return Err(format!(
                "account ledger path exists but is not a regular file: {}",
                ledger_path.display()
            ));
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "failed to stat account ledger {}: {err}",
                ledger_path.display()
            ));
        }
    }
    Ok(ledger_path)
}

/// Checks whether `canonical_profile` has an active block.
/// In live mode, checks `<data_dir>/accounts/<profile>/ledger.sqlite` AND read-only legacy
/// `<data_dir>/session-ledger.sqlite` (querying BOTH canonical `m-<steamId>` and bare `<steamId>`).
/// In loopback mode, checks ONLY `<data_dir>/loopback-accounts/<profile>/ledger.sqlite`.
pub fn check_existing_account_block(
    data_dir: &Path,
    canonical_profile: &str,
    loopback_mode: bool,
) -> std::result::Result<Option<a3_ledger::AccountBlock>, String> {
    let (norm_profile, steam_id) = canonicalize_account_identity(canonical_profile, None)?;
    let primary_db = account_ledger_path_for_mode(data_dir, &norm_profile, loopback_mode)?;
    if primary_db.is_file() {
        if let Some(block) = a3_ledger::get_account_block(&primary_db, &norm_profile)
            .map_err(|e| format!("failed to read account block state: {e}"))?
        {
            return Ok(Some(block));
        }
    }
    if !loopback_mode {
        let legacy_db = session_ledger_path(data_dir);
        if legacy_db.is_file() {
            for key in [norm_profile.as_str(), steam_id.as_str()] {
                if let Some(block) = a3_ledger::get_account_block(&legacy_db, key)
                    .map_err(|e| format!("failed to read legacy session ledger block state: {e}"))?
                {
                    return Ok(Some(block));
                }
            }
        }
    }
    Ok(None)
}

/// Explicit proxy binding resolution for a Steam account (P0-3: never conflate quarantined/disabled
/// bindings with `Unbound` and never fall back to shared proxies on `BlockedOrInvalid`).
#[derive(Debug, Clone)]
pub enum AccountProxyBindingResolution {
    Unbound,
    Direct,
    ClashSelector(String),
    ManualProxy(ProxySpec),
    BlockedOrInvalid(String),
}

struct TempFileCleanupGuard {
    path: Option<PathBuf>,
}

impl TempFileCleanupGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> &Path {
        self.path.as_deref().expect("TempFileCleanupGuard disarmed")
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileCleanupGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// P0-6 guard: canonicalizes `data_dir` and rejects any path overlapping TBH's formal
/// `.private/app` or `.private/app-rs` directories before any write occurs.
pub fn guard_data_dir(data_dir: &Path) -> std::result::Result<PathBuf, String> {
    let canonical = a3_win::layout::canonical_location(data_dir)
        .map_err(|e| format!("invalid data_dir {}: {e}", data_dir.display()))?;
    a3_win::layout::reject_formal_ancestors(&canonical)
        .map_err(|e| format!("refusing to access TBH formal directory: {e}"))?;

    // Defense-in-depth: also block any canonical path containing `TBH\.private\app` or
    // `TBH\.private\app-rs` even if launcher/sqlite marker files are absent.
    let normal_parts: Vec<String> = canonical
        .components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_string_lossy().to_ascii_lowercase()),
            _ => None,
        })
        .collect();
    for idx in 0..normal_parts.len() {
        if normal_parts[idx] == ".private" {
            let has_tbh_ancestor = normal_parts[..idx].iter().any(|p| p == "tbh");
            let next_is_formal = normal_parts
                .get(idx + 1)
                .is_some_and(|p| p == "app" || p == "app-rs");
            if has_tbh_ancestor && next_is_formal {
                return Err(format!(
                    "refusing to write inside protected TBH formal path: {}",
                    canonical.display()
                ));
            }
        }
    }
    Ok(canonical)
}

#[cfg(windows)]
fn replace_file_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
    extern "system" {
        fn MoveFileExW(
            lp_existing_file_name: *const u16,
            lp_new_file_name: *const u16,
            dw_flags: u32,
        ) -> i32;
    }
    let src_w: Vec<u16> = src
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let dst_w: Vec<u16> = dst
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // Atomic replacement via MoveFileExW — NEVER delete `dst` beforehand.
    let ok = unsafe {
        MoveFileExW(
            src_w.as_ptr(),
            dst_w.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok != 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(windows))]
fn replace_file_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::rename(src, dst)
}

struct AccountsStoreLockGuard {
    _file: std::fs::File,
}

fn acquire_accounts_store_lock(data_dir: &Path) -> std::result::Result<AccountsStoreLockGuard, String> {
    std::fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed to create data_dir: {e}"))?;
    let lock_path = data_dir.join(format!("{ACCOUNTS_STORE_FILE}.lock"));
    let mut last_err = None;
    for attempt in 0..40 {
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).write(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt as _;
            opts.share_mode(0);
        }
        match opts.open(&lock_path) {
            Ok(file) => return Ok(AccountsStoreLockGuard { _file: file }),
            Err(err) => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(25 * ((attempt % 8) + 1)));
            }
        }
    }
    Err(format!(
        "failed to acquire accounts store lock {}: {}",
        lock_path.display(),
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "lock busy".into())
    ))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredAccountEntry {
    pub profile: String,
    pub steam_id: String,
    pub account: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cm_endpoint: Option<String>,
    pub source: String,
    pub imported_at_ms: i64,
    #[serde(default)]
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
}

impl Drop for StoredAccountEntry {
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
        if let Some(ref mut s) = self.shared_secret {
            unsafe {
                for b in s.as_bytes_mut() {
                    std::ptr::write_volatile(b, 0);
                }
            }
            s.clear();
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountsStoreData {
    schema: String,
    accounts: BTreeMap<String, StoredAccountEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    disabled_quarantine: BTreeMap<String, String>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn load_accounts_store_unlocked(data_dir: &Path) -> std::result::Result<AccountsStoreData, String> {
    let path = data_dir.join(ACCOUNTS_STORE_FILE);
    if !path.is_file() {
        return Ok(AccountsStoreData {
            schema: ACCOUNTS_STORE_SCHEMA.to_string(),
            accounts: BTreeMap::new(),
            disabled_quarantine: BTreeMap::new(),
        });
    }
    let raw = std::fs::read(&path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let env: Value = serde_json::from_slice(&raw)
        .map_err(|_| "accounts.dpapi.json envelope malformed".to_string())?;
    if env.get("format").and_then(Value::as_str) != Some("a3-dpapi-v1") {
        return Err("unsupported accounts store format".to_string());
    }
    let encrypted = env
        .get("encrypted")
        .and_then(Value::as_str)
        .ok_or_else(|| "accounts store missing encrypted field".to_string())?;
    let data: AccountsStoreData = a3_win::dpapi::dpapi_unprotect_json(encrypted)
        .map_err(|_| "DPAPI unprotect failed for accounts.dpapi.json".to_string())?;
    if data.schema != ACCOUNTS_STORE_SCHEMA {
        return Err("accounts store schema mismatch".to_string());
    }
    Ok(data)
}

fn load_accounts_store(data_dir: &Path) -> std::result::Result<AccountsStoreData, String> {
    let path = data_dir.join(ACCOUNTS_STORE_FILE);
    if !path.is_file() {
        return Ok(AccountsStoreData {
            schema: ACCOUNTS_STORE_SCHEMA.to_string(),
            accounts: BTreeMap::new(),
            disabled_quarantine: BTreeMap::new(),
        });
    }
    let _lock = acquire_accounts_store_lock(data_dir)?;
    load_accounts_store_unlocked(data_dir)
}

fn save_accounts_store_unlocked(
    data_dir: &Path,
    data: &AccountsStoreData,
) -> std::result::Result<(), String> {
    let data_dir = guard_data_dir(data_dir)?;
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("failed to create data_dir: {e}"))?;
    let encrypted = a3_win::dpapi::dpapi_protect_json(data)
        .map_err(|e| format!("DPAPI protect failed for accounts store: {e}"))?;
    let env = serde_json::to_vec_pretty(&json!({
        "format": "a3-dpapi-v1",
        "schema": ACCOUNTS_STORE_SCHEMA,
        "encrypted": encrypted,
    }))
    .map_err(|e| format!("encode accounts envelope failed: {e}"))?;
    let path = data_dir.join(ACCOUNTS_STORE_FILE);
    let tmp = data_dir.join(format!("{ACCOUNTS_STORE_FILE}.{}.tmp", uuid::Uuid::new_v4()));
    let mut tmp_guard = TempFileCleanupGuard::new(tmp);
    {
        let mut file = std::fs::File::create(tmp_guard.path())
            .map_err(|e| format!("create temp accounts store failed: {e}"))?;
        file.write_all(&env)
            .map_err(|e| format!("write temp accounts store failed: {e}"))?;
        file.sync_all()
            .map_err(|e| format!("fsync temp accounts store failed: {e}"))?;
    }
    let mut last_err = None;
    for attempt in 0..8 {
        match replace_file_atomic(tmp_guard.path(), &path) {
            Ok(()) => {
                tmp_guard.disarm();
                return Ok(());
            }
            Err(err) => {
                // Never delete `path` before replacement succeeds; only retry brief AV/sharing locks.
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(25 * (attempt + 1)));
            }
        }
    }
    Err(format!(
        "atomic replace accounts store failed for {}: {}",
        path.display(),
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "unknown error".into())
    ))
}

#[allow(dead_code)]
fn save_accounts_store(data_dir: &Path, data: &AccountsStoreData) -> std::result::Result<(), String> {
    let data_dir = guard_data_dir(data_dir)?;
    let _lock = acquire_accounts_store_lock(&data_dir)?;
    save_accounts_store_unlocked(&data_dir, data)
}

pub fn list_pool_accounts(
    data_dir: &Path,
) -> std::result::Result<Vec<StoredAccountEntry>, String> {
    let store = load_accounts_store(data_dir)?;
    Ok(store.accounts.into_values().collect())
}

/// Strictly read-only snapshot of `accounts.dpapi.json` without creating or holding `.lock`.
/// Safe because writers publish via atomic `MoveFileExW`; validates regular file / reparse / hard-link invariants.
pub fn list_pool_accounts_readonly(
    data_dir: &Path,
) -> std::result::Result<Vec<StoredAccountEntry>, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let path = data_dir.join(ACCOUNTS_STORE_FILE);
    if !crate::pool_types::check_regular_db_file(&path)? {
        return Ok(Vec::new());
    }
    let store = load_accounts_store_unlocked(&data_dir)?;
    Ok(store.accounts.into_values().collect())
}

#[allow(dead_code)]
pub fn load_accounts_store_snapshot(
    data_dir: &Path,
) -> std::result::Result<BTreeMap<String, LoadedSteamCredential>, String> {
    let store = load_accounts_store(data_dir)?;
    let mut out = BTreeMap::new();
    for (sid, entry) in store.accounts {
        out.insert(
            sid,
            LoadedSteamCredential {
                steam_id: entry.steam_id.clone(),
                account: entry.account.clone(),
                refresh_token: entry.refresh_token.clone(),
                password: entry.password.clone(),
                identity_secret: entry.identity_secret.clone(),
                endpoint: entry.cm_endpoint.clone(),
            },
        );
    }
    Ok(out)
}

/// Single locked DPAPI load returning BOTH credentials and disabled/quarantined account map
/// (avoids double DPAPI decrypt and TOCTOU window during multi-account pool startup).
pub fn load_accounts_store_with_disabled(
    data_dir: &Path,
) -> std::result::Result<
    (
        BTreeMap<String, LoadedSteamCredential>,
        BTreeMap<String, Option<String>>,
    ),
    String,
> {
    let store = load_accounts_store(data_dir)?;
    let mut creds = BTreeMap::new();
    let mut disabled = BTreeMap::new();
    for (sid, entry) in store.accounts {
        if entry.disabled {
            disabled.insert(sid.clone(), entry.disabled_reason.clone());
        }
        creds.insert(
            sid,
            LoadedSteamCredential {
                steam_id: entry.steam_id.clone(),
                account: entry.account.clone(),
                refresh_token: entry.refresh_token.clone(),
                password: entry.password.clone(),
                identity_secret: entry.identity_secret.clone(),
                endpoint: entry.cm_endpoint.clone(),
            },
        );
    }
    Ok((creds, disabled))
}

pub fn load_credential_from_pool(
    data_dir: &Path,
    steam_id_or_profile: &str,
) -> std::result::Result<LoadedSteamCredential, String> {
    let steam_id = steam_id_or_profile
        .trim()
        .strip_prefix("m-")
        .unwrap_or(steam_id_or_profile.trim());
    let store = load_accounts_store(data_dir)?;
    let entry = store.accounts.get(steam_id).ok_or_else(|| {
        format!("steamId {steam_id} not found in A3 accounts pool (run `import-tbh-accounts` first)")
    })?;
    if entry.disabled {
        let reason = entry
            .disabled_reason
            .as_deref()
            .unwrap_or("account disabled/quarantined in pool");
        return Err(format!(
            "ACCOUNT_DISABLED: {} ({})",
            entry.profile,
            crate::pool_types::sanitize_public_error(reason)
        ));
    }
    Ok(LoadedSteamCredential {
        steam_id: entry.steam_id.clone(),
        account: entry.account.clone(),
        refresh_token: entry.refresh_token.clone(),
        password: entry.password.clone(),
        identity_secret: entry.identity_secret.clone(),
        endpoint: entry.cm_endpoint.clone(),
    })
}

#[derive(Debug, Clone)]
pub struct ImportTbhAccountsArgs {
    pub data_dir: PathBuf,
    pub tbh_root: PathBuf,
    pub limit: Option<usize>,
    pub include_active_rs: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportTbhAccountsReport {
    pub ok: bool,
    pub tbh_root: String,
    pub scanned_managed_dirs: usize,
    pub skipped_active_rs: usize,
    pub skipped_banned_or_unavailable: usize,
    pub skipped_missing_or_invalid_cred: usize,
    pub imported_count: usize,
    pub total_pool_accounts: usize,
    pub sample_profiles: Vec<String>,
}

/// Read-only import of idle TBH Steam credentials into A3's independent DPAPI account store.
/// Never writes to TBH directories and skips active TBH managed-rs / banned / unavailable accounts by default.
pub fn import_tbh_accounts(
    args: ImportTbhAccountsArgs,
) -> std::result::Result<ImportTbhAccountsReport, String> {
    let data_dir = guard_data_dir(&args.data_dir)?;
    let managed_root = args.tbh_root.join(".private").join("app").join("managed");
    if !managed_root.is_dir() {
        return Err(format!(
            "TBH managed directory not found: {}",
            managed_root.display()
        ));
    }
    let app_rs = args.tbh_root.join(".private").join("app-rs");
    let app_dir = args.tbh_root.join(".private").join("app");
    let mut active_rs = HashSet::new();
    let mut blocked_archives = HashSet::new();
    let managed_rs_dir = app_rs.join("managed-rs");
    match std::fs::read_dir(&managed_rs_dir) {
        Ok(rd) => {
            for e in rd {
                let entry = e.map_err(|err| {
                    format!(
                        "failed to iterate {}: {err} (fail-closed to protect active TBH accounts)",
                        managed_rs_dir.display()
                    )
                })?;
                if let Some(name) = entry.file_name().to_str() {
                    active_rs.insert(name.to_ascii_lowercase());
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) if !args.include_active_rs => {
            return Err(format!(
                "failed to read {} ({err}); refusing TBH import without --include-active-rs",
                managed_rs_dir.display()
            ));
        }
        Err(_) => {}
    }
    for root in [&app_rs, &app_dir] {
        match std::fs::read_dir(root) {
            Ok(rd) => {
                for e in rd {
                    let entry = e.map_err(|err| {
                        format!(
                            "failed to iterate {} while checking banned/unavailable archives: {err} (fail-closed)",
                            root.display()
                        )
                    })?;
                    if let Some(dir_name) = entry.file_name().to_str() {
                        let lower = dir_name.to_ascii_lowercase();
                        if lower.contains("banned") || lower.contains("unavailable") {
                            let archive_path = entry.path();
                            let sub = std::fs::read_dir(&archive_path).map_err(|err| {
                                format!(
                                    "failed to read banned/unavailable archive {}: {err} (fail-closed)",
                                    archive_path.display()
                                )
                            })?;
                            for item in sub {
                                let item = item.map_err(|err| {
                                    format!(
                                        "failed to iterate banned/unavailable archive {}: {err} (fail-closed)",
                                        archive_path.display()
                                    )
                                })?;
                                if let Some(n) = item.file_name().to_str() {
                                    blocked_archives.insert(n.to_ascii_lowercase());
                                }
                            }
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "failed to read {} while checking banned/unavailable archives: {err} (fail-closed)",
                    root.display()
                ));
            }
        }
    }

    let _lock = acquire_accounts_store_lock(&data_dir)?;
    let mut store = load_accounts_store_unlocked(&data_dir)?;
    // Evict any previously imported pool entries that became active in TBH managed-rs or banned/unavailable.
    store.accounts.retain(|_, existing| {
        let lower_prof = existing.profile.to_ascii_lowercase();
        if blocked_archives.contains(&lower_prof) {
            return false;
        }
        if !args.include_active_rs && active_rs.contains(&lower_prof) {
            return false;
        }
        true
    });
    let mut entries: Vec<PathBuf> = std::fs::read_dir(&managed_root)
        .map_err(|e| format!("failed to read {}: {e}", managed_root.display()))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    entries.sort();

    let mut scanned = 0usize;
    let mut skipped_active_rs = 0usize;
    let mut skipped_banned = 0usize;
    let mut skipped_invalid = 0usize;
    let mut imported = 0usize;
    let ts = now_ms();

    for dir in entries {
        let Some(name) = dir.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(steam_id) = name.strip_prefix("m-") else {
            continue;
        };
        if !(steam_id.starts_with("7656119")
            && steam_id.len() == 17
            && steam_id.bytes().all(|b| b.is_ascii_digit()))
        {
            continue;
        }
        scanned += 1;

        let lower_name = name.to_ascii_lowercase();
        if blocked_archives.contains(&lower_name) {
            skipped_banned += 1;
            continue;
        }
        if !args.include_active_rs && active_rs.contains(&lower_name) {
            skipped_active_rs += 1;
            continue;
        }
        if let Some(limit) = args.limit {
            if imported >= limit {
                break;
            }
        }

        let vault_dir = dir.join("vault");
        match load_tbh_vault_credential(&vault_dir, steam_id) {
            Ok(cred) => {
                let cm = cred
                    .endpoint
                    .clone()
                    .or_else(|| read_tbh_cm_hint_endpoint(&vault_dir));
                let prev_entry = store.accounts.get(steam_id);
                let preserved_identity = cred
                    .identity_secret
                    .clone()
                    .or_else(|| prev_entry.and_then(|prev| prev.identity_secret.clone()));
                let preserved_shared =
                    prev_entry.and_then(|prev| prev.shared_secret.clone());
                let quarantine_reason = store.disabled_quarantine.get(steam_id).cloned();
                let preserved_disabled =
                    prev_entry.is_some_and(|prev| prev.disabled) || quarantine_reason.is_some();
                let preserved_disabled_reason = prev_entry
                    .and_then(|prev| prev.disabled_reason.clone())
                    .or(quarantine_reason);
                store.accounts.insert(
                    steam_id.to_string(),
                    StoredAccountEntry {
                        profile: name.to_string(),
                        steam_id: steam_id.to_string(),
                        account: cred.account.clone(),
                        refresh_token: cred.refresh_token.clone(),
                        password: cred.password.clone(),
                        identity_secret: preserved_identity,
                        shared_secret: preserved_shared,
                        cm_endpoint: cm,
                        source: "tbh-readonly-import".to_string(),
                        imported_at_ms: ts,
                        disabled: preserved_disabled,
                        disabled_reason: preserved_disabled_reason,
                    },
                );
                imported += 1;
            }
            Err(_) => {
                skipped_invalid += 1;
            }
        }
    }

    save_accounts_store_unlocked(&data_dir, &store)?;
    let sample_profiles = store
        .accounts
        .values()
        .take(8)
        .map(|a| a.profile.clone())
        .collect();

    Ok(ImportTbhAccountsReport {
        ok: true,
        tbh_root: args.tbh_root.to_string_lossy().to_string(),
        scanned_managed_dirs: scanned,
        skipped_active_rs,
        skipped_banned_or_unavailable: skipped_banned,
        skipped_missing_or_invalid_cred: skipped_invalid,
        imported_count: imported,
        total_pool_accounts: store.accounts.len(),
        sample_profiles,
    })
}

#[derive(Debug, Clone)]
pub struct ImportClashProxiesArgs {
    pub data_dir: PathBuf,
    pub clash_config: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    pub probe_limit: usize,
    pub auto_bind: bool,
    pub max_accounts_per_exit: usize,
    pub rebind_existing: bool,
    /// Self-heal mode: preserves disabled network bindings, direct bindings, manual/non-Clash
    /// proxies, and healthy in-config Clash bindings; ONLY rebinds unbound or unhealthy/rotated
    /// Clash bindings and records `previous_proxy_id`.
    pub rebind_unhealthy_only: bool,
    /// Optional minimum ready proxy floor enforced BEFORE persisting any binding rewrites.
    pub min_ready_proxies: Option<usize>,
    /// Optional priority Clash node fingerprints/labels to move to the front of the probe queue
    /// so suspect nodes beyond `probe_limit` are always freshly re-probed and invalidated if dead.
    pub priority_fingerprints: Vec<String>,
    /// Optional cooperative shutdown channel to abort long probe loops promptly.
    pub stop_rx: Option<tokio::sync::watch::Receiver<bool>>,
    pub timeout_secs: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportClashProxiesReport {
    pub ok: bool,
    pub executable: Option<String>,
    pub config_path: String,
    pub parsed_supported_nodes: usize,
    pub probed_count: usize,
    pub ready_count: usize,
    pub stored_proxy_count: usize,
    pub bound_account_count: usize,
}

/// Imports nodes from the local Clash Verge config into A3's DPAPI `account-network.dpapi.json`,
/// optionally probing top N nodes via an isolated temporary Mihomo core and binding accounts.
/// Stops all temporary Mihomo cores before returning so zero background processes linger.
pub async fn import_clash_proxies(
    args: ImportClashProxiesArgs,
) -> std::result::Result<ImportClashProxiesReport, String> {
    let data_dir = guard_data_dir(&args.data_dir)?;
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("failed to create data_dir: {e}"))?;
    let (exe_opt, cfg_path, doc, probe_stamp) =
        load_clash_nodes_with_stamp(args.clash_config.as_deref(), args.allow_insecure_tls)?;
    let mut supported: Vec<_> = doc.nodes.into_iter().filter(|n| n.supported).collect();
    if supported.is_empty() {
        return Err("no supported Clash nodes found in config".to_string());
    }
    if !args.priority_fingerprints.is_empty() {
        let prio_set: HashSet<&str> = args
            .priority_fingerprints
            .iter()
            .map(String::as_str)
            .collect();
        supported.sort_by_key(|n| {
            let is_prio = prio_set.contains(n.fingerprint.as_str())
                || prio_set.contains(n.label.as_str());
            !is_prio
        });
    }

    let mut probed_count = 0usize;

    // Optionally double-probe top N nodes using an isolated Mihomo core to verify fixed exit IP,
    // and stop immediately after so zero background processes linger.
    // Record BOTH passing and failing fresh probes so failed/rotating probes invalidate stale fixed exits.
    let mut probe_results: BTreeMap<String, (ProxyCheckRecord, bool, ProxyVerificationRecord)> =
        BTreeMap::new();
    if args.probe_limit > 0 {
        let exe = exe_opt.as_ref().ok_or_else(|| {
            "cannot probe Clash nodes: Mihomo executable not found".to_string()
        })?;
        let pool = ManagedMihomoPool::new(data_dir.clone());
        let batch_cap = args.probe_limit.min(supported.len());
        let timeout = Duration::from_secs(args.timeout_secs.clamp(5, 30));
        let endpoints = ProbeEndpoints::default();

        async fn wait_for_stop_signal(rx: &mut tokio::sync::watch::Receiver<bool>) {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    if !*rx.borrow() {
                        std::future::pending::<()>().await;
                    }
                    break;
                }
            }
        }

        const PROBE_CONCURRENCY: usize = 8;
        let probe_sem = std::sync::Arc::new(tokio::sync::Semaphore::new(PROBE_CONCURRENCY));
        // Batch up to 128 nodes into a single ephemeral Mihomo core instead of spawning 17 serial 6-node cores.
        // If batch validation rejects a malformed node, fall back to smaller chunks so healthy nodes still probe.
        let mut probe_batches: Vec<Vec<ParsedClashNode>> = Vec::new();
        for batch in supported[..batch_cap].chunks(ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES) {
            let clean = pool.isolate_malformed_pool_nodes(exe, batch).await;
            if !clean.is_empty() {
                probe_batches.push(clean);
            }
        }

        for chunk in probe_batches {
            if args.stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                pool.stop_all();
                return Err(
                    "CANCELLED_BY_SHUTDOWN: proxy probe aborted before spawning probe group"
                        .to_string(),
                );
            }
            let snap_opt = if let Some(ref rx) = args.stop_rx {
                let mut rx_clone = rx.clone();
                tokio::select! {
                    biased;
                    _ = wait_for_stop_signal(&mut rx_clone) => None,
                    res = pool.spawn_ephemeral_pool_group(exe, &chunk) => Some(res),
                }
            } else {
                Some(pool.spawn_ephemeral_pool_group(exe, &chunk).await)
            };
            let Some(snap_res) = snap_opt else {
                pool.stop_all();
                return Err(
                    "CANCELLED_BY_SHUTDOWN: proxy probe cancelled while starting Mihomo probe group"
                        .to_string(),
                );
            };
            let snap = match snap_res {
                Ok(s) => s,
                Err(e) if chunk.len() <= ManagedMihomoPool::MAX_PROBE_GROUP_NODES => {
                    eprintln!("[proxy-probe] skipping malformed probe chunk ({} nodes): {e}", chunk.len());
                    continue;
                }
                Err(e) => {
                    return Err(format!("failed to start temporary Mihomo probe group: {e}"));
                }
            };

            let mut set = tokio::task::JoinSet::new();
            for binding in snap.nodes.clone() {
                let sem = probe_sem.clone();
                let ep = endpoints.clone();
                let stop_rx_opt = args.stop_rx.clone();
                set.spawn(async move {
                    let Ok(_permit) = sem.acquire_owned().await else {
                        return None;
                    };
                    if stop_rx_opt.as_ref().is_some_and(|rx| *rx.borrow()) {
                        return None;
                    }
                    let proxy_url = format!(
                        "http://{}:{}@127.0.0.1:{}/",
                        binding.username, binding.password, binding.port
                    );
                    let Ok(spec) = ProxySpec::parse(Some(&proxy_url)) else {
                        return None;
                    };
                    let ts = now_ms();
                    let rep_opt = if let Some(mut rx_clone) = stop_rx_opt {
                        tokio::select! {
                            biased;
                            _ = wait_for_stop_signal(&mut rx_clone) => None,
                            rep = double_probe_proxy_with_endpoints(&spec, timeout, &ep) => Some(rep),
                        }
                    } else {
                        Some(double_probe_proxy_with_endpoints(&spec, timeout, &ep).await)
                    };
                    rep_opt.map(|rep| (binding.fingerprint, ts, rep))
                });
            }

            let mut cancelled = false;
            while let Some(joined) = set.join_next().await {
                if args.stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    cancelled = true;
                    set.abort_all();
                    break;
                }
                if let Ok(Some((fp, ts, rep))) = joined {
                    probed_count += 1;
                    if rep.ok && rep.fixed_exit {
                        probe_results.insert(
                            fp,
                            (
                                ProxyCheckRecord {
                                    at: ts,
                                    exit: rep.exit.clone().unwrap_or_default(),
                                    steam_ok: rep.steam_ok,
                                    backend_ok: rep.backend_ok,
                                    latency_ms: rep.latency_ms,
                                },
                                true,
                                ProxyVerificationRecord {
                                    at: ts,
                                    status: "ok".to_string(),
                                    observed_exit: rep.exit,
                                    message: None,
                                },
                            ),
                        );
                    } else {
                        let rotating = rep.first_exit.is_some()
                            && rep.second_exit.is_some()
                            && rep.first_exit != rep.second_exit;
                        probe_results.insert(
                            fp,
                            (
                                ProxyCheckRecord {
                                    at: ts,
                                    exit: String::new(),
                                    steam_ok: false,
                                    backend_ok: false,
                                    latency_ms: rep.latency_ms,
                                },
                                false,
                                ProxyVerificationRecord {
                                    at: ts,
                                    status: if rotating {
                                        "changed".to_string()
                                    } else {
                                        "failed".to_string()
                                    },
                                    observed_exit: rep.second_exit.or(rep.first_exit),
                                    message: rep.error,
                                },
                            ),
                        );
                    }
                }
            }
            pool.stop_group(&snap.group_id);
            if cancelled {
                pool.stop_all();
                return Err("CANCELLED_BY_SHUTDOWN: proxy probe cancelled mid-check".to_string());
            }
        }
    }

    tokio::task::spawn_blocking(move || {
        let accounts = if args.auto_bind {
            Some(load_accounts_store(&data_dir)?)
        } else {
            None
        };
        AccountNetworkStore::new(&data_dir)
            .update(|net_data| {
                if args.stop_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    return (Err("CANCELLED_BY_SHUTDOWN: proxy self-heal aborted before persisting".into()), false);
                }
                if args.rebind_unhealthy_only && net_data.failover.interrupted {
                    return (Err("proxy self-heal requires review of interrupted proxy failover".into()), false);
                }
                let active_path = crate::proxy_heal::resolve_watched_clash_path(args.clash_config.as_deref());
                if active_path.as_deref() != Some(cfg_path.as_path())
                    || crate::proxy_heal::hash_clash_config_file(&cfg_path).as_deref() != Ok(probe_stamp.as_str())
                {
                    return (Err("Clash subscription changed during probe; retry with the active configuration".into()), false);
                }
                let result = apply_clash_probe_results(
                    net_data, &args, &supported, &probe_results, accounts.as_ref(),
                );
                (result, true)
            })
            .map_err(|e| format!("failed to update account-network store: {e}"))?
            .map(|(ready_count, stored_proxy_count, bound_account_count)| ImportClashProxiesReport {
                ok: true,
                executable: exe_opt.map(|p| p.to_string_lossy().to_string()),
                config_path: cfg_path.to_string_lossy().to_string(),
                parsed_supported_nodes: supported.len(),
                probed_count,
                ready_count,
                stored_proxy_count,
                bound_account_count,
            })
    })
    .await
    .map_err(|e| format!("proxy store update join failed: {e}"))?
}

fn apply_clash_probe_results(
    net_data: &mut AccountNetworkData,
    args: &ImportClashProxiesArgs,
    supported: &[ParsedClashNode],
    probe_results: &BTreeMap<String, (ProxyCheckRecord, bool, ProxyVerificationRecord)>,
    accounts: Option<&AccountsStoreData>,
) -> std::result::Result<(usize, usize, usize), String> {
    let ts = now_ms();
    // Persist node metadata into `account-network.dpapi.json`.
    let mut imported_ids = Vec::new();
    for (idx, node) in supported.iter().enumerate() {
        let (check, fixed_exit, last_verification) = match probe_results.get(&node.fingerprint) {
            Some((rec, fixed, ver)) => (Some(rec.clone()), *fixed, Some(ver.clone())),
            None => (None, false, None),
        };
        let id = net_data.upsert_clash_proxy(ManagedProxy {
            id: format!("clash-{}", &node.fingerprint[..12]),
            label: node.label.clone(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".to_string(),
            port: (49000u16).saturating_add((idx as u16) % 10000),
            username: Some("wog".to_string()),
            password: None,
            fixed_exit,
            source: "clash-local-import".to_string(),
            clash_fingerprint: Some(node.fingerprint.clone()),
            clash_group_id: Some("clash-local-config".to_string()),
            clash_node_name: Some(node.label.clone()),
            check,
            last_verification,
            quarantine: None,
            created_at: ts,
        });
        imported_ids.push(id);
    }

    let imported_id_set: HashSet<&str> = imported_ids.iter().map(String::as_str).collect();
    let is_proxy_healthy_in_config = |p: &a3_proxy::network_store::ManagedProxy| -> bool {
        imported_id_set.contains(p.id.as_str())
            && p.is_ready()
            && p.fixed_exit
            && p.quarantine.is_none()
            && !p.is_exit_changed()
            && !net_data.is_public_proxy(p)
            && !p.last_verification.as_ref().is_some_and(|v| {
                v.status.eq_ignore_ascii_case("failed")
                    || v.status.eq_ignore_ascii_case("changed")
            })
    };
    // Count only non-public ready fixed-exit proxies present in this config (and probed in this
    // run when `probe_limit > 0`) so stale historical probes or public exits never inflate readiness.
    let private_ready_count = net_data
        .proxies
        .iter()
        .filter(|p| {
            is_proxy_healthy_in_config(p)
                && (args.probe_limit == 0
                    || p.clash_fingerprint
                        .as_deref()
                        .is_some_and(|fp| probe_results.contains_key(fp)))
        })
        .count();
    // Enforce optional minimum ready proxy floor BEFORE mutating any account bindings!
    if let Some(min_floor) = args.min_ready_proxies {
        if args.probe_limit > 0 && private_ready_count < min_floor {
            return Err(format!(
                "proxy self-heal private ready_count {} below configured floor {}",
                private_ready_count, min_floor
            ));
        }
    }

    // Auto-bind accounts from A3 pool to ready proxies present in the CURRENT Clash config first
    // (never bind to stale rotated fingerprints from earlier subscription refreshes!).
    if let Some(accounts) = accounts {
        if args.probe_limit > 0 && private_ready_count == 0 {
            return Err(
                "auto-bind refused: probe_limit > 0 but zero non-public Clash proxies passed fixed-exit double-probe"
                    .to_string(),
            );
        }
        let max_per_exit = args.max_accounts_per_exit.clamp(1, 20);
        let mut disabled_steam_ids: HashSet<&str> = accounts
            .accounts
            .iter()
            .filter(|(_, entry)| entry.disabled)
            .map(|(sid, _)| sid.as_str())
            .collect();
        for sid in accounts.disabled_quarantine.keys() {
            disabled_steam_ids.insert(sid.as_str());
        }
        let candidate_proxies: Vec<(String, Option<String>)> = {
            let ready: Vec<(String, Option<String>)> = net_data
                .proxies
                .iter()
                .filter(|p| is_proxy_healthy_in_config(p))
                .map(|p| (p.id.clone(), p.exit_ip().map(str::to_string)))
                .collect();
            if !ready.is_empty() {
                ready
            } else if args.probe_limit == 0 {
                imported_ids
                    .iter()
                    .filter(|id| {
                        net_data.find_proxy(id).is_some_and(|p| {
                            p.quarantine.is_none()
                                && !net_data.is_public_proxy(p)
                                && !p.last_verification.as_ref().is_some_and(|v| {
                                    v.status.eq_ignore_ascii_case("failed")
                                        || v.status.eq_ignore_ascii_case("changed")
                                })
                        })
                    })
                    .map(|id| (id.clone(), None))
                    .collect()
            } else {
                Vec::new()
            }
        };
        // Selection rules:
        // - Always exclude disabled/quarantined pool accounts (`entry.disabled == true`) so they
        //   never consume scarce exit slots.
        // - `rebind_unhealthy_only`: preserve disabled network bindings, direct bindings, manual
        //   non-Clash proxies, unconfirmed/unknown bindings (no proxy_id or non-`clash-` missing id),
        //   and healthy Clash bindings; ONLY migrate Unbound, unhealthy/rotated Clash bindings, or
        //   over-quota `clash-local-import` bindings exceeding `max_per_exit`.
        // - Otherwise, bind only Unbound accounts unless `rebind_existing` is explicitly requested
        //   (even `rebind_existing` preserves manually disabled bindings and direct bindings).
        let mut target_steam_ids: Vec<String> = accounts
            .accounts
            .iter()
            .filter(|(sid, entry)| !entry.disabled && !disabled_steam_ids.contains(sid.as_str()))
            .filter(|(sid, _)| match net_data.bindings.get(*sid) {
                None => true,
                Some(binding) => {
                    if !binding.enabled || !binding.mode.eq_ignore_ascii_case("proxy") {
                        return false;
                    }
                    if args.rebind_unhealthy_only {
                        let Some(pid) = binding.proxy_id.as_deref().filter(|s| !s.trim().is_empty())
                        else {
                            // Preserve missing-proxyId bindings as BlockedOrInvalid rather than guessing origin.
                            return false;
                        };
                        match net_data.find_proxy(pid) {
                            None => pid.starts_with("clash-"),
                            Some(p) if p.source != "clash-local-import" => false,
                            Some(p) => !is_proxy_healthy_in_config(p),
                        }
                    } else {
                        args.rebind_existing
                    }
                }
            })
            .map(|(sid, _)| sid.clone())
            .collect();
        if args.rebind_unhealthy_only {
            let initial_targets: HashSet<String> = target_steam_ids.iter().cloned().collect();
            let mut bucket_non_clash_load: BTreeMap<String, usize> = BTreeMap::new();
            let mut bucket_clash_active: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (sid, binding) in &net_data.bindings {
                if initial_targets.contains(sid)
                    || disabled_steam_ids.contains(sid.as_str())
                    || !binding.enabled
                    || !binding.mode.eq_ignore_ascii_case("proxy")
                {
                    continue;
                }
                if let Some(pid) = binding.proxy_id.as_deref() {
                    let proxy_opt = net_data.find_proxy(pid);
                    let bkey = proxy_opt
                        .and_then(|p| p.exit_ip())
                        .map(|ip| format!("exit:{ip}"))
                        .unwrap_or_else(|| format!("unverified:{pid}"));
                    let is_active_clash = proxy_opt
                        .is_some_and(|p| p.source == "clash-local-import")
                        && accounts.accounts.contains_key(sid);
                    if is_active_clash {
                        bucket_clash_active.entry(bkey).or_default().push(sid.clone());
                    } else {
                        *bucket_non_clash_load.entry(bkey).or_insert(0) += 1;
                    }
                }
            }
            for (bkey, mut sids) in bucket_clash_active {
                let fixed_load = bucket_non_clash_load.get(&bkey).copied().unwrap_or(0);
                let allowed_clash = max_per_exit.saturating_sub(fixed_load);
                if sids.len() > allowed_clash {
                    sids.sort();
                    for overflow_sid in sids.into_iter().skip(allowed_clash) {
                        target_steam_ids.push(overflow_sid);
                    }
                }
            }
        }
        if !target_steam_ids.is_empty() && candidate_proxies.is_empty() {
            // Persist any freshly updated proxy verification statuses before refusing auto-bind.
            return Err(format!(
                "auto-bind refused (fail-closed): 0 verified/candidate proxies available for {} accounts to bind (all proxies failed or quarantined)",
                target_steam_ids.len()
            ));
        }
        if !candidate_proxies.is_empty() && !target_steam_ids.is_empty() {
            // Group candidates by exit bucket (`exit:<ip>` for verified exits, `unverified:<pid>` otherwise).
            let mut by_bucket: BTreeMap<String, Vec<(String, Option<String>)>> = BTreeMap::new();
            for (pid, ip_opt) in candidate_proxies {
                if let Some(ip) = ip_opt.filter(|s| !s.is_empty()) {
                    by_bucket
                        .entry(format!("exit:{ip}"))
                        .or_default()
                        .push((pid, Some(ip)));
                } else {
                    by_bucket
                        .entry(format!("unverified:{pid}"))
                        .or_default()
                        .push((pid, None));
                }
            }
            let target_set: HashSet<String> = target_steam_ids.iter().cloned().collect();

            // Count existing per-bucket load across retained enabled proxy bindings of ACTIVE
            // (non-disabled) accounts BEFORE assigning so no single exit ever exceeds `max_per_exit`.
            let mut bucket_counts: BTreeMap<String, usize> = BTreeMap::new();
            for (sid, binding) in &net_data.bindings {
                if target_set.contains(sid)
                    || disabled_steam_ids.contains(sid.as_str())
                    || !binding.enabled
                    || !binding.mode.eq_ignore_ascii_case("proxy")
                {
                    continue;
                }
                if let Some(pid) = binding.proxy_id.as_deref() {
                    let bkey = net_data
                        .find_proxy(pid)
                        .and_then(|p| p.exit_ip())
                        .map(|ip| format!("exit:{ip}"))
                        .unwrap_or_else(|| format!("unverified:{pid}"));
                    *bucket_counts.entry(bkey).or_insert(0) += 1;
                }
            }
            let total_remaining_slots: usize = by_bucket
                .keys()
                .map(|bkey| max_per_exit.saturating_sub(bucket_counts.get(bkey).copied().unwrap_or(0)))
                .sum();
            if !target_steam_ids.is_empty() && target_steam_ids.len() > total_remaining_slots {
                // Persist freshly probed proxy statuses (including newly failed nodes) BEFORE refusing auto-bind.
                return Err(format!(
                    "auto-bind refused (fail-closed): {} accounts to bind exceed {} remaining exit slots across {} exit buckets (max_accounts_per_exit={}); probe more Clash nodes (e.g. --probe-limit 50) or raise --max-accounts-per-exit",
                    target_steam_ids.len(),
                    total_remaining_slots,
                    by_bucket.len(),
                    max_per_exit
                ));
            }

            // Assign each target account to the least-loaded exit bucket strictly below `max_per_exit`.
            let mut bucket_cursor: BTreeMap<String, usize> = BTreeMap::new();
            let mut assignments: Vec<(String, String, Option<String>)> =
                Vec::with_capacity(target_steam_ids.len());
            for steam_id in target_steam_ids {
                let chosen_bucket = by_bucket
                    .keys()
                    .filter(|bkey| bucket_counts.get(*bkey).copied().unwrap_or(0) < max_per_exit)
                    .min_by(|a, b| {
                        let ca = bucket_counts.get(*a).copied().unwrap_or(0);
                        let cb = bucket_counts.get(*b).copied().unwrap_or(0);
                        // Prefer verified exits over unverified when loads are equal.
                        let a_unv = a.starts_with("unverified:");
                        let b_unv = b.starts_with("unverified:");
                        ca.cmp(&cb).then_with(|| a_unv.cmp(&b_unv)).then_with(|| a.cmp(b))
                    })
                    .cloned()
                    .ok_or_else(|| {
                        "auto-bind refused (fail-closed): no exit bucket below max_accounts_per_exit"
                            .to_string()
                    })?;
                let proxies_in_bucket = &by_bucket[&chosen_bucket];
                let cursor = bucket_cursor.entry(chosen_bucket.clone()).or_insert(0);
                let (proxy_id, exit_ip) = &proxies_in_bucket[*cursor % proxies_in_bucket.len()];
                *cursor += 1;
                *bucket_counts.entry(chosen_bucket).or_insert(0) += 1;
                assignments.push((steam_id, proxy_id.clone(), exit_ip.clone()));
            }

            let mut total_exit_counts: BTreeMap<String, usize> = BTreeMap::new();
            for (sid, binding) in &net_data.bindings {
                if target_set.contains(sid) || disabled_steam_ids.contains(sid.as_str()) {
                    continue;
                }
                if binding.enabled && binding.mode.eq_ignore_ascii_case("proxy") {
                    if let Some(ip) = binding
                        .proxy_id
                        .as_deref()
                        .and_then(|pid| net_data.find_proxy(pid))
                        .and_then(|p| p.exit_ip())
                    {
                        *total_exit_counts.entry(ip.to_string()).or_insert(0) += 1;
                    }
                }
            }
            for (_, _, exit_ip) in &assignments {
                if let Some(ip) = exit_ip.as_ref() {
                    *total_exit_counts.entry(ip.clone()).or_insert(0) += 1;
                }
            }

            // Auto-balanced pool import defaults all newly assigned accounts to `shared` so an
            // exit that happens to hold 1 account is never accidentally locked as strict
            // `independent` (which would block failover when no empty exits remain).
            for (steam_id, proxy_id, _exit_ip) in assignments {
                let prev_binding = net_data.bindings.get(&steam_id);
                let next_rev = prev_binding.map_or(1, |b| b.revision + 1);
                let previous_proxy_id = prev_binding
                    .and_then(|b| b.proxy_id.clone())
                    .filter(|old| old != &proxy_id);
                net_data.bindings.insert(
                    steam_id.clone(),
                    AccountNetworkBinding {
                        steam_id,
                        mode: "proxy".to_string(),
                        proxy_id: Some(proxy_id),
                        allocation: "shared".to_string(),
                        enabled: true,
                        revision: next_rev,
                        previous_proxy_id,
                    },
                );
            }
            // Reconcile retained enabled proxy bindings ONLY downward (`independent` -> `shared`)
            // if a newly assigned account now shares their exit IP; never auto-promote `shared`
            // accounts to `independent` merely because their exit currently has count == 1.
            let proxy_exit_map: BTreeMap<String, String> = net_data
                .proxies
                .iter()
                .filter_map(|p| p.exit_ip().map(|ip| (p.id.clone(), ip.to_string())))
                .collect();
            for (sid, binding) in net_data.bindings.iter_mut() {
                if target_set.contains(sid)
                    || disabled_steam_ids.contains(sid.as_str())
                    || !binding.enabled
                    || !binding.mode.eq_ignore_ascii_case("proxy")
                    || binding.allocation != "independent"
                {
                    continue;
                }
                let exit_shared = binding
                    .proxy_id
                    .as_deref()
                    .and_then(|pid| proxy_exit_map.get(pid))
                    .and_then(|ip| total_exit_counts.get(ip))
                    .is_some_and(|&count| count > 1);
                if exit_shared {
                    binding.allocation = "shared".to_string();
                    binding.revision += 1;
                }
            }
        }
    }

    // Prune stale `clash-local-import` entries from earlier rotated subscriptions when no binding references them.
    let referenced_proxy_ids: HashSet<String> = net_data
        .bindings
        .values()
        .filter_map(|b| b.proxy_id.clone())
        .chain(net_data.public.proxy_id.iter().cloned())
        .collect();
    net_data.proxies.retain(|p| {
        p.source != "clash-local-import"
            || imported_id_set.contains(p.id.as_str())
            || referenced_proxy_ids.contains(&p.id)
    });

    Ok((
        private_ready_count,
        net_data.proxies.len(),
        net_data.bindings.len(),
    ))
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetAccountDisabledReport {
    pub profile: String,
    pub steam_id: String,
    pub disabled: bool,
    pub disabled_reason: Option<String>,
}

/// Marks a pool account as disabled/quarantined (or re-enables it) inside `accounts.dpapi.json`.
/// Disabled accounts are skipped by `--all` pool/daemon/batch sweeps and fail closed if targeted directly.
pub fn set_account_disabled(
    data_dir: &Path,
    profile: &str,
    disabled: bool,
    reason: Option<&str>,
) -> std::result::Result<SetAccountDisabledReport, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let (canonical_profile, steam_id) = canonicalize_account_identity(profile, None)?;
    let clean_reason = if disabled {
        let raw = reason.unwrap_or("");
        if raw.chars().any(char::is_control) {
            return Err(
                "disabling an account requires a non-empty single-line --reason (<= 240 characters, no control chars)"
                    .into(),
            );
        }
        let r = raw.trim();
        if r.is_empty() || r.chars().count() > 240 {
            return Err(
                "disabling an account requires a non-empty single-line --reason (<= 240 characters, no control chars)"
                    .into(),
            );
        }
        Some(crate::pool_types::sanitize_public_error(r))
    } else {
        None
    };

    let _lock = acquire_accounts_store_lock(&data_dir)?;
    let mut store = load_accounts_store_unlocked(&data_dir)?;
    let entry = store.accounts.get_mut(&steam_id).ok_or_else(|| {
        format!("account {canonical_profile} not found in accounts.dpapi.json")
    })?;
    entry.disabled = disabled;
    entry.disabled_reason = clean_reason.clone();
    if let Some(ref r) = clean_reason {
        store.disabled_quarantine.insert(steam_id.clone(), r.clone());
    } else {
        store.disabled_quarantine.remove(&steam_id);
    }
    save_accounts_store_unlocked(&data_dir, &store)?;

    // When disabling/quarantining an account, also release any enabled auto-imported Clash proxy
    // binding (preserving `direct`, manual non-Clash proxies, and explicitly disabled bindings)
    // so the freed exit slot can be reused immediately and re-enabling starts cleanly Unbound.
    if disabled {
        let net_store = AccountNetworkStore::new(&data_dir);
        let (mut net_data, expected_fp) = net_store
            .load_with_fingerprint()
            .map_err(|e| format!("failed to load account-network store during disable cleanup: {e}"))?;
        if expected_fp.is_some() {
            let should_remove = net_data.bindings.get(&steam_id).is_some_and(|b| {
                if !b.enabled || !b.mode.eq_ignore_ascii_case("proxy") {
                    return false;
                }
                match b.proxy_id.as_deref() {
                    Some(pid) => match net_data.find_proxy(pid) {
                        Some(p) => p.source == "clash-local-import",
                        None => pid.starts_with("clash-"),
                    },
                    None => false,
                }
            });
            if should_remove {
                net_data.bindings.remove(&steam_id);
                net_store
                    .save_checked(&net_data, expected_fp.as_deref())
                    .map_err(|e| {
                        format!(
                            "account disabled, but failed to release Clash proxy binding (CAS): {e}"
                        )
                    })?;
            }
        }
    }

    Ok(SetAccountDisabledReport {
        profile: canonical_profile,
        steam_id,
        disabled,
        disabled_reason: clean_reason,
    })
}

/// Fail-closed pool disable/quarantine check for single-account CLI flows (including when
/// `--tbh-vault-dir` is passed directly alongside a pool `data_dir`).
pub fn ensure_steam_id_not_disabled_in_pool(
    data_dir: &Path,
    steam_id: &str,
) -> std::result::Result<(), String> {
    let accounts_path = data_dir.join("accounts.dpapi.json");
    match std::fs::symlink_metadata(&accounts_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(format!(
                "refusing live operation: failed to stat pool accounts store: {e}"
            ));
        }
        Ok(meta) if !meta.is_file() => {
            return Err(
                "refusing live operation: pool accounts store path is not a regular file"
                    .to_string(),
            );
        }
        Ok(_) => {}
    }
    let store = load_accounts_store(data_dir)
        .map_err(|e| format!("refusing live operation: failed to read pool accounts store: {e}"))?;
    if let Some(entry) = store.accounts.get(steam_id) {
        if entry.disabled {
            return Err(format!(
                "ACCOUNT_DISABLED: account m-{steam_id} is disabled/quarantined in pool ({})",
                entry.disabled_reason.as_deref().unwrap_or("no reason recorded")
            ));
        }
    }
    if let Some(reason) = store.disabled_quarantine.get(steam_id) {
        return Err(format!(
            "ACCOUNT_DISABLED: account m-{steam_id} is quarantined in pool ({reason})"
        ));
    }
    Ok(())
}

#[allow(dead_code)]
pub fn list_disabled_steam_ids(
    data_dir: &Path,
) -> std::result::Result<BTreeMap<String, Option<String>>, String> {
    let accounts = list_pool_accounts_readonly(data_dir)?;
    let mut out = BTreeMap::new();
    for a in accounts {
        if a.disabled {
            out.insert(a.steam_id.clone(), a.disabled_reason.clone());
        }
    }
    Ok(out)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolStatusReport {
    pub account_count: usize,
    pub disabled_account_count: usize,
    pub disabled_accounts: Vec<String>,
    pub proxy_count: usize,
    pub ready_proxy_count: usize,
    pub bound_account_count: usize,
    pub blocked_accounts: Vec<String>,
    pub loopback_blocked_accounts: Vec<String>,
    pub ledger_errors: Vec<String>,
}

pub fn pool_status(data_dir: &Path) -> std::result::Result<PoolStatusReport, String> {
    let data_dir = guard_data_dir(data_dir)?;
    let accounts = list_pool_accounts_readonly(&data_dir)?;
    let net_store = AccountNetworkStore::new(&data_dir);
    let net = if crate::pool_types::check_regular_db_file(net_store.path())? {
        net_store
            .load()
            .map_err(|e| format!("failed to read account-network store: {e}"))?
    } else {
        Default::default()
    };

    let mut blocked_set = BTreeSet::new();
    let mut ledger_errors = Vec::new();
    let ledger_db = session_ledger_path(&data_dir);
    match crate::pool_types::check_regular_db_file(&ledger_db) {
        Ok(true) => match a3_ledger::list_account_blocks(&ledger_db) {
            Ok(blocks) => {
                for b in blocks {
                    blocked_set.insert(b.profile);
                }
            }
            Err(e) => ledger_errors.push(format!("{}: {e}", ledger_db.display())),
        },
        Ok(false) => {}
        Err(e) => ledger_errors.push(e),
    }
    let accounts_dir = data_dir.join("accounts");
    if accounts_dir.is_dir() {
        match std::fs::read_dir(&accounts_dir) {
            Ok(rd) => {
                for entry_res in rd {
                    let entry = match entry_res {
                        Ok(e) => e,
                        Err(e) => {
                            ledger_errors.push(format!("{}: {e}", accounts_dir.display()));
                            continue;
                        }
                    };
                    let db = entry.path().join("ledger.sqlite");
                    match crate::pool_types::check_regular_db_file(&db) {
                        Ok(true) => match a3_ledger::list_account_blocks(&db) {
                            Ok(blocks) => {
                                for b in blocks {
                                    blocked_set.insert(b.profile);
                                }
                            }
                            Err(e) => ledger_errors.push(format!("{}: {e}", db.display())),
                        },
                        Ok(false) => {}
                        Err(e) => ledger_errors.push(e),
                    }
                }
            }
            Err(e) => ledger_errors.push(format!("{}: {e}", accounts_dir.display())),
        }
    }

    let mut loopback_blocked_set = BTreeSet::new();
    let loopback_dir = data_dir.join("loopback-accounts");
    if loopback_dir.is_dir() {
        match std::fs::read_dir(&loopback_dir) {
            Ok(rd) => {
                for entry_res in rd {
                    let entry = match entry_res {
                        Ok(e) => e,
                        Err(e) => {
                            ledger_errors.push(format!("{}: {e}", loopback_dir.display()));
                            continue;
                        }
                    };
                    let db = entry.path().join("ledger.sqlite");
                    match crate::pool_types::check_regular_db_file(&db) {
                        Ok(true) => match a3_ledger::list_account_blocks(&db) {
                            Ok(blocks) => {
                                for b in blocks {
                                    loopback_blocked_set.insert(b.profile);
                                }
                            }
                            Err(e) => ledger_errors.push(format!("{}: {e}", db.display())),
                        },
                        Ok(false) => {}
                        Err(e) => ledger_errors.push(e),
                    }
                }
            }
            Err(e) => ledger_errors.push(format!("{}: {e}", loopback_dir.display())),
        }
    }

    let ready_proxy_count = net.proxies.iter().filter(|p| p.is_ready()).count();
    let disabled_accounts: Vec<String> = accounts
        .iter()
        .filter(|a| a.disabled)
        .map(|a| a.profile.clone())
        .collect();
    Ok(PoolStatusReport {
        account_count: accounts.len(),
        disabled_account_count: disabled_accounts.len(),
        disabled_accounts,
        proxy_count: net.proxies.len(),
        ready_proxy_count,
        bound_account_count: net.bindings.len(),
        blocked_accounts: blocked_set.into_iter().collect(),
        loopback_blocked_accounts: loopback_blocked_set.into_iter().collect(),
        ledger_errors,
    })
}

/// Resolves an account's explicit proxy binding from an already-loaded `AccountNetworkData`
/// snapshot (avoids $O(N)$ DPAPI decrypts during 100-account pool startup).
pub fn resolve_account_proxy_binding_from_net(
    net: &a3_proxy::network_store::AccountNetworkData,
    steam_id: &str,
) -> AccountProxyBindingResolution {
    let Some(binding) = net.binding_for_steam(steam_id) else {
        return AccountProxyBindingResolution::Unbound;
    };
    if !binding.enabled {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "network binding for {steam_id} is disabled"
        ));
    }
    if binding.mode.eq_ignore_ascii_case("direct") {
        return AccountProxyBindingResolution::Direct;
    }
    if !binding.mode.eq_ignore_ascii_case("proxy") {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "unsupported network binding mode {:?} for {steam_id}",
            binding.mode
        ));
    }
    let Some(proxy_id) = binding.proxy_id.as_deref().filter(|s| !s.trim().is_empty()) else {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "proxy binding for {steam_id} is missing proxyId"
        ));
    };
    let Some(proxy) = net.find_proxy(proxy_id) else {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "bound proxy {proxy_id} not found for {steam_id}"
        ));
    };
    if let Some(q) = &proxy.quarantine {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "bound proxy {proxy_id} is quarantined ({})",
            q.reason
        ));
    }
    if proxy
        .last_verification
        .as_ref()
        .is_some_and(|v| v.status.eq_ignore_ascii_case("failed"))
    {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "bound proxy {proxy_id} failed last probe and requires re-verification"
        ));
    }
    if proxy.is_exit_changed() {
        return AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "bound proxy {proxy_id} exit IP changed and requires verification"
        ));
    }
    if let Some(fp) = proxy
        .clash_fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // Attach the exact node label alongside the SHA-256 fingerprint (`<fp>\n<label>`) so
        // `select_clash_node` can transparently fall back to a unique exact label match if
        // Clash Verge refreshes the subscription and rotates node server/port/password hashes.
        let fallback_label = proxy
            .clash_node_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                let lbl = proxy.label.trim();
                (!lbl.is_empty()).then_some(lbl)
            })
            .map(|s| s.replace(['\r', '\n'], " "));
        let selector = match fallback_label {
            Some(lbl) if !lbl.is_empty() && !lbl.eq_ignore_ascii_case(fp) => {
                format!("{fp}\n{lbl}")
            }
            _ => fp.to_string(),
        };
        return AccountProxyBindingResolution::ClashSelector(selector);
    }
    if proxy.source.starts_with("clash") {
        let sel = proxy
            .clash_node_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| proxy.label.clone());
        return AccountProxyBindingResolution::ClashSelector(sel);
    }
    match proxy.to_proxy_spec() {
        Ok(spec) => AccountProxyBindingResolution::ManualProxy(spec),
        Err(err) => AccountProxyBindingResolution::BlockedOrInvalid(format!(
            "invalid manual proxy {proxy_id}: {err}"
        )),
    }
}

/// Resolves an account's explicit proxy binding from `account-network.dpapi.json`.
/// Never conflates disabled, missing, or quarantined bindings with `Unbound`.
pub fn resolve_account_proxy_binding(
    data_dir: &Path,
    steam_id: &str,
) -> AccountProxyBindingResolution {
    let net_store = AccountNetworkStore::new(data_dir);
    match net_store.path().try_exists() {
        Ok(false) => return AccountProxyBindingResolution::Unbound,
        Ok(true) => {}
        Err(err) => {
            return AccountProxyBindingResolution::BlockedOrInvalid(format!(
                "failed to stat account-network store: {err}"
            ));
        }
    }
    let net = match net_store.load() {
        Ok(data) => data,
        Err(err) => {
            return AccountProxyBindingResolution::BlockedOrInvalid(format!(
                "failed to load account-network store: {err}"
            ));
        }
    };
    resolve_account_proxy_binding_from_net(&net, steam_id)
}

#[derive(Debug, Clone)]
pub struct ImportMafilesArgs {
    pub data_dir: PathBuf,
    pub mafiles_dir: PathBuf,
    pub accounts_txt: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportMafilesReport {
    pub ok: bool,
    pub scanned_mafiles: usize,
    pub imported_new: usize,
    pub updated_existing: usize,
    pub skipped_invalid: usize,
    pub skipped_missing_password: usize,
    pub total_pool_accounts: usize,
    pub sample_profiles: Vec<String>,
}

/// Imports Steam accounts from a directory of SDA `.maFile` JSON files paired with an
/// `account:password` (or `account----password`) text file into A3's DPAPI-encrypted `accounts.dpapi.json`.
/// Preserves all existing pool accounts and their valid `refresh_token`s untouched.
pub fn import_mafiles_accounts(
    args: ImportMafilesArgs,
) -> std::result::Result<ImportMafilesReport, String> {
    let data_dir = guard_data_dir(&args.data_dir)?;
    if !args.mafiles_dir.is_dir() {
        return Err(format!(
            "mafiles_dir not found: {}",
            args.mafiles_dir.display()
        ));
    }
    if !args.accounts_txt.is_file() {
        return Err(format!(
            "accounts_txt not found: {}",
            args.accounts_txt.display()
        ));
    }

    let raw_txt = std::fs::read_to_string(&args.accounts_txt)
        .map_err(|e| format!("failed to read accounts_txt: {e}"))?;
    let mut passwords_by_acct: BTreeMap<String, String> = BTreeMap::new();
    for line in raw_txt.lines() {
        let trimmed = line.trim().trim_start_matches('\u{feff}');
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let parsed = trimmed
            .split_once("----")
            .or_else(|| trimmed.split_once(':'))
            .or_else(|| trimmed.split_once('\t'));
        if let Some((u, p)) = parsed {
            let user = u.trim().to_ascii_lowercase();
            let pass = p.trim().to_string();
            if !user.is_empty() && !pass.is_empty() {
                passwords_by_acct.insert(user, pass);
            }
        }
    }

    let mut files: Vec<PathBuf> = std::fs::read_dir(&args.mafiles_dir)
        .map_err(|e| format!("failed to read mafiles_dir: {e}"))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && p.extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("mafile"))
        })
        .collect();
    files.sort();

    let _lock = acquire_accounts_store_lock(&data_dir)?;
    let mut store = load_accounts_store_unlocked(&data_dir)?;
    let ts = now_ms();

    let mut scanned = 0usize;
    let mut imported_new = 0usize;
    let mut updated_existing = 0usize;
    let mut skipped_invalid = 0usize;
    let mut skipped_missing_password = 0usize;
    let mut new_samples = Vec::new();

    for path in files {
        scanned += 1;
        let Ok(raw) = std::fs::read_to_string(&path) else {
            skipped_invalid += 1;
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            skipped_invalid += 1;
            continue;
        };
        let account_name = val
            .get("account_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let steam_id = val
            .pointer("/Session/SteamID")
            .and_then(|v| match v {
                Value::String(s) => Some(s.trim().to_string()),
                Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                _ => None,
            })
            .filter(|s| is_valid_steam_id64(s));
        let shared_secret = val
            .get("shared_secret")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let identity_secret = val
            .get("identity_secret")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let (Some(acct), Some(sid), Some(shared)) = (account_name, steam_id, shared_secret) else {
            skipped_invalid += 1;
            continue;
        };
        // Validate base64 shared_secret & optional identity_secret before storing.
        if a3_steam::generate_steam_guard_totp(&shared, 0).is_err() {
            skipped_invalid += 1;
            continue;
        }
        let Some(password) = passwords_by_acct.get(&acct.to_ascii_lowercase()).cloned() else {
            skipped_missing_password += 1;
            continue;
        };

        let profile = format!("m-{sid}");
        if let Some(existing) = store.accounts.get_mut(&sid) {
            if existing.password.is_none() {
                existing.password = Some(password);
            }
            if existing.identity_secret.is_none() {
                existing.identity_secret = identity_secret;
            }
            if existing.shared_secret.is_none() {
                existing.shared_secret = Some(shared);
            }
            updated_existing += 1;
        } else {
            let quarantine_reason = store.disabled_quarantine.get(&sid).cloned();
            store.accounts.insert(
                sid.clone(),
                StoredAccountEntry {
                    profile: profile.clone(),
                    steam_id: sid,
                    account: acct,
                    refresh_token: None,
                    password: Some(password),
                    identity_secret,
                    shared_secret: Some(shared),
                    cm_endpoint: None,
                    source: "mafile-import".to_string(),
                    imported_at_ms: ts,
                    disabled: quarantine_reason.is_some(),
                    disabled_reason: quarantine_reason,
                },
            );
            if new_samples.len() < 8 {
                new_samples.push(profile);
            }
            imported_new += 1;
        }
    }

    save_accounts_store_unlocked(&data_dir, &store)?;
    Ok(ImportMafilesReport {
        ok: true,
        scanned_mafiles: scanned,
        imported_new,
        updated_existing,
        skipped_invalid,
        skipped_missing_password,
        total_pool_accounts: store.accounts.len(),
        sample_profiles: new_samples,
    })
}

#[derive(Debug, Clone)]
pub struct MintRefreshTokensArgs {
    pub data_dir: PathBuf,
    pub clash_config: Option<PathBuf>,
    pub steamkit_exe: Option<PathBuf>,
    pub allow_insecure_tls: bool,
    pub concurrency: usize,
    pub stagger_ms: u64,
    pub limit: Option<usize>,
    pub profiles: Vec<String>,
    pub force: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MintAccountOutcome {
    pub profile: String,
    pub account: String,
    pub ok: bool,
    pub minted: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MintRefreshTokensReport {
    pub ok: bool,
    pub targeted: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub outcomes: Vec<MintAccountOutcome>,
}

/// Mints persistent Steam Client `refreshToken`s for enabled pool accounts that have
/// `password` + `shared_secret` (2FA TOTP) but no `refresh_token` yet, routing each login
/// strictly through its own bound Clash/manual proxy via `SteamKitProbe.exe --session-broker`.
pub async fn mint_missing_refresh_tokens(
    args: MintRefreshTokensArgs,
) -> std::result::Result<MintRefreshTokensReport, String> {
    use crate::pool_types::{
        build_network_profile, resolve_steamkit_exe, select_clash_node, TempBindingsGuard,
    };
    use a3_steam::{SteamConnectRequest, SteamKitBrokerClient, SteamSessionProvider};
    use futures_util::stream::{self, StreamExt};
    use std::sync::Arc;

    if args.force && args.profiles.is_empty() {
        return Err("--force requires explicit --profiles to prevent unintended bulk re-minting".into());
    }
    let profile_filter: BTreeSet<String> = args
        .profiles
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let data_dir = guard_data_dir(&args.data_dir)?;
    let store = load_accounts_store(&data_dir)?;
    let mut targets: Vec<StoredAccountEntry> = store
        .accounts
        .values()
        .filter(|a| {
            let matches_filter = profile_filter.is_empty()
                || profile_filter.contains(&a.profile.to_ascii_lowercase())
                || profile_filter.contains(&a.steam_id.to_ascii_lowercase())
                || profile_filter.contains(&a.account.to_ascii_lowercase());
            matches_filter
                && !a.disabled
                && (args.force || a.refresh_token.as_deref().is_none_or(|s| s.trim().is_empty()))
                && a.password.as_deref().is_some_and(|s| !s.trim().is_empty())
                && a.shared_secret.as_deref().is_some_and(|s| !s.trim().is_empty())
        })
        .cloned()
        .collect();
    targets.sort_by(|a, b| a.profile.cmp(&b.profile));
    if let Some(lim) = args.limit {
        targets.truncate(lim);
    }
    if targets.is_empty() {
        return Ok(MintRefreshTokensReport {
            ok: true,
            targeted: 0,
            succeeded: 0,
            failed: 0,
            outcomes: Vec::new(),
        });
    }

    let net_data = AccountNetworkStore::new(&data_dir)
        .load()
        .map_err(|e| format!("failed to load account-network store: {e}"))?;
    let (mihomo_exe_opt, _, doc) =
        load_clash_nodes_from_source(args.clash_config.as_deref(), args.allow_insecure_tls)
            .map_err(|e| format!("failed to load Clash nodes: {e}"))?;

    struct TargetPlan {
        entry: StoredAccountEntry,
        clash_node_fp: Option<String>,
        manual_proxy: Option<ProxySpec>,
        resolve_error: Option<String>,
    }

    let mut plans: Vec<TargetPlan> = Vec::with_capacity(targets.len());
    let mut needed_nodes = Vec::new();
    let mut seen_fps: BTreeSet<String> = BTreeSet::new();

    for entry in targets {
        match resolve_account_proxy_binding_from_net(&net_data, &entry.steam_id) {
            AccountProxyBindingResolution::ClashSelector(sel) => {
                match select_clash_node(&doc.nodes, &sel) {
                    Ok(node) => {
                        let fp = node.fingerprint.clone();
                        if seen_fps.insert(fp.clone()) {
                            needed_nodes.push(node.clone());
                        }
                        plans.push(TargetPlan {
                            entry,
                            clash_node_fp: Some(fp),
                            manual_proxy: None,
                            resolve_error: None,
                        });
                    }
                    Err(e) => plans.push(TargetPlan {
                        entry,
                        clash_node_fp: None,
                        manual_proxy: None,
                        resolve_error: Some(format!("bound Clash node not found: {e}")),
                    }),
                }
            }
            AccountProxyBindingResolution::ManualProxy(spec) => plans.push(TargetPlan {
                entry,
                clash_node_fp: None,
                manual_proxy: Some(spec),
                resolve_error: None,
            }),
            AccountProxyBindingResolution::Direct => plans.push(TargetPlan {
                entry,
                clash_node_fp: None,
                manual_proxy: None,
                resolve_error: Some("direct binding rejected for bulk password/TOTP login (bind a proxy first)".into()),
            }),
            AccountProxyBindingResolution::Unbound => plans.push(TargetPlan {
                entry,
                clash_node_fp: None,
                manual_proxy: None,
                resolve_error: Some("account has no proxy binding (run import-clash-proxies --auto-bind true first)".into()),
            }),
            AccountProxyBindingResolution::BlockedOrInvalid(reason) => plans.push(TargetPlan {
                entry,
                clash_node_fp: None,
                manual_proxy: None,
                resolve_error: Some(reason),
            }),
        }
    }

    let mihomo_pool = ManagedMihomoPool::new(data_dir.join("mihomo-mint"));
    let mut proxy_by_fp: BTreeMap<String, ProxySpec> = BTreeMap::new();
    if !needed_nodes.is_empty() {
        let mihomo_exe = mihomo_exe_opt
            .ok_or_else(|| "Mihomo executable not found for Clash node minting".to_string())?;
        for chunk in needed_nodes.chunks(ManagedMihomoPool::MAX_PERSISTENT_GROUP_NODES) {
            let clean = mihomo_pool.isolate_malformed_pool_nodes(&mihomo_exe, chunk).await;
            if clean.is_empty() {
                continue;
            }
            let snap = mihomo_pool
                .spawn_ephemeral_pool_group(&mihomo_exe, &clean)
                .await
                .map_err(|e| {
                    mihomo_pool.stop_all();
                    format!("failed to start ManagedMihomoPool group: {e}")
                })?;
            for binding in &snap.nodes {
                let url = format!(
                    "http://{}:{}@127.0.0.1:{}/",
                    binding.username, binding.password, binding.port
                );
                if let Ok(spec) = ProxySpec::parse(Some(&url)) {
                    proxy_by_fp.insert(binding.fingerprint.clone(), spec);
                }
            }
        }
    }

    let steamkit_exe = resolve_steamkit_exe(args.steamkit_exe.as_deref()).map_err(|e| {
        mihomo_pool.stop_all();
        e
    })?;
    let bindings_map: BTreeMap<String, String> = plans
        .iter()
        .map(|p| (p.entry.account.clone(), p.entry.steam_id.clone()))
        .collect();
    let bindings_bytes = serde_json::to_vec(&bindings_map).map_err(|e| {
        mihomo_pool.stop_all();
        format!("encode bindings failed: {e}")
    })?;
    let bindings_path = data_dir.join(format!("steam-bindings-mint-{}.json", uuid::Uuid::new_v4()));
    let temp_bindings = TempBindingsGuard::write_json(bindings_path, &bindings_bytes).map_err(|e| {
        mihomo_pool.stop_all();
        e
    })?;
    let broker = Arc::new(
        SteamKitBrokerClient::spawn_session_broker(
            &steamkit_exe,
            temp_bindings.path(),
            true,
            Duration::from_secs(90),
        )
        .await
        .map_err(|e| {
            mihomo_pool.stop_all();
            format!("failed to spawn SteamKitBroker: {e}")
        })?,
    );

    let concurrency = args.concurrency.clamp(1, 8);
    let stagger_ms = args.stagger_ms.min(5_000);
    let data_dir_arc = Arc::new(data_dir);
    let proxy_by_fp_arc = Arc::new(proxy_by_fp);
    let targeted = plans.len();

    let outcomes: Vec<MintAccountOutcome> = stream::iter(plans.into_iter().enumerate())
        .map(|(idx, plan)| {
            let broker = broker.clone();
            let proxy_map = proxy_by_fp_arc.clone();
            let data_dir = data_dir_arc.clone();
            async move {
                if stagger_ms > 0 && idx > 0 {
                    tokio::time::sleep(Duration::from_millis((idx as u64 % concurrency as u64) * stagger_ms)).await;
                }
                let profile = plan.entry.profile.clone();
                let account = plan.entry.account.clone();
                let steam_id = plan.entry.steam_id.clone();
                if let Some(err) = plan.resolve_error {
                    return MintAccountOutcome {
                        profile,
                        account,
                        ok: false,
                        minted: false,
                        error: Some(err),
                    };
                }
                let proxy_spec = if let Some(ref fp) = plan.clash_node_fp {
                    match proxy_map.get(fp).cloned() {
                        Some(spec) => spec,
                        None => {
                            return MintAccountOutcome {
                                profile,
                                account,
                                ok: false,
                                minted: false,
                                error: Some("missing Mihomo listener for bound node".into()),
                            };
                        }
                    }
                } else if let Some(spec) = plan.manual_proxy {
                    spec
                } else {
                    return MintAccountOutcome {
                        profile,
                        account,
                        ok: false,
                        minted: false,
                        error: Some("missing proxy_spec".into()),
                    };
                };

                let endpoint = plan
                    .entry
                    .cm_endpoint
                    .clone()
                    .unwrap_or_else(|| "cmp2-sgp1.steamserver.net:443".to_string());
                let net_profile = build_network_profile(&steam_id);
                let req = SteamConnectRequest {
                    steam_id: steam_id.clone(),
                    account: account.clone(),
                    password: plan.entry.password.clone(),
                    refresh_token: None,
                    endpoint,
                    measure_startup: false,
                    network: Some(net_profile),
                    proxy_spec: Some(proxy_spec),
                    ensure_free_license: false,
                };
                let shared = plan.entry.shared_secret.as_deref().unwrap_or("");
                let res = broker.connect_with_totp(&req, shared).await;
                let _ = broker.disconnect(&steam_id).await;

                match res {
                    Ok(conn) => {
                        if let Some(tok) = conn.refresh_token.filter(|s| !s.trim().is_empty()) {
                            let dd = data_dir.clone();
                            let sid_save = steam_id.clone();
                            let save_res = tokio::task::spawn_blocking(move || {
                                let _lock = acquire_accounts_store_lock(&dd)?;
                                let mut s = load_accounts_store_unlocked(&dd)?;
                                if let Some(acct_entry) = s.accounts.get_mut(&sid_save) {
                                    acct_entry.refresh_token = Some(tok);
                                    save_accounts_store_unlocked(&dd, &s)?;
                                }
                                Ok::<(), String>(())
                            })
                            .await
                            .map_err(|e| format!("save task panicked: {e}"))
                            .and_then(|r| r);
                            match save_res {
                                Ok(()) => MintAccountOutcome {
                                    profile,
                                    account,
                                    ok: true,
                                    minted: true,
                                    error: None,
                                },
                                Err(e) => MintAccountOutcome {
                                    profile,
                                    account,
                                    ok: false,
                                    minted: false,
                                    error: Some(format!("persist refresh_token failed: {e}")),
                                },
                            }
                        } else {
                            MintAccountOutcome {
                                profile,
                                account,
                                ok: false,
                                minted: false,
                                error: Some("Steam login succeeded without returning refreshToken".into()),
                            }
                        }
                    }
                    Err(e) => MintAccountOutcome {
                        profile,
                        account,
                        ok: false,
                        minted: false,
                        error: Some(e.to_string()),
                    },
                }
            }
        })
        .buffer_unordered(concurrency)
        .collect()
        .await;

    let _ = broker.shutdown().await;
    drop(temp_bindings);
    mihomo_pool.stop_all();

    let succeeded = outcomes.iter().filter(|o| o.ok).count();
    let failed = outcomes.len().saturating_sub(succeeded);
    Ok(MintRefreshTokensReport {
        ok: failed == 0,
        targeted,
        succeeded,
        failed,
        outcomes,
    })
}
