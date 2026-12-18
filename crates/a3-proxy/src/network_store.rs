use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use url::Url;

use crate::{ProxyError, ProxySpec, Result};

pub const ACCOUNT_NETWORK_SCHEMA: &str = "tbh-account-network-v1";
pub const ACCOUNT_NETWORK_FILE: &str = "account-network.dpapi.json";

/// Cyber-aligned failover health constants.
pub const DISCONNECT_WINDOW_MS: i64 = 10 * 60 * 1000; // 10 min
pub const DISCONNECT_BATCH_MS: i64 = 30 * 1000; // 30 s dedupe per exit
pub const DISCONNECT_THRESHOLD: usize = 3;
pub const PROBE_FAIL_THRESHOLD: u32 = 3;
pub const PROBE_FAIL_RESET_MS: i64 = 120 * 1000; // 120 s
pub const PROBE_FAIL_MIN_INTERVAL_MS: i64 = 30 * 1000; // 30 s
pub const SWITCH_COOLDOWN_MS: i64 = 10 * 60 * 1000; // 10 min
pub const MAX_FAILOVER_HISTORY: usize = 20;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ManagedProxyProtocol {
    HttpConnect,
    Socks5,
}

impl ManagedProxyProtocol {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "http" | "http-connect" | "http_connect" => Ok(Self::HttpConnect),
            "socks5" | "socks5h" => Ok(Self::Socks5),
            other => Err(ProxyError::InvalidConfig(format!(
                "unsupported managed proxy protocol {other:?}"
            ))),
        }
    }

    pub fn scheme(&self) -> &'static str {
        match self {
            Self::HttpConnect => "http",
            Self::Socks5 => "socks5h",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyCheckRecord {
    pub at: i64,
    pub exit: String,
    pub steam_ok: bool,
    pub backend_ok: bool,
    #[serde(default)]
    pub latency_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyVerificationRecord {
    pub at: i64,
    /// `"ok"` | `"failed"` | `"changed"`
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_exit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyQuarantine {
    pub at: i64,
    pub reason: String,
    #[serde(default)]
    pub episodes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ManagedProxy {
    pub id: String,
    pub label: String,
    pub protocol: ManagedProxyProtocol,
    pub host: String,
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default)]
    pub fixed_exit: bool,
    #[serde(default = "default_source")]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clash_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clash_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clash_node_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<ProxyCheckRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_verification: Option<ProxyVerificationRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<ProxyQuarantine>,
    #[serde(default)]
    pub created_at: i64,
}

fn default_source() -> String {
    "manual".to_string()
}

impl ManagedProxy {
    pub fn to_proxy_spec(&self) -> Result<ProxySpec> {
        let host = self.host.trim();
        if host.is_empty() || self.port == 0 {
            return Err(ProxyError::InvalidConfig(format!(
                "managed proxy {} missing host or port",
                self.id
            )));
        }
        let host_part = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        let mut url = Url::parse(&format!("{}://{host_part}:{}/", self.protocol.scheme(), self.port))
            .map_err(|e| ProxyError::InvalidConfig(format!("invalid managed proxy URL: {e}")))?;
        if let Some(user) = self.username.as_deref().filter(|s| !s.is_empty()) {
            url.set_username(user)
                .map_err(|_| ProxyError::InvalidConfig("invalid proxy username".into()))?;
            url.set_password(self.password.as_deref())
                .map_err(|_| ProxyError::InvalidConfig("invalid proxy password".into()))?;
        }
        Ok(ProxySpec::ProxyUrl {
            url: url.to_string(),
        })
    }

    pub fn is_ready(&self) -> bool {
        self.check
            .as_ref()
            .is_some_and(|c| !c.exit.is_empty() && c.steam_ok && c.backend_ok)
    }

    pub fn is_exit_changed(&self) -> bool {
        self.last_verification
            .as_ref()
            .is_some_and(|v| v.status == "changed")
    }

    pub fn is_healthy_for_failover(&self) -> bool {
        self.fixed_exit && self.is_ready() && self.quarantine.is_none() && !self.is_exit_changed()
    }

    pub fn exit_ip(&self) -> Option<&str> {
        self.check.as_ref().map(|c| c.exit.as_str()).filter(|s| !s.is_empty())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountNetworkBinding {
    pub steam_id: String,
    /// `"proxy"` | `"direct"`
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_id: Option<String>,
    /// `"independent"` | `"shared"`
    #[serde(default = "default_allocation")]
    pub allocation: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_revision")]
    pub revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_proxy_id: Option<String>,
}

fn default_allocation() -> String {
    "shared".to_string()
}

fn default_true() -> bool {
    true
}

fn default_revision() -> i64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicTrafficPolicy {
    /// `"blocked"` | `"direct"` | `"proxy"`
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_id: Option<String>,
}

impl Default for PublicTrafficPolicy {
    fn default() -> Self {
        Self {
            mode: "blocked".to_string(),
            proxy_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerificationSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_interval_minutes")]
    pub interval_minutes: u32,
}

fn default_interval_minutes() -> u32 {
    360
}

impl Default for VerificationSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_minutes: 360,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FailoverAssignment {
    pub steam_id: String,
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FailoverPendingTxn {
    pub started_at: i64,
    pub from_proxy_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_exit: Option<String>,
    pub assignments: Vec<FailoverAssignment>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FailoverHistoryEntry {
    pub at: i64,
    pub from: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    pub assignments: Vec<FailoverAssignment>,
    /// `"switched"` | `"failed"`
    pub status: String,
    pub resumed: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProbeFailureStreak {
    pub count: u32,
    pub last_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FailoverState {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub interrupted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<FailoverPendingTxn>,
    #[serde(default)]
    pub history: Vec<FailoverHistoryEntry>,
    #[serde(default)]
    pub disconnect_episodes_by_exit: BTreeMap<String, Vec<i64>>,
    #[serde(default)]
    pub probe_failures_by_proxy: BTreeMap<String, ProbeFailureStreak>,
    #[serde(default)]
    pub cooldown_until_by_steam: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountNetworkData {
    #[serde(default = "default_schema")]
    pub schema: String,
    #[serde(default)]
    pub proxies: Vec<ManagedProxy>,
    #[serde(default)]
    pub bindings: BTreeMap<String, AccountNetworkBinding>,
    #[serde(default)]
    pub public: PublicTrafficPolicy,
    #[serde(default)]
    pub verification: VerificationSettings,
    #[serde(default)]
    pub failover: FailoverState,
}

fn default_schema() -> String {
    ACCOUNT_NETWORK_SCHEMA.to_string()
}

impl Default for AccountNetworkData {
    fn default() -> Self {
        Self {
            schema: ACCOUNT_NETWORK_SCHEMA.to_string(),
            proxies: Vec::new(),
            bindings: BTreeMap::new(),
            public: PublicTrafficPolicy::default(),
            verification: VerificationSettings::default(),
            failover: FailoverState::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualProxyImport {
    pub label: String,
    pub protocol: String,
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub fixed_exit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BindingPreviewRow {
    pub steam_id: String,
    pub proxy_id: String,
    pub allocation: String,
}

/// DPAPI-encrypted atomic persistence store for `account-network.dpapi.json`.
#[derive(Debug, Clone)]
pub struct AccountNetworkStore {
    path: PathBuf,
    plaintext_for_test: bool,
}

/// Explicit resolution of the configured public traffic policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicTrafficResolution {
    Blocked,
    Direct,
    Proxy(ProxySpec),
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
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
    let src_w: Vec<u16> = src.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    let dst_w: Vec<u16> = dst.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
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
    fs::rename(src, dst)
}

struct StoreLockGuard {
    _file: fs::File,
}

impl AccountNetworkStore {
    pub fn new(private_root: &Path) -> Self {
        Self {
            path: private_root.join(ACCOUNT_NETWORK_FILE),
            plaintext_for_test: false,
        }
    }

    pub fn new_for_test(path: PathBuf) -> Self {
        Self {
            path,
            plaintext_for_test: true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn lock_path(&self) -> PathBuf {
        let mut p = self.path.as_os_str().to_os_string();
        p.push(".lock");
        PathBuf::from(p)
    }

    fn acquire_store_lock(&self) -> Result<StoreLockGuard> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                ProxyError::InvalidConfig(format!("failed to create {}: {e}", parent.display()))
            })?;
        }
        let lock_path = self.lock_path();
        let mut last_err = None;
        for attempt in 0..40 {
            let mut opts = fs::OpenOptions::new();
            opts.create(true).write(true);
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt as _;
                // OS kernel-enforced exclusive lock (auto-released immediately if process exits/crashes).
                opts.share_mode(0);
            }
            match opts.open(&lock_path) {
                Ok(file) => return Ok(StoreLockGuard { _file: file }),
                Err(err) => {
                    last_err = Some(err);
                    std::thread::sleep(Duration::from_millis(25 * ((attempt % 8) + 1)));
                }
            }
        }
        Err(ProxyError::InvalidConfig(format!(
            "failed to acquire account-network store lock {}: {}",
            lock_path.display(),
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "lock busy".into())
        )))
    }

    pub fn load_with_fingerprint(&self) -> Result<(AccountNetworkData, Option<String>)> {
        if !self.path.try_exists().map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to stat {}: {e}", self.path.display()))
        })? {
            return Ok((AccountNetworkData::default(), None));
        }
        let raw = fs::read(&self.path)
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to read {}: {e}", self.path.display())))?;
        let fingerprint = sha256_hex(&raw);
        let plaintext = if self.plaintext_for_test {
            raw
        } else {
            // Support both DPAPI binary/base64 and UTF-8 JSON if explicitly stored by tests.
            match a3_win::dpapi::dpapi_unprotect_bytes(&raw) {
                Ok(dec) => dec,
                Err(_) => {
                    // Try base64-encoded DPAPI (Cyber format stores `{ "dpapi": "<base64>" }` or raw base64)
                    if let Ok(text) = std::str::from_utf8(&raw) {
                        if let Ok(val) = serde_json::from_str::<Value>(text) {
                            if let Some(b64) = val.get("dpapi").and_then(Value::as_str) {
                                use base64::Engine as _;
                                let bytes = base64::engine::general_purpose::STANDARD
                                    .decode(b64.trim())
                                    .map_err(|e| ProxyError::InvalidConfig(format!("invalid dpapi base64: {e}")))?;
                                a3_win::dpapi::dpapi_unprotect_bytes(&bytes).map_err(|e| {
                                    ProxyError::InvalidConfig(format!("dpapi unprotect failed: {e}"))
                                })?
                            } else if val.get("schema").and_then(Value::as_str) == Some(ACCOUNT_NETWORK_SCHEMA) {
                                raw
                            } else {
                                return Err(ProxyError::InvalidConfig(format!(
                                    "unrecognized account-network payload in {}",
                                    self.path.display()
                                )));
                            }
                        } else {
                            return Err(ProxyError::InvalidConfig(format!(
                                "failed to decrypt {}",
                                self.path.display()
                            )));
                        }
                    } else {
                        return Err(ProxyError::InvalidConfig(format!(
                            "failed to decrypt {}",
                            self.path.display()
                        )));
                    }
                }
            }
        };
        let mut data: AccountNetworkData = serde_json::from_slice(&plaintext).map_err(|e| {
            ProxyError::InvalidConfig(format!("malformed account-network JSON: {e}"))
        })?;
        // Crash recovery invariant: if an earlier failover transaction left `pending` on disk,
        // halt automatic failover until the operator reviews and clears it.
        if data.failover.pending.is_some() {
            data.failover.interrupted = true;
            data.failover.enabled = false;
        }
        Ok((data, Some(fingerprint)))
    }

    pub fn load(&self) -> Result<AccountNetworkData> {
        self.load_with_fingerprint().map(|(data, _)| data)
    }

    fn encode_payload(&self, data: &AccountNetworkData) -> Result<Vec<u8>> {
        let json_bytes = serde_json::to_vec_pretty(data)
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to serialize network store: {e}")))?;
        if self.plaintext_for_test {
            Ok(json_bytes)
        } else {
            let enc = a3_win::dpapi::dpapi_protect_bytes(&json_bytes)
                .map_err(|e| ProxyError::InvalidConfig(format!("dpapi protect failed: {e}")))?;
            use base64::Engine as _;
            let wrapped = json!({
                "schema": "tbh-dpapi-envelope-v1",
                "dpapi": base64::engine::general_purpose::STANDARD.encode(enc),
            });
            serde_json::to_vec(&wrapped)
                .map_err(|e| ProxyError::InvalidConfig(format!("failed to encode dpapi envelope: {e}")))
        }
    }

    fn write_payload_atomic(&self, payload: &[u8]) -> Result<String> {
        let tmp = self.path.with_extension(format!("tmp.{}", uuid::Uuid::new_v4()));
        {
            let mut file = fs::File::create(&tmp).map_err(|e| {
                ProxyError::InvalidConfig(format!("failed to create {}: {e}", tmp.display()))
            })?;
            use std::io::Write as _;
            file.write_all(payload).map_err(|e| {
                ProxyError::InvalidConfig(format!("failed to write {}: {e}", tmp.display()))
            })?;
            file.sync_all().map_err(|e| {
                ProxyError::InvalidConfig(format!("failed to fsync {}: {e}", tmp.display()))
            })?;
        }
        let mut last_err = None;
        for attempt in 0..8 {
            match replace_file_atomic(&tmp, &self.path) {
                Ok(()) => return Ok(sha256_hex(payload)),
                Err(err) => {
                    // Never delete `self.path` before replacement succeeds; only retry brief AV/sharing locks.
                    last_err = Some(err);
                    std::thread::sleep(Duration::from_millis(25 * (attempt + 1)));
                }
            }
        }
        let _ = fs::remove_file(&tmp);
        Err(ProxyError::InvalidConfig(format!(
            "failed to commit {}: {}",
            self.path.display(),
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown error".into())
        )))
    }

    /// Saves `data` atomically only if the current on-disk file fingerprint matches `expected_fingerprint`
    /// (`None` expects no file on disk yet). Detects concurrent multi-instance writes and returns
    /// `ProxyError::Conflict` without clobbering the newer file.
    pub fn save_checked(
        &self,
        data: &AccountNetworkData,
        expected_fingerprint: Option<&str>,
    ) -> Result<String> {
        let _lock = self.acquire_store_lock()?;
        let current_fp = if self.path.exists() {
            let raw = fs::read(&self.path).map_err(|e| {
                ProxyError::InvalidConfig(format!("failed to read {}: {e}", self.path.display()))
            })?;
            Some(sha256_hex(&raw))
        } else {
            None
        };
        if current_fp.as_deref() != expected_fingerprint {
            return Err(ProxyError::Conflict(format!(
                "concurrent modification detected on {}",
                self.path.display()
            )));
        }
        let payload = self.encode_payload(data)?;
        self.write_payload_atomic(&payload)
    }

    pub fn save(&self, data: &AccountNetworkData) -> Result<()> {
        let _lock = self.acquire_store_lock()?;
        let payload = self.encode_payload(data)?;
        let _ = self.write_payload_atomic(&payload)?;
        Ok(())
    }

    /// Apply a short, local update to the latest data under the writer lock.
    /// The callback returns the result and whether to persist its changes.
    pub fn update<T>(&self, apply: impl FnOnce(&mut AccountNetworkData) -> (T, bool)) -> Result<T> {
        let _lock = self.acquire_store_lock()?;
        let mut data = self.load()?;
        let (result, changed) = apply(&mut data);
        if changed {
            let payload = self.encode_payload(&data)?;
            self.write_payload_atomic(&payload)?;
        }
        Ok(result)
    }
}

impl AccountNetworkData {
    pub fn find_proxy(&self, proxy_id: &str) -> Option<&ManagedProxy> {
        self.proxies.iter().find(|p| p.id == proxy_id)
    }

    pub fn find_proxy_mut(&mut self, proxy_id: &str) -> Option<&mut ManagedProxy> {
        self.proxies.iter_mut().find(|p| p.id == proxy_id)
    }

    pub fn binding_for_steam(&self, steam_id: &str) -> Option<&AccountNetworkBinding> {
        self.bindings.get(steam_id)
    }

    pub fn resolve_spec_for_steam(&self, steam_id: &str) -> Option<Result<(ProxySpec, i64)>> {
        let binding = self.bindings.get(steam_id)?;
        if !binding.enabled {
            return None;
        }
        if binding.mode.eq_ignore_ascii_case("direct") {
            return Some(Ok((ProxySpec::Direct, binding.revision)));
        }
        let proxy_id = binding.proxy_id.as_deref()?;
        let proxy = match self.find_proxy(proxy_id) {
            Some(p) => p,
            None => {
                return Some(Err(ProxyError::InvalidConfig(format!(
                    "bound proxy {proxy_id} not found for steam_id {steam_id}"
                ))));
            }
        };
        Some(proxy.to_proxy_spec().map(|spec| (spec, binding.revision)))
    }

    pub fn resolve_public_policy(&self) -> Result<PublicTrafficResolution> {
        match self.public.mode.trim() {
            "blocked" | "" => Ok(PublicTrafficResolution::Blocked),
            "direct" => Ok(PublicTrafficResolution::Direct),
            "proxy" => {
                let Some(pid) = self.public.proxy_id.as_deref() else {
                    return Err(ProxyError::InvalidConfig("public proxy mode missing proxyId".into()));
                };
                let proxy = self.find_proxy(pid).ok_or_else(|| {
                    ProxyError::InvalidConfig(format!("public proxy {pid} not found"))
                })?;
                Ok(PublicTrafficResolution::Proxy(proxy.to_proxy_spec()?))
            }
            other => Err(ProxyError::InvalidConfig(format!(
                "invalid public traffic mode {other:?}"
            ))),
        }
    }

    pub fn resolve_public_spec(&self) -> Result<Option<ProxySpec>> {
        match self.resolve_public_policy()? {
            PublicTrafficResolution::Blocked => Ok(None),
            PublicTrafficResolution::Direct => Ok(Some(ProxySpec::Direct)),
            PublicTrafficResolution::Proxy(spec) => Ok(Some(spec)),
        }
    }

    pub fn import_manual_proxies(
        &mut self,
        items: &[ManualProxyImport],
        now_ms: i64,
    ) -> Result<Vec<String>> {
        if items.is_empty() || items.len() > 500 {
            return Err(ProxyError::InvalidConfig(
                "import requires between 1 and 500 proxies".into(),
            ));
        }
        // Validate and stage all updates onto a clone so a failing row never leaves partial state.
        let mut staged_proxies = self.proxies.clone();
        let mut added_ids = Vec::with_capacity(items.len());
        for item in items {
            let label = item.label.trim();
            let host = item.host.trim();
            if label.is_empty() || label.len() > 80 {
                return Err(ProxyError::InvalidConfig("proxy label must be 1..=80 chars".into()));
            }
            if host.is_empty() || item.port == 0 {
                return Err(ProxyError::InvalidConfig(format!(
                    "proxy {label:?} requires valid host and port"
                )));
            }
            let protocol = ManagedProxyProtocol::parse(&item.protocol)?;
            let candidate = ManagedProxy {
                id: format!("proxy-{}", uuid::Uuid::new_v4().simple()),
                label: label.to_string(),
                protocol,
                host: host.to_string(),
                port: item.port,
                username: item.username.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
                password: item.password.as_deref().filter(|s| !s.is_empty()).map(str::to_string),
                fixed_exit: item.fixed_exit,
                source: "manual".to_string(),
                clash_fingerprint: None,
                clash_group_id: None,
                clash_node_name: None,
                check: None,
                last_verification: None,
                quarantine: None,
                created_at: now_ms,
            };
            // Validate spec immediately (fail-closed on bad host/port/auth).
            let _ = candidate.to_proxy_spec()?;
            if let Some(existing) = staged_proxies.iter_mut().find(|p| {
                p.source == "manual"
                    && p.protocol == candidate.protocol
                    && p.host.eq_ignore_ascii_case(&candidate.host)
                    && p.port == candidate.port
                    && p.username == candidate.username
            }) {
                existing.label = candidate.label;
                existing.password = candidate.password;
                existing.fixed_exit = candidate.fixed_exit;
                added_ids.push(existing.id.clone());
            } else {
                added_ids.push(candidate.id.clone());
                staged_proxies.push(candidate);
            }
        }
        self.proxies = staged_proxies;
        Ok(added_ids)
    }

    pub fn upsert_clash_proxy(&mut self, proxy: ManagedProxy) -> String {
        if let Some(fp) = proxy.clash_fingerprint.as_deref() {
            if let Some(existing) = self
                .proxies
                .iter_mut()
                .find(|p| p.clash_fingerprint.as_deref() == Some(fp))
            {
                existing.label = proxy.label;
                existing.host = proxy.host;
                existing.port = proxy.port;
                existing.username = proxy.username;
                existing.password = proxy.password;
                existing.clash_group_id = proxy.clash_group_id;
                existing.clash_node_name = proxy.clash_node_name;
                if let Some(observed_at) = proxy.last_verification.as_ref().map(|v| v.at) {
                    if existing
                        .last_verification
                        .as_ref()
                        .is_some_and(|v| v.at > observed_at)
                        || existing
                            .quarantine
                            .as_ref()
                            .is_some_and(|q| q.at >= observed_at)
                    {
                        return existing.id.clone();
                    }
                }
                let freshly_verified_ok = proxy
                    .check
                    .as_ref()
                    .is_some_and(|c| !c.exit.is_empty() && c.steam_ok && c.backend_ok)
                    && proxy
                        .last_verification
                        .as_ref()
                        .is_none_or(|v| v.status == "ok");
                if freshly_verified_ok {
                    existing.fixed_exit = proxy.fixed_exit;
                    existing.check = proxy.check;
                    existing.last_verification = proxy.last_verification;
                    existing.quarantine = None;
                } else {
                    if proxy.check.is_some() {
                        existing.check = proxy.check;
                        existing.fixed_exit = proxy.fixed_exit;
                    }
                    if proxy.last_verification.is_some() {
                        existing.last_verification = proxy.last_verification;
                    }
                    if proxy.quarantine.is_some() {
                        existing.quarantine = proxy.quarantine;
                    }
                }
                return existing.id.clone();
            }
        }
        let id = proxy.id.clone();
        self.proxies.push(proxy);
        id
    }

    pub fn public_exit_ip(&self) -> Option<&str> {
        if self.public.mode != "proxy" {
            return None;
        }
        let pid = self.public.proxy_id.as_deref()?;
        self.find_proxy(pid)?.exit_ip()
    }

    pub fn is_public_proxy(&self, proxy: &ManagedProxy) -> bool {
        if self.public.mode != "proxy" {
            return false;
        }
        if self.public.proxy_id.as_deref() == Some(proxy.id.as_str()) {
            return true;
        }
        if let (Some(pub_exit), Some(p_exit)) = (self.public_exit_ip(), proxy.exit_ip()) {
            return pub_exit == p_exit;
        }
        false
    }

    /// Preview balanced allocation across verified ready proxies (Cyber `preview()` parity).
    pub fn preview_allocation(
        &self,
        steam_ids: &[String],
        allocation: &str,
    ) -> Vec<BindingPreviewRow> {
        let independent = allocation.eq_ignore_ascii_case("independent");
        let mut eligible: Vec<&ManagedProxy> = self
            .proxies
            .iter()
            .filter(|p| p.is_healthy_for_failover() && !self.is_public_proxy(p))
            .collect();
        // Deduplicate by exit IP so two proxies sharing the same exit aren't treated as separate exits.
        let mut seen_exits = HashSet::new();
        eligible.retain(|p| {
            p.exit_ip()
                .map(|e| seen_exits.insert(e.to_string()))
                .unwrap_or(false)
        });
        let mut loads: HashMap<String, usize> = eligible.iter().map(|p| (p.id.clone(), 0)).collect();
        let mut rows = Vec::with_capacity(steam_ids.len());
        for sid in steam_ids {
            let chosen = eligible
                .iter()
                .filter(|p| !independent || loads.get(&p.id).copied().unwrap_or(0) == 0)
                .min_by_key(|p| (loads.get(&p.id).copied().unwrap_or(0), p.id.as_str()))
                .map(|p| p.id.clone());
            if let Some(ref pid) = chosen {
                *loads.entry(pid.clone()).or_default() += 1;
            }
            rows.push(BindingPreviewRow {
                steam_id: sid.clone(),
                proxy_id: chosen.unwrap_or_default(),
                allocation: if independent { "independent" } else { "shared" }.to_string(),
            });
        }
        rows
    }

    /// Record a deduplicated disconnect episode for an exit IP (10-min window, 30-s batch dedupe).
    /// Returns the number of episodes in the active 10-minute window.
    pub fn record_disconnect_episode(&mut self, exit_ip: &str, now_ms: i64) -> usize {
        let entries = self
            .failover
            .disconnect_episodes_by_exit
            .entry(exit_ip.to_string())
            .or_default();
        entries.retain(|&ts| now_ms.saturating_sub(ts) <= DISCONNECT_WINDOW_MS);
        let deduped = entries
            .last()
            .is_some_and(|&last| now_ms.saturating_sub(last) < DISCONNECT_BATCH_MS);
        if !deduped {
            entries.push(now_ms);
        }
        entries.len()
    }

    /// Record a consecutive probe failure for a proxy. Returns current consecutive count.
    pub fn record_probe_failure(
        &mut self,
        proxy_id: &str,
        now_ms: i64,
        message: impl Into<String>,
    ) -> u32 {
        let streak = self
            .failover
            .probe_failures_by_proxy
            .entry(proxy_id.to_string())
            .or_default();
        if streak.last_at > 0 && now_ms.saturating_sub(streak.last_at) > PROBE_FAIL_RESET_MS {
            streak.count = 0;
        }
        if streak.last_at == 0 || now_ms.saturating_sub(streak.last_at) >= PROBE_FAIL_MIN_INTERVAL_MS
        {
            streak.count = streak.count.saturating_add(1);
            streak.last_at = now_ms;
        }
        streak.last_message = Some(message.into());
        streak.count
    }

    pub fn clear_probe_failure(&mut self, proxy_id: &str) {
        self.failover.probe_failures_by_proxy.remove(proxy_id);
    }

    /// Cyber-aligned healthy redistribution planner:
    /// - Quarantined, unverified, changed-exit, non-fixedExit, and public proxies are excluded.
    /// - `independent` accounts only receive `load == 0` exits (never share).
    /// - `shared` accounts never enter exits occupied by an `independent` account.
    /// - Accounts still inside their 10-minute switch cooldown are skipped.
    pub fn plan_healthy_redistribution(
        &self,
        failed_proxy_id: &str,
        now_ms: i64,
        excluded_target_ids: &HashSet<String>,
    ) -> Vec<FailoverAssignment> {
        let failed_exit = self
            .find_proxy(failed_proxy_id)
            .and_then(|p| p.exit_ip())
            .map(str::to_string);

        // Identify affected active bindings on the failed proxy (or sharing its failed exit IP).
        let mut affected: Vec<&AccountNetworkBinding> = self
            .bindings
            .values()
            .filter(|b| {
                b.enabled
                    && b.mode == "proxy"
                    && b.proxy_id.as_deref().is_some_and(|pid| {
                        pid == failed_proxy_id
                            || failed_exit.as_deref().is_some_and(|fe| {
                                self.find_proxy(pid).and_then(|p| p.exit_ip()) == Some(fe)
                            })
                    })
                    && self
                        .failover
                        .cooldown_until_by_steam
                        .get(&b.steam_id)
                        .is_none_or(|&until| now_ms >= until)
            })
            .collect();
        // Allocate `independent` accounts first so they claim empty exits before `shared` fills them.
        affected.sort_by_key(|b| (b.allocation != "independent", b.steam_id.as_str()));

        // Current loads & exclusive-occupied flags on candidate healthy proxies.
        let mut loads: HashMap<String, usize> = HashMap::new();
        let mut independent_occupied: HashSet<String> = HashSet::new();
        for b in self.bindings.values() {
            if !b.enabled || b.mode != "proxy" {
                continue;
            }
            if let Some(pid) = b.proxy_id.as_deref() {
                if pid == failed_proxy_id {
                    continue;
                }
                *loads.entry(pid.to_string()).or_default() += 1;
                if b.allocation == "independent" {
                    independent_occupied.insert(pid.to_string());
                }
            }
        }

        // Eligible targets (deduplicated by exit IP, excluding failed exit and public route).
        let mut seen_exits = HashSet::new();
        let candidates: Vec<&ManagedProxy> = self
            .proxies
            .iter()
            .filter(|p| {
                p.id != failed_proxy_id
                    && !excluded_target_ids.contains(&p.id)
                    && p.is_healthy_for_failover()
                    && !self.is_public_proxy(p)
                    && failed_exit.as_deref() != p.exit_ip()
                    && p.exit_ip()
                        .map(|e| seen_exits.insert(e.to_string()))
                        .unwrap_or(false)
            })
            .collect();

        let failed_region = self
            .find_proxy(failed_proxy_id)
            .and_then(|p| proxy_region_prefix(&p.label));

        let mut assignments = Vec::new();
        for binding in affected {
            let is_ind = binding.allocation == "independent";
            let eligible: Vec<&&ManagedProxy> = candidates
                .iter()
                .filter(|p| {
                    let load = loads.get(&p.id).copied().unwrap_or(0);
                    if is_ind {
                        load == 0
                    } else {
                        !independent_occupied.contains(&p.id)
                    }
                })
                .collect();
            let min_load = eligible
                .iter()
                .map(|p| loads.get(&p.id).copied().unwrap_or(0))
                .min();
            let target = eligible.into_iter().min_by_key(|p| {
                let load = loads.get(&p.id).copied().unwrap_or(0);
                // Prefer same region when its load is within +2 of the global minimum load,
                // avoiding cross-continent evictions (e.g. HK -> Ukraine) during single-node faults.
                let region_penalty = match (failed_region, proxy_region_prefix(&p.label), min_load) {
                    (Some(fr), Some(pr), Some(ml)) if fr == pr && load <= ml.saturating_add(2) => 0u8,
                    (Some(_), _, _) => 1u8,
                    _ => 0u8,
                };
                (region_penalty, load, p.id.as_str())
            });
            let Some(target) = target else {
                continue;
            };
            *loads.entry(target.id.clone()).or_default() += 1;
            if is_ind {
                independent_occupied.insert(target.id.clone());
            }
            assignments.push(FailoverAssignment {
                steam_id: binding.steam_id.clone(),
                from: binding.proxy_id.clone().unwrap_or_else(|| failed_proxy_id.to_string()),
                to: target.id.clone(),
            });
        }
        assignments
    }

    pub fn push_failover_history(&mut self, entry: FailoverHistoryEntry) {
        self.failover.history.insert(0, entry);
        self.failover.history.truncate(MAX_FAILOVER_HISTORY);
    }
}

/// Extracts a coarse geographic region prefix from a proxy label (e.g. `"香港"` from `"香港A05"`,
/// `"日本"` from `"日本B02"`, `"美国"` from `"美国A01"`). Returns `None` for ASCII-only synthetic
/// labels like `"Node-A"` so existing tie-breakers stay deterministic.
fn proxy_region_prefix(label: &str) -> Option<&str> {
    let trimmed = label.trim();
    let end = trimmed
        .char_indices()
        .find(|&(_, c)| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c.is_whitespace())
        .map(|(idx, _)| idx)
        .unwrap_or(trimmed.len());
    let prefix = &trimmed[..end];
    if prefix.chars().count() >= 2 {
        Some(prefix)
    } else {
        None
    }
}

impl AccountNetworkData {

    /// Builds a redacted JSON snapshot safe for `/api/account-network` (never exposes credentials).
    pub fn to_public_view(
        &self,
        known_accounts: &[(String, String)], // (steam_id, profile_label)
        verification_running: bool,
        verification_phase: Option<&str>,
        failover_switching: bool,
    ) -> Value {
        let mut binding_counts: HashMap<&str, (usize, usize)> = HashMap::new(); // (total, independent)
        for b in self.bindings.values() {
            if !b.enabled || b.mode != "proxy" {
                continue;
            }
            if let Some(pid) = b.proxy_id.as_deref() {
                let entry = binding_counts.entry(pid).or_default();
                entry.0 += 1;
                if b.allocation == "independent" {
                    entry.1 += 1;
                }
            }
        }
        let proxies_json: Vec<Value> = self
            .proxies
            .iter()
            .map(|p| {
                let (total, ind) = binding_counts.get(p.id.as_str()).copied().unwrap_or((0, 0));
                json!({
                    "id": p.id,
                    "label": p.label,
                    "protocol": p.protocol,
                    "host": p.host,
                    "port": p.port,
                    "hasAuth": p.username.is_some() || p.password.is_some(),
                    "fixedExit": p.fixed_exit,
                    "source": p.source,
                    "ready": p.is_ready(),
                    "bindings": total,
                    "enabledBindings": total,
                    "independentBindings": ind,
                    "check": p.check,
                    "lastVerification": p.last_verification,
                    "quarantine": p.quarantine,
                    "createdAt": p.created_at,
                })
            })
            .collect();

        let accounts_json: Vec<Value> = known_accounts
            .iter()
            .map(|(steam_id, label)| {
                if let Some(b) = self.bindings.get(steam_id) {
                    let proxy = b.proxy_id.as_deref().and_then(|pid| self.find_proxy(pid));
                    let status = if !b.enabled {
                        "未启用"
                    } else if b.mode == "direct" {
                        "普通连接"
                    } else if let Some(p) = proxy {
                        if p.quarantine.is_some() {
                            "节点异常隔离"
                        } else if p.is_exit_changed() {
                            "出口已变化 · 待核对"
                        } else if p.is_ready() {
                            "已绑定 · 就绪"
                        } else {
                            "已绑定 · 待验证"
                        }
                    } else {
                        "代理已失效"
                    };
                    json!({
                        "steamId": steam_id,
                        "profileId": label,
                        "mode": b.mode,
                        "proxyId": b.proxy_id,
                        "proxyLabel": proxy.map(|p| p.label.as_str()),
                        "allocation": b.allocation,
                        "enabled": b.enabled,
                        "revision": b.revision,
                        "previousProxyId": b.previous_proxy_id,
                        "exit": proxy.and_then(|p| p.exit_ip()),
                        "checkedAt": proxy.and_then(|p| p.check.as_ref().map(|c| c.at)),
                        "status": status,
                    })
                } else {
                    json!({
                        "steamId": steam_id,
                        "profileId": label,
                        "mode": "direct",
                        "proxyId": Value::Null,
                        "proxyLabel": Value::Null,
                        "allocation": "shared",
                        "enabled": false,
                        "revision": 0,
                        "exit": Value::Null,
                        "checkedAt": Value::Null,
                        "status": "未配置",
                    })
                }
            })
            .collect();

        let routes: Vec<Value> = self
            .failover
            .probe_failures_by_proxy
            .iter()
            .filter(|(_, s)| s.count > 0)
            .map(|(pid, s)| {
                json!({
                    "proxyId": pid,
                    "failures": s.count,
                    "lastAt": s.last_at,
                    "message": s.last_message.clone().unwrap_or_else(|| format!("连续探活失败 {} 次", s.count)),
                })
            })
            .collect();

        json!({
            "schema": self.schema,
            "proxies": proxies_json,
            "accounts": accounts_json,
            "public": self.public,
            "verification": {
                "enabled": self.verification.enabled,
                "intervalMinutes": self.verification.interval_minutes,
                "running": verification_running,
                "phase": verification_phase,
                "exitReviewMode": "metadata",
            },
            "failover": {
                "supportsMutualFallback": true,
                "enabled": self.failover.enabled,
                "interrupted": self.failover.interrupted,
                "switching": failover_switching,
                "routes": routes,
                "history": self.failover.history,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_proxy(id: &str, exit: &str, fixed: bool) -> ManagedProxy {
        ManagedProxy {
            id: id.to_string(),
            label: format!("Node-{id}"),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".to_string(),
            port: 18080,
            username: Some("u".to_string()),
            password: Some("secret-pass".to_string()),
            fixed_exit: fixed,
            source: "clash-local".to_string(),
            clash_fingerprint: Some(format!("fp-{id}")),
            clash_group_id: None,
            clash_node_name: Some(format!("Node-{id}")),
            check: Some(ProxyCheckRecord {
                at: 1000,
                exit: exit.to_string(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 42,
            }),
            last_verification: None,
            quarantine: None,
            created_at: 1000,
        }
    }

    #[test]
    fn applying_probe_results_keeps_newer_runtime_quarantine_and_binding() {
        let dir =
            std::env::temp_dir().join(format!("a3-probe-concurrency-{}", uuid::Uuid::new_v4()));
        let store = AccountNetworkStore::new_for_test(dir.join("network.json"));
        let mut original = AccountNetworkData::default();
        let mut fresh = mk_proxy("probe-node", "198.51.100.1", true);
        original.proxies.push(fresh.clone());
        store.save(&original).unwrap();
        let (mut stale, old_fp) = store.load_with_fingerprint().unwrap();
        fresh.last_verification = Some(ProxyVerificationRecord {
            at: 2000,
            status: "ok".into(),
            observed_exit: Some("198.51.100.1".into()),
            message: None,
        });

        store
            .update(|data| {
                data.proxies[0].quarantine = Some(ProxyQuarantine {
                    at: 2001,
                    reason: "resident transport failure after probe started".into(),
                    episodes: 1,
                });
                data.bindings.insert(
                    "steam".into(),
                    AccountNetworkBinding {
                        steam_id: "steam".into(),
                        mode: "proxy".into(),
                        proxy_id: Some("next-node".into()),
                        allocation: "shared".into(),
                        enabled: true,
                        revision: 2,
                        previous_proxy_id: Some("probe-node".into()),
                    },
                );
                ((), true)
            })
            .unwrap();

        stale.upsert_clash_proxy(fresh.clone());
        assert!(matches!(
            store.save_checked(&stale, old_fp.as_deref()),
            Err(ProxyError::Conflict(_))
        ));
        store
            .update(|data| {
                data.upsert_clash_proxy(fresh);
                data.upsert_clash_proxy(mk_proxy("newly-probed", "198.51.100.2", true));
                ((), true)
            })
            .unwrap();
        let after = store.load().unwrap();
        assert_eq!(
            after.bindings["steam"].proxy_id.as_deref(),
            Some("next-node")
        );
        assert_eq!(after.proxies[0].quarantine.as_ref().unwrap().at, 2001);
        assert!(after.find_proxy("newly-probed").unwrap().is_ready());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn disconnect_episodes_dedupe_within_30s_and_prune_10min() {
        let mut data = AccountNetworkData::default();
        assert_eq!(data.record_disconnect_episode("1.1.1.1", 1_000), 1);
        assert_eq!(data.record_disconnect_episode("1.1.1.1", 15_000), 1); // deduped (<30s)
        assert_eq!(data.record_disconnect_episode("1.1.1.1", 35_000), 2);
        assert_eq!(data.record_disconnect_episode("1.1.1.1", 70_000), 3); // hits threshold=3
        // After 10 min + 1 ms from first episode, old ones prune
        assert_eq!(
            data.record_disconnect_episode("1.1.1.1", 70_000 + DISCONNECT_WINDOW_MS + 1),
            1
        );
    }

    #[test]
    fn redistribution_respects_independent_public_quarantine_and_cooldown() {
        let mut data = AccountNetworkData::default();
        data.proxies.push(mk_proxy("p-fail", "1.1.1.1", true));
        data.proxies.push(mk_proxy("p-pub", "2.2.2.2", true));
        data.proxies.push(mk_proxy("p-ind", "3.3.3.3", true));
        data.proxies.push(mk_proxy("p-free-a", "4.4.4.4", true));
        data.proxies.push(mk_proxy("p-free-b", "5.5.5.5", true));
        let mut quarantined = mk_proxy("p-quar", "6.6.6.6", true);
        quarantined.quarantine = Some(ProxyQuarantine {
            at: 1000,
            reason: "probe-failures".into(),
            episodes: 3,
        });
        data.proxies.push(quarantined);
        data.public = PublicTrafficPolicy {
            mode: "proxy".into(),
            proxy_id: Some("p-pub".into()),
        };

        // p-ind is occupied by an independent account -> shared accounts MUST NOT land on p-ind
        data.bindings.insert(
            "7656001".into(),
            AccountNetworkBinding {
                steam_id: "7656001".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-ind".into()),
                allocation: "independent".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        // Affected accounts on p-fail: 1 independent, 2 shared, 1 on cooldown
        for (sid, alloc) in [
            ("7656002", "independent"),
            ("7656003", "shared"),
            ("7656004", "shared"),
            ("7656005", "shared"),
        ] {
            data.bindings.insert(
                sid.into(),
                AccountNetworkBinding {
                    steam_id: sid.into(),
                    mode: "proxy".into(),
                    proxy_id: Some("p-fail".into()),
                    allocation: alloc.into(),
                    enabled: true,
                    revision: 1,
                    previous_proxy_id: None,
                },
            );
        }
        data.failover
            .cooldown_until_by_steam
            .insert("7656005".into(), 999_999);

        let plan = data.plan_healthy_redistribution("p-fail", 50_000, &HashSet::new());
        assert_eq!(plan.len(), 3, "cooldown account 7656005 must be skipped");
        // Independent account 7656002 takes one empty exit exclusively (p-free-a)
        assert_eq!(plan[0].steam_id, "7656002");
        assert_eq!(plan[0].to, "p-free-a");
        // Both shared accounts MUST land on p-free-b (not p-pub, not p-quar, not p-ind, not p-free-a!)
        assert_eq!(plan[1].to, "p-free-b");
        assert_eq!(plan[2].to, "p-free-b");

        // Redacted public view must NEVER leak password
        let view = data.to_public_view(&[("7656002".into(), "m-7656002".into())], false, None, false);
        assert!(!view.to_string().contains("secret-pass"));
    }

    #[test]
    fn store_roundtrip_and_crash_pending_sets_interrupted() {
        let tmp = std::env::temp_dir().join(format!("tbh_net_store_{}.json", uuid::Uuid::new_v4()));
        let store = AccountNetworkStore::new_for_test(tmp.clone());
        let mut data = AccountNetworkData::default();
        data.failover.enabled = true;
        data.failover.pending = Some(FailoverPendingTxn {
            started_at: 1000,
            from_proxy_id: "p1".into(),
            from_exit: Some("1.1.1.1".into()),
            assignments: vec![],
            reason: "probe-failures".into(),
        });
        store.save(&data).unwrap();
        let reloaded = store.load().unwrap();
        assert!(reloaded.failover.interrupted);
        assert!(!reloaded.failover.enabled);
        let _ = fs::remove_file(&tmp);
        let _ = fs::remove_file(store.lock_path());
    }

    #[test]
    fn p1_3_manual_import_is_all_or_nothing_and_save_checked_detects_concurrent_conflict() {
        let tmp = std::env::temp_dir().join(format!("tbh_net_cas_{}.json", uuid::Uuid::new_v4()));
        let store = AccountNetworkStore::new_for_test(tmp.clone());

        // 1. All-or-nothing manual import: 1 valid + 1 invalid leaves data untouched.
        let mut data = AccountNetworkData::default();
        let err = data
            .import_manual_proxies(
                &[
                    ManualProxyImport {
                        label: "Valid-1".into(),
                        protocol: "http-connect".into(),
                        host: "127.0.0.1".into(),
                        port: 18080,
                        username: None,
                        password: None,
                        fixed_exit: true,
                    },
                    ManualProxyImport {
                        label: "Broken-2".into(),
                        protocol: "http-connect".into(),
                        host: "127.0.0.1".into(),
                        port: 0,
                        username: None,
                        password: None,
                        fixed_exit: true,
                    },
                ],
                1000,
            )
            .unwrap_err();
        assert!(err.to_string().contains("Broken-2"));
        assert!(data.proxies.is_empty(), "failed batch import must not mutate earlier proxies");

        // 2. Public policy distinguishes Blocked vs Direct vs Proxy.
        assert_eq!(data.resolve_public_policy().unwrap(), PublicTrafficResolution::Blocked);
        data.public.mode = "direct".into();
        assert_eq!(data.resolve_public_policy().unwrap(), PublicTrafficResolution::Direct);
        data.public.mode = "blocked".into();
        assert_eq!(data.resolve_public_policy().unwrap(), PublicTrafficResolution::Blocked);

        // 3. Concurrent multi-instance CAS conflict detection.
        let (mut inst_a, fp_a) = store.load_with_fingerprint().unwrap();
        let (mut inst_b, fp_b) = store.load_with_fingerprint().unwrap();
        assert_eq!(fp_a, None);
        assert_eq!(fp_b, None);

        inst_a
            .import_manual_proxies(
                &[ManualProxyImport {
                    label: "InstA".into(),
                    protocol: "http-connect".into(),
                    host: "127.0.0.1".into(),
                    port: 18081,
                    username: None,
                    password: None,
                    fixed_exit: true,
                }],
                2000,
            )
            .unwrap();
        let fp_after_a = store.save_checked(&inst_a, fp_a.as_deref()).unwrap();

        inst_b
            .import_manual_proxies(
                &[ManualProxyImport {
                    label: "InstB".into(),
                    protocol: "http-connect".into(),
                    host: "127.0.0.1".into(),
                    port: 18082,
                    username: None,
                    password: None,
                    fixed_exit: true,
                }],
                3000,
            )
            .unwrap();
        let conflict = store.save_checked(&inst_b, fp_b.as_deref()).unwrap_err();
        assert!(
            matches!(conflict, ProxyError::Conflict(_)),
            "stale concurrent save must fail with Conflict, got {conflict:?}"
        );

        // Disk still holds InstA intact with fingerprint == fp_after_a!
        let (reloaded, fp_reloaded) = store.load_with_fingerprint().unwrap();
        assert_eq!(fp_reloaded.as_deref(), Some(fp_after_a.as_str()));
        assert_eq!(reloaded.proxies.len(), 1);
        assert_eq!(reloaded.proxies[0].label, "InstA");

        let _ = fs::remove_file(&tmp);
        let _ = fs::remove_file(store.lock_path());
    }

    #[test]
    fn redistribution_prefers_same_region_before_cross_continent_node() {
        let mut data = AccountNetworkData::default();
        let mk_labeled = |id: &str, label: &str, exit: &str| {
            let mut p = mk_proxy(id, exit, true);
            p.label = label.to_string();
            p
        };
        data.proxies.push(mk_labeled("p-hk-05", "香港A05", "10.1.0.5"));
        // Lexicographically earlier ID in a distant region (`a-ua-01`) vs HK peer (`z-hk-06`)
        data.proxies.push(mk_labeled("a-ua-01", "乌克兰A01", "10.2.0.1"));
        data.proxies.push(mk_labeled("z-hk-06", "香港A06", "10.1.0.6"));
        data.bindings.insert(
            "7656901".into(),
            AccountNetworkBinding {
                steam_id: "7656901".into(),
                mode: "proxy".into(),
                proxy_id: Some("p-hk-05".into()),
                allocation: "shared".into(),
                enabled: true,
                revision: 1,
                previous_proxy_id: None,
            },
        );
        let plan = data.plan_healthy_redistribution("p-hk-05", 50_000, &HashSet::new());
        assert_eq!(plan.len(), 1);
        assert_eq!(
            plan[0].to, "z-hk-06",
            "HK failover must prefer healthy HK peer over cross-continent Ukraine node"
        );
    }

    #[test]
    fn upsert_clash_proxy_preserves_quarantine_and_verification_without_fresh_probe() {
        let mut data = AccountNetworkData::default();
        let mut initial = mk_proxy("p-clash-1", "203.0.113.55", true);
        initial.source = "clash".into();
        initial.clash_fingerprint = Some("fp-abc-123".into());
        initial.last_verification = Some(ProxyVerificationRecord {
            at: 1000,
            status: "failed".into(),
            observed_exit: Some("203.0.113.55".into()),
            message: Some("timeout".into()),
        });
        initial.quarantine = Some(ProxyQuarantine {
            at: 2000,
            reason: "disconnect_burst".into(),
            episodes: 3,
        });
        data.proxies.push(initial);

        // 1. Re-import same fingerprint WITHOUT a fresh probe -> MUST preserve quarantine, check, last_verification, fixed_exit
        let reimport_unprobed = ManagedProxy {
            id: "p-clash-new-id".into(),
            label: "HK-Renamed".into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 19999,
            username: Some("u".into()),
            password: Some("p".into()),
            fixed_exit: false,
            source: "clash".into(),
            clash_fingerprint: Some("fp-abc-123".into()),
            clash_group_id: Some("grp-2".into()),
            clash_node_name: Some("node-2".into()),
            check: None,
            last_verification: None,
            quarantine: None,
            created_at: 3000,
        };
        let kept_id = data.upsert_clash_proxy(reimport_unprobed);
        assert_eq!(kept_id, "p-clash-1");
        let p = data.find_proxy("p-clash-1").unwrap();
        assert_eq!(p.label, "HK-Renamed");
        assert!(p.quarantine.is_some(), "quarantine must NOT be cleared without fresh probe");
        assert_eq!(p.exit_ip(), Some("203.0.113.55"));
        assert!(p.fixed_exit);
        assert_eq!(p.last_verification.as_ref().unwrap().status, "failed");

        // 2. Re-import same fingerprint WITH a fresh successful probe -> updates check/verification and clears quarantine
        let reimport_probed = ManagedProxy {
            id: "p-clash-new-id-2".into(),
            label: "HK-Verified".into(),
            protocol: ManagedProxyProtocol::HttpConnect,
            host: "127.0.0.1".into(),
            port: 20000,
            username: Some("u".into()),
            password: Some("p".into()),
            fixed_exit: true,
            source: "clash".into(),
            clash_fingerprint: Some("fp-abc-123".into()),
            clash_group_id: Some("grp-3".into()),
            clash_node_name: Some("node-3".into()),
            check: Some(ProxyCheckRecord {
                at: 4000,
                exit: "203.0.113.77".into(),
                steam_ok: true,
                backend_ok: true,
                latency_ms: 42,
            }),
            last_verification: Some(ProxyVerificationRecord {
                at: 4000,
                status: "ok".into(),
                observed_exit: Some("203.0.113.77".into()),
                message: None,
            }),
            quarantine: None,
            created_at: 4000,
        };
        data.upsert_clash_proxy(reimport_probed);
        let p2 = data.find_proxy("p-clash-1").unwrap();
        assert!(p2.quarantine.is_none(), "fresh successful probe clears quarantine");
        assert_eq!(p2.exit_ip(), Some("203.0.113.77"));
        assert_eq!(p2.last_verification.as_ref().unwrap().status, "ok");
    }
}
