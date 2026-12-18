//! Versioned `hub-ipc-v1` contract between `steam-core` and hot-pluggable game worker plugins,
//! plus strict `worker.manifest.json` + streaming SHA-256 + reparse/hardlink/TOCTOU verification.

use a3_win::layout::{canonical_location, contains_location, reject_redirected_path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

pub const PROTOCOL_VERSION: &str = "hub-ipc-v1";
pub const APP_ID_A3: u32 = 5_045_040;
pub const IDENTITY_A3: &str = "tmw-server";
pub const APP_ID_TBH: u32 = 3_678_970;
pub const IDENTITY_TBH: &str = "nugemstudio-tbh";
pub const APP_ID_BOS: u32 = 5_367_810;
pub const IDENTITY_BOS: &str = "";
pub const APP_ID_DKO: u32 = 5_639_130;
pub const IDENTITY_DKO: &str = "dungekon";
/// Closed allowlist of Steam AppIDs supported by `steam-core` live market listing & ledger routing.
pub const SUPPORTED_LIVE_MARKET_APP_IDS: &[u32] = &[APP_ID_A3, APP_ID_BOS, APP_ID_DKO];

pub fn is_supported_live_market_app_id(app_id: u32) -> bool {
    SUPPORTED_LIVE_MARKET_APP_IDS.contains(&app_id)
}

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("invalid manifest field {field}: {reason}")]
    InvalidField { field: &'static str, reason: String },
    #[error("io error reading {path}: {reason}")]
    Io { path: String, reason: String },
    #[error("sha256 mismatch for {path}: expected={expected}, actual={actual}")]
    HashMismatch {
        path: String,
        expected: String,
        actual: String,
    },
}

const RESERVED_DOS_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

pub fn validate_safe_windows_filename(name: &str, field: &'static str) -> Result<(), ManifestError> {
    if name.is_empty() || name.len() > 128 {
        return Err(ManifestError::InvalidField {
            field,
            reason: "filename must be 1..=128 chars".into(),
        });
    }
    if name.starts_with(' ')
        || name.ends_with(' ')
        || name.ends_with('.')
        || name == "."
        || name == ".."
    {
        return Err(ManifestError::InvalidField {
            field,
            reason: "filename cannot have leading/trailing spaces or trailing dot".into(),
        });
    }
    if name.bytes().any(|b| {
        b < 0x20
            || matches!(
                b,
                b'/' | b'\\' | b':' | b'*' | b'?' | b'"' | b'<' | b'>' | b'|' | b'\0'
            )
    }) {
        return Err(ManifestError::InvalidField {
            field,
            reason: "filename contains forbidden Windows path/ADS/control chars".into(),
        });
    }
    let stem = name.split('.').next().unwrap_or("");
    if RESERVED_DOS_NAMES
        .iter()
        .any(|d| d.eq_ignore_ascii_case(stem))
    {
        return Err(ManifestError::InvalidField {
            field,
            reason: format!("reserved DOS device name '{name}' rejected"),
        });
    }
    let p = Path::new(name);
    if p.is_absolute()
        || p.components().count() != 1
        || p.components().any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(ManifestError::InvalidField {
            field,
            reason: "must be a single relative filename".into(),
        });
    }
    Ok(())
}

fn deserialize_nullable_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

/// Strictly allowlisted runtime options for `worker-bos` (`appId == APP_ID_BOS`).
/// Fail-Closed defaults: character registration and live Steam export stay disabled unless
/// explicitly opted in here AND permitted by `steam-core` host flags.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BosRuntimeManifestConfig {
    #[serde(default)]
    pub allow_register: bool,
    #[serde(default)]
    pub enable_live_export: bool,
    /// Independent opt-in for manual operator-submitted in-game Trading House ops (`th_list`/`th_cancel`/`th_collect`).
    /// Never enables automatic listing or Steam inventory export (`auction_upload`).
    #[serde(default)]
    pub enable_manual_trade_house: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_export_value_minor: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_currency: Option<u32>,
}

/// Optional non-readonly Dungekon Online runtime opt-ins declared in `plugins/dko/worker.manifest.json`.
/// Fail-Closed: every mutation flag defaults to `false` and live export requires BOTH manifest
/// opt-in AND `steam-core --enable-live-market`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DkoRuntimeManifestConfig {
    #[serde(default)]
    pub allow_char_create: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_class: Option<String>,
    #[serde(default)]
    pub enable_live_export: bool,
    /// Independent opt-in for manual operator-submitted in-game Trading House ops (`th_list`/`th_cancel`/`th_collect`).
    /// Never enables automatic listing or Steam inventory export (`auction_upload`).
    #[serde(default)]
    pub enable_manual_trade_house: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_export_value_minor: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_currency: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerManifest {
    pub game_code: String,
    pub display_name: String,
    pub app_id: u32,
    /// Empty string (`""`, or JSON `null`/omitted) denotes Steamworks `GetAuthTicketForWebApi(null)`.
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub ticket_identity: String,
    #[serde(default)]
    pub market_app_id: Option<u32>,
    #[serde(default)]
    pub market_context_id: Option<u32>,
    pub executable: String,
    pub sha256: String,
    #[serde(default)]
    pub readonly_probe: bool,
    pub protocol_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bos_runtime: Option<BosRuntimeManifestConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dko_runtime: Option<DkoRuntimeManifestConfig>,
}

impl WorkerManifest {
    pub fn validate_fields(&self) -> Result<(), ManifestError> {
        if self.protocol_version != PROTOCOL_VERSION {
            return Err(ManifestError::InvalidField {
                field: "protocolVersion",
                reason: format!("expected {PROTOCOL_VERSION}, got {}", self.protocol_version),
            });
        }
        if self.game_code.is_empty()
            || self.game_code.len() > 32
            || !self
                .game_code
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(ManifestError::InvalidField {
                field: "gameCode",
                reason: "must be 1..=32 lowercase alphanumeric/-/_ chars".into(),
            });
        }
        if self.display_name.trim().is_empty() || self.display_name.len() > 64 {
            return Err(ManifestError::InvalidField {
                field: "displayName",
                reason: "must be 1..=64 chars".into(),
            });
        }
        if self.app_id == 0 {
            return Err(ManifestError::InvalidField {
                field: "appId",
                reason: "must be > 0".into(),
            });
        }
        if self.ticket_identity.len() > 64
            || !self
                .ticket_identity
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(ManifestError::InvalidField {
                field: "ticketIdentity",
                reason: "must be empty/null or 1..=64 ASCII [a-zA-Z0-9._-] chars".into(),
            });
        }
        if self.readonly_probe && (self.market_app_id.is_some() || self.market_context_id.is_some())
        {
            return Err(ManifestError::InvalidField {
                field: "marketAppId",
                reason: "readonly_probe plugins must not declare marketAppId/marketContextId"
                    .into(),
            });
        }
        if let Some(mapp) = self.market_app_id {
            if mapp == 0 {
                return Err(ManifestError::InvalidField {
                    field: "marketAppId",
                    reason: "must be > 0 when set".into(),
                });
            }
        }
        if self.sha256.len() != 64 || !self.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ManifestError::InvalidField {
                field: "sha256",
                reason: "must be 64-char hex sha256".into(),
            });
        }
        validate_safe_windows_filename(&self.executable, "executable")?;
        if !self
            .executable
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return Err(ManifestError::InvalidField {
                field: "executable",
                reason: "executable must use safe ASCII filename characters".into(),
            });
        }
        if let Some(ref bos) = self.bos_runtime {
            if self.app_id != APP_ID_BOS || self.readonly_probe {
                return Err(ManifestError::InvalidField {
                    field: "bosRuntime",
                    reason: "bosRuntime is only allowed on non-readonly BoS (appId 5367810) manifests"
                        .into(),
                });
            }
            if let Some(min_val) = bos.min_export_value_minor {
                if !(0..=1_000_000).contains(&min_val) {
                    return Err(ManifestError::InvalidField {
                        field: "bosRuntime.minExportValueMinor",
                        reason: "must be within 0..=1_000_000".into(),
                    });
                }
            }
            if let Some(cur) = bos.market_currency {
                if !(1..=64).contains(&cur) {
                    return Err(ManifestError::InvalidField {
                        field: "bosRuntime.marketCurrency",
                        reason: "must be within 1..=64".into(),
                    });
                }
            }
        }
        if let Some(ref dko) = self.dko_runtime {
            if self.app_id != APP_ID_DKO || self.readonly_probe {
                return Err(ManifestError::InvalidField {
                    field: "dkoRuntime",
                    reason: "dkoRuntime is only allowed on non-readonly DKO (appId 5639130) manifests"
                        .into(),
                });
            }
            if let Some(ref cls) = dko.default_class {
                if cls.is_empty()
                    || cls.len() > 16
                    || !cls.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                {
                    return Err(ManifestError::InvalidField {
                        field: "dkoRuntime.defaultClass",
                        reason: "must be 1..=16 lowercase ASCII letters/_".into(),
                    });
                }
            }
            if let Some(min_val) = dko.min_export_value_minor {
                if !(0..=1_000_000).contains(&min_val) {
                    return Err(ManifestError::InvalidField {
                        field: "dkoRuntime.minExportValueMinor",
                        reason: "must be within 0..=1_000_000".into(),
                    });
                }
            }
            if dko.enable_live_export && self.market_app_id != Some(APP_ID_DKO) {
                return Err(ManifestError::InvalidField {
                    field: "dkoRuntime.enableLiveExport",
                    reason: "enableLiveExport requires marketAppId == 5639130".into(),
                });
            }
            if let Some(cur) = dko.market_currency {
                if !(1..=47).contains(&cur) {
                    return Err(ManifestError::InvalidField {
                        field: "dkoRuntime.marketCurrency",
                        reason: "must be within 1..=47".into(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Validates manifest fields, checks `plugin_dir` and target binary for Windows junctions,
    /// symlinks, reparse points, hard links (`nlink > 1`), and containment inside `plugins_root`,
    /// then computes a streaming SHA-256 digest.
    pub fn verify_binary_in_root(
        &self,
        plugins_root: &Path,
        plugin_dir: &Path,
    ) -> Result<PathBuf, ManifestError> {
        self.validate_fields()?;
        let root_canon = canonical_location(plugins_root).map_err(|e| ManifestError::Io {
            path: plugins_root.display().to_string(),
            reason: e.to_string(),
        })?;
        reject_redirected_path(plugin_dir).map_err(|e| ManifestError::InvalidField {
            field: "pluginDir",
            reason: e.to_string(),
        })?;
        let dir_canon = canonical_location(plugin_dir).map_err(|e| ManifestError::Io {
            path: plugin_dir.display().to_string(),
            reason: e.to_string(),
        })?;
        if !contains_location(&root_canon, &dir_canon) {
            return Err(ManifestError::InvalidField {
                field: "pluginDir",
                reason: "plugin directory escapes plugins root".into(),
            });
        }
        let exe_path = dir_canon.join(&self.executable);
        reject_redirected_path(&exe_path).map_err(|e| ManifestError::InvalidField {
            field: "executable",
            reason: e.to_string(),
        })?;
        let exe_canon = canonical_location(&exe_path).map_err(|e| ManifestError::Io {
            path: exe_path.display().to_string(),
            reason: e.to_string(),
        })?;
        if !contains_location(&dir_canon, &exe_canon) {
            return Err(ManifestError::InvalidField {
                field: "executable",
                reason: "executable escapes plugin directory".into(),
            });
        }
        let meta = std::fs::symlink_metadata(&exe_canon).map_err(|e| ManifestError::Io {
            path: exe_canon.display().to_string(),
            reason: e.to_string(),
        })?;
        if !meta.file_type().is_file() {
            return Err(ManifestError::InvalidField {
                field: "executable",
                reason: "target must be a regular file".into(),
            });
        }
        let actual = sha256_file(&exe_canon)?;
        let expected = self.sha256.to_ascii_lowercase();
        if actual != expected {
            return Err(ManifestError::HashMismatch {
                path: exe_canon.display().to_string(),
                expected,
                actual,
            });
        }
        Ok(exe_canon)
    }

    pub fn verify_binary(&self, plugin_dir: &Path) -> Result<PathBuf, ManifestError> {
        let root = plugin_dir.parent().unwrap_or(plugin_dir);
        self.verify_binary_in_root(root, plugin_dir)
    }

    /// Eliminates TOCTOU between verification and process spawn:
    /// opens the source binary with read-only sharing (blocking concurrent writers on Windows),
    /// streams bytes into an isolated per-launch staged executable while computing SHA-256 on
    /// the EXACT bytes copied, rejects mismatch & deletes the staged file on error, and applies
    /// read/execute-only sandbox ACL to the staged executable.
    pub fn verify_and_stage_binary(
        &self,
        plugins_root: &Path,
        plugin_dir: &Path,
        stage_dir: &Path,
        instance_id: &str,
    ) -> Result<PathBuf, ManifestError> {
        self.validate_fields()?;
        let root_canon = canonical_location(plugins_root).map_err(|e| ManifestError::Io {
            path: plugins_root.display().to_string(),
            reason: e.to_string(),
        })?;
        reject_redirected_path(plugin_dir).map_err(|e| ManifestError::InvalidField {
            field: "pluginDir",
            reason: e.to_string(),
        })?;
        let dir_canon = canonical_location(plugin_dir).map_err(|e| ManifestError::Io {
            path: plugin_dir.display().to_string(),
            reason: e.to_string(),
        })?;
        if !contains_location(&root_canon, &dir_canon) {
            return Err(ManifestError::InvalidField {
                field: "pluginDir",
                reason: "plugin directory escapes plugins root".into(),
            });
        }
        let exe_path = dir_canon.join(&self.executable);
        reject_redirected_path(&exe_path).map_err(|e| ManifestError::InvalidField {
            field: "executable",
            reason: e.to_string(),
        })?;
        let exe_canon = canonical_location(&exe_path).map_err(|e| ManifestError::Io {
            path: exe_path.display().to_string(),
            reason: e.to_string(),
        })?;
        if !contains_location(&dir_canon, &exe_canon) {
            return Err(ManifestError::InvalidField {
                field: "executable",
                reason: "executable escapes plugin directory".into(),
            });
        }

        std::fs::create_dir_all(stage_dir).map_err(|e| ManifestError::Io {
            path: stage_dir.display().to_string(),
            reason: e.to_string(),
        })?;
        reject_redirected_path(stage_dir).map_err(|e| ManifestError::InvalidField {
            field: "stageDir",
            reason: e.to_string(),
        })?;
        // Protect stage_dir so only owner + SYSTEM can write; restricted workers have RX only.
        platform_win::set_staged_dir_acl(stage_dir).map_err(|e| ManifestError::Io {
            path: stage_dir.display().to_string(),
            reason: e.to_string(),
        })?;

        let staged_name = format!("{instance_id}.exe");
        validate_safe_windows_filename(&staged_name, "stagedExecutable")?;
        let staged_path = stage_dir.join(&staged_name);

        let mut src_opts = OpenOptions::new();
        src_opts.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            const FILE_SHARE_READ: u32 = 0x0000_0001;
            src_opts.share_mode(FILE_SHARE_READ);
        }
        let src_file = src_opts.open(&exe_canon).map_err(|e| ManifestError::Io {
            path: exe_canon.display().to_string(),
            reason: e.to_string(),
        })?;

        let mut dst_opts = OpenOptions::new();
        dst_opts.write(true).create_new(true);
        let mut dst_file = dst_opts.open(&staged_path).map_err(|e| ManifestError::Io {
            path: staged_path.display().to_string(),
            reason: e.to_string(),
        })?;

        let mut reader = BufReader::with_capacity(64 * 1024, src_file);
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => {
                    drop(dst_file);
                    let _ = std::fs::remove_file(&staged_path);
                    return Err(ManifestError::Io {
                        path: exe_canon.display().to_string(),
                        reason: e.to_string(),
                    });
                }
            };
            hasher.update(&buf[..n]);
            if let Err(e) = dst_file.write_all(&buf[..n]) {
                drop(dst_file);
                let _ = std::fs::remove_file(&staged_path);
                return Err(ManifestError::Io {
                    path: staged_path.display().to_string(),
                    reason: e.to_string(),
                });
            }
        }
        if let Err(e) = dst_file.sync_all() {
            drop(dst_file);
            let _ = std::fs::remove_file(&staged_path);
            return Err(ManifestError::Io {
                path: staged_path.display().to_string(),
                reason: e.to_string(),
            });
        }
        drop(dst_file);

        let actual = hex::encode(hasher.finalize());
        let expected = self.sha256.to_ascii_lowercase();
        if actual != expected {
            let _ = std::fs::remove_file(&staged_path);
            return Err(ManifestError::HashMismatch {
                path: exe_canon.display().to_string(),
                expected,
                actual,
            });
        }
        if let Err(e) = platform_win::set_staged_executable_acl(&staged_path) {
            let _ = std::fs::remove_file(&staged_path);
            return Err(ManifestError::Io {
                path: staged_path.display().to_string(),
                reason: e.to_string(),
            });
        }
        Ok(staged_path)
    }
}

/// Streaming SHA-256 (64KB buffer) to avoid loading large binaries into memory.
pub fn sha256_file(path: &Path) -> Result<String, ManifestError> {
    let file = File::open(path).map_err(|e| ManifestError::Io {
        path: path.display().to_string(),
        reason: e.to_string(),
    })?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf).map_err(|e| ManifestError::Io {
            path: path.display().to_string(),
            reason: e.to_string(),
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MetricItem {
    pub label: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerRegisterRequest {
    pub worker_id: String,
    pub game_code: String,
    pub display_name: String,
    pub app_id: u32,
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub identity: String,
    pub pid: u32,
    pub protocol_version: String,
    #[serde(default)]
    pub readonly_probe: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AssignedAccountInfo {
    pub steam_id: String,
    pub profile: String,
    pub account: String,
    pub proxy_exit_ip: String,
    pub proxy_label: String,
    pub local_proxy_port: u16,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WorkerRegisterResponse {
    pub ok: bool,
    pub worker_id: String,
    pub heartbeat_interval_ms: u64,
    pub lease_ttl_ms: u64,
    pub assigned_accounts: Vec<AssignedAccountInfo>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerAccountReport {
    pub steam_id: String,
    pub status: String,
    pub stage_summary: String,
    pub detail_summary: String,
    pub cycle_count: u64,
    pub active_app_ids: Vec<u32>,
    #[serde(default)]
    pub extra_metrics: Vec<MetricItem>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gold: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monsters: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boxes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eggs: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exported_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tamer_level: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_number: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub difficulty: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cm_connected: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerHeartbeatRequest {
    pub worker_id: String,
    pub pid: u32,
    pub accounts: Vec<WorkerAccountReport>,
}

/// Bounded diagnostic error category reported by workers on lightweight liveness pings.
/// Uses closed variants rather than free-form strings so Core logs and read-only views
/// can never leak credentials, tokens, SteamIDs, or arbitrary untrusted text.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkerIpcErrorKind {
    None,
    Timeout,
    Connect,
    Http4xx,
    Http5xx,
    Parse,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerPingRequest {
    pub worker_id: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ping_rtt_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_ping_failures: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ping_error_kind: Option<WorkerIpcErrorKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_telemetry_lock_wait_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_telemetry_rtt_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_telemetry_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_telemetry_failures: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_telemetry_error_kind: Option<WorkerIpcErrorKind>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerPingResponse {
    pub ok: bool,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PresenceLeaseRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub app_id: u32,
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub identity: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PresenceLeaseResponse {
    pub ok: bool,
    pub steam_id: String,
    pub session_generation: String,
    pub active_app_ids: Vec<u32>,
    pub shared_cm_reused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TicketLeaseRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub app_id: u32,
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub identity: String,
    #[serde(default)]
    pub ensure_free_license: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TicketLeaseResponse {
    pub ok: bool,
    pub steam_id: String,
    pub app_id: u32,
    pub identity: String,
    pub lease: String,
    pub active_app_ids: Vec<u32>,
    pub ticket_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReleaseTicketRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub lease: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReleaseClientRequest {
    pub worker_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseClientResponse {
    pub ok: bool,
    pub worker_id: String,
    pub affected_accounts: usize,
    pub released_tickets: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MarketEnqueueRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub app_id: u32,
    pub asset_id: String,
    pub market_hash_name: String,
    pub target_price_minor: u64,
    pub currency: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketEnqueueResponse {
    pub ok: bool,
    pub deduplicated: bool,
    pub key: String,
    pub state: String,
    pub queue_depth: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GateReport429Request {
    pub worker_id: String,
    pub steam_id: String,
    pub retry_after_secs: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TbhReadonlyProbeRequest {
    pub worker_id: String,
    pub steam_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TbhReadonlyProbeResponse {
    pub ok: bool,
    pub steam_id: String,
    pub sub_proof_ok: bool,
    pub sub_mask: Option<i64>,
    pub inventory_ok: bool,
    pub inventory_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SteamInventoryRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub app_id: u32,
    #[serde(default)]
    pub context_id: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamInventoryResponse {
    pub ok: bool,
    pub steam_id: String,
    pub app_id: u32,
    pub context_id: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub item_json: String,
    #[serde(default)]
    pub removed_item_ids: Vec<String>,
    pub inventory_bytes: u64,
    pub observed_at_ms: i64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PriceSnapshotRequest {
    pub worker_id: String,
    pub app_id: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StrategyOverrides {
    #[serde(default)]
    pub strategy_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_push_stages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_mastery: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_open_boxes: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_disassemble_low_value: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_export_market: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_farm_eggs: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egg_low_value_free_hatch: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_list_high_tier_assets: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gold_reserve_floor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mastery_purchases_per_cycle: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_push_stall_cycles: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_target_difficulty: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_price_anchor_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_equipment: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_bread: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_catalysts: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_monsters: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_legendary_eggs: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egg_export_min_price_minor: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_market_price_minor: Option<i64>,
}

impl StrategyOverrides {
    /// Deterministic non-zero hash version over all strategy fields (excluding `strategy_version`).
    pub fn compute_version(&self) -> u64 {
        fn feed_opt_bool(h: &mut Sha256, tag: &[u8], val: Option<bool>) {
            h.update(tag);
            match val {
                None => h.update([0u8]),
                Some(false) => h.update([1u8, 0u8]),
                Some(true) => h.update([1u8, 1u8]),
            }
        }
        fn feed_opt_u64(h: &mut Sha256, tag: &[u8], val: Option<u64>) {
            h.update(tag);
            match val {
                None => h.update([0u8]),
                Some(n) => {
                    h.update([1u8]);
                    h.update(n.to_be_bytes());
                }
            }
        }
        fn feed_opt_i64(h: &mut Sha256, tag: &[u8], val: Option<i64>) {
            h.update(tag);
            match val {
                None => h.update([0u8]),
                Some(n) => {
                    h.update([1u8]);
                    h.update(n.to_be_bytes());
                }
            }
        }
        fn feed_opt_str(h: &mut Sha256, tag: &[u8], val: Option<&str>) {
            h.update(tag);
            match val {
                None => h.update([0u8]),
                Some(s) => {
                    h.update([1u8]);
                    h.update((s.len() as u64).to_be_bytes());
                    h.update(s.as_bytes());
                }
            }
        }

        let mut h = Sha256::new();
        h.update(b"steamhub-strategy-overrides-v1:");
        feed_opt_bool(&mut h, b"ap", self.auto_push_stages);
        feed_opt_bool(&mut h, b"am", self.auto_mastery);
        feed_opt_bool(&mut h, b"ab", self.auto_open_boxes);
        feed_opt_bool(&mut h, b"ad", self.auto_disassemble_low_value);
        feed_opt_bool(&mut h, b"ae", self.auto_export_market);
        feed_opt_bool(&mut h, b"af", self.auto_farm_eggs);
        feed_opt_bool(&mut h, b"ef", self.egg_low_value_free_hatch);
        feed_opt_bool(&mut h, b"al", self.allow_list_high_tier_assets);
        feed_opt_u64(&mut h, b"gr", self.gold_reserve_floor);
        feed_opt_u64(
            &mut h,
            b"mm",
            self.max_mastery_purchases_per_cycle.map(u64::from),
        );
        feed_opt_u64(&mut h, b"ms", self.max_push_stall_cycles.map(u64::from));
        feed_opt_str(&mut h, b"pd", self.push_target_difficulty.as_deref());
        feed_opt_str(&mut h, b"ak", self.market_price_anchor_key.as_deref());
        feed_opt_bool(&mut h, b"ee", self.export_equipment);
        feed_opt_bool(&mut h, b"eb", self.export_bread);
        feed_opt_bool(&mut h, b"ec", self.export_catalysts);
        feed_opt_bool(&mut h, b"em", self.export_monsters);
        feed_opt_bool(&mut h, b"el", self.export_legendary_eggs);
        feed_opt_i64(&mut h, b"eg", self.egg_export_min_price_minor);
        feed_opt_i64(&mut h, b"mp", self.min_market_price_minor);
        let digest = h.finalize();
        let v = u64::from_be_bytes([
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        ]);
        if v == 0 {
            1
        } else {
            v
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PriceSnapshotResponse {
    #[serde(default)]
    pub app_id: u32,
    pub currency_code: u32,
    pub updated_at_ms: u64,
    pub export_threshold_minor: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_anchor_item: Option<String>,
    #[serde(default)]
    pub prices: BTreeMap<String, i64>,
    #[serde(default)]
    pub thin_market_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_price_catalog_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_overrides: Option<StrategyOverrides>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyLeaseRequest {
    pub worker_id: String,
    pub steam_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyLeaseResponse {
    pub steam_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_proxy_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_password: Option<String>,
    pub proxy_label: String,
    pub exit_ip: String,
    pub healthy: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyReportTransportErrorRequest {
    pub worker_id: String,
    pub steam_id: String,
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_ip: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyReportTransportErrorResponse {
    pub ok: bool,
    pub steam_id: String,
    pub accepted: bool,
    pub scheduled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSummaryView {
    pub worker_id: String,
    pub game_code: String,
    pub display_name: String,
    pub app_id: u32,
    pub identity: String,
    pub readonly_probe: bool,
    pub pid: u32,
    pub alive: bool,
    pub last_heartbeat_ms: i64,
    pub assigned_count: usize,
    pub running_count: usize,
    pub error_count: usize,
    pub accounts: BTreeMap<String, WorkerAccountReport>,
}

/// Stateless RPC request forwarded from `worker-dko` -> `steam-core` -> sandboxed official Godot 4.6.2
/// `Sim.step()` engine (`dko_sim_service.gd`) for 100% bit-exact combat simulation (`h`/`hp`/`hf`/`t`/`in`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DkoSimStepRequest {
    pub worker_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_json: Option<String>,
    pub state: serde_json::Value,
    pub seeds: BTreeMap<String, u32>,
    pub now: i64,
    pub seq: u64,
    pub max_ticks: u64,
    #[serde(default)]
    pub packets: Vec<serde_json::Value>,
    #[serde(default)]
    pub intents: Vec<serde_json::Value>,
}

/// Bit-exact segment & next state returned by the official Godot 4.6.2 `Sim.step()` engine.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DkoSimStepResponse {
    pub ok: bool,
    pub from: u64,
    pub to: u64,
    #[serde(default)]
    pub pk: Vec<i64>,
    #[serde(default)]
    pub inputs: Vec<serde_json::Value>,
    pub t: serde_json::Value,
    pub h: String,
    pub hp: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hf: Option<String>,
    #[serde(default)]
    pub boss_down: bool,
    #[serde(default)]
    pub stalled_missing_seed: bool,
    pub state: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_json: Option<String>,
}

/// Explicit operator-initiated DKO in-game Trading House action (zero autonomous listing).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DkoTradeAction {
    Price,
    View,
    List,
    Cancel,
    Collect,
    PackMat,
}

impl DkoTradeAction {
    pub fn is_write(self) -> bool {
        matches!(self, Self::List | Self::Cancel | Self::Collect | Self::PackMat)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DkoTradeOrderStatus {
    Pending,
    InProgress,
    Done,
    Rejected,
    BlockedUnknown,
    Cancelled,
}

impl DkoTradeOrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Done | Self::Rejected | Self::BlockedUnknown | Self::Cancelled
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DkoTradeOrder {
    pub order_id: String,
    pub steam_id: String,
    pub action: DkoTradeAction,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub status: DkoTradeOrderStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hist_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dur: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listing_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<i64>,
    #[serde(default)]
    pub allow_suspect_price: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DkoTradePollRequest {
    pub worker_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steam_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_items: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DkoTradePollResponse {
    pub ok: bool,
    #[serde(default)]
    pub orders: Vec<DkoTradeOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DkoTradeReportRequest {
    pub worker_id: String,
    pub order_id: String,
    pub status: DkoTradeOrderStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DkoTradeReportResponse {
    pub ok: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_rejects_traversal_ads_dos_devices_and_stages_verified_copy() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(".private/tmp/manifest_sec_test");
        let _ = std::fs::remove_dir_all(&root);
        let plugin_dir = root.join("plugins").join("a4");
        let stage_dir = root.join("staged");
        std::fs::create_dir_all(&plugin_dir).unwrap();
        let bin = plugin_dir.join("worker-test.exe");
        std::fs::write(&bin, b"hello-verified-worker").unwrap();
        let good_hash = sha256_file(&bin).unwrap();

        let base = WorkerManifest {
            game_code: "a4".into(),
            display_name: "Game A4".into(),
            app_id: 9001234,
            ticket_identity: "a4-srv".into(),
            market_app_id: Some(9001234),
            market_context_id: Some(2),
            executable: "worker-test.exe".into(),
            sha256: good_hash.clone(),
            readonly_probe: false,
            protocol_version: PROTOCOL_VERSION.into(),
            bos_runtime: None,
            dko_runtime: None,
        };

        for bad_exe in [
            "../evil.exe",
            "C:evil.exe",
            "worker.exe:stream",
            "CON.exe",
            "nul",
            "worker.exe.",
            "worker.exe ",
        ] {
            let m = WorkerManifest {
                executable: bad_exe.into(),
                ..base.clone()
            };
            assert!(
                m.validate_fields().is_err(),
                "expected validate_fields to reject '{bad_exe}'"
            );
        }

        // Readonly probe declaring marketAppId must be rejected
        let bad_ro = WorkerManifest {
            readonly_probe: true,
            market_app_id: Some(9001234),
            ..base.clone()
        };
        assert!(bad_ro.validate_fields().is_err());

        // Hash mismatch rejected
        let bad_hash = WorkerManifest {
            sha256: "0".repeat(64),
            ..base.clone()
        };
        assert!(matches!(
            bad_hash.verify_binary_in_root(&root.join("plugins"), &plugin_dir),
            Err(ManifestError::HashMismatch { .. })
        ));

        // Verify-and-stage creates immutable copy matching exact verified bytes
        let staged = base
            .verify_and_stage_binary(&root.join("plugins"), &plugin_dir, &stage_dir, "worker-a4-g1")
            .unwrap();
        assert_eq!(std::fs::read(&staged).unwrap(), b"hello-verified-worker");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn ipc_v1_extensions_preserve_backward_compat_and_roundtrip() {
        // Legacy WorkerAccountReport payload without optional telemetry fields must deserialize.
        let legacy_json = r#"{
            "steamId": "76561198000000001",
            "status": "running",
            "stageSummary": "abyss 第 41 关",
            "detailSummary": "ok",
            "cycleCount": 3,
            "activeAppIds": [5045040]
        }"#;
        let report: WorkerAccountReport = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(report.steam_id, "76561198000000001");
        assert_eq!(report.gold, None);
        assert_eq!(report.cm_connected, None);

        // None optional fields must be omitted on serialization.
        let serialized = serde_json::to_string(&report).unwrap();
        assert!(!serialized.contains("\"gold\""));
        assert!(!serialized.contains("\"blockedReason\""));
        assert!(!serialized.contains("\"cmConnected\""));

        let mut prices = BTreeMap::new();
        prices.insert("Common Box".into(), 12);
        let snap = PriceSnapshotResponse {
            app_id: APP_ID_A3,
            currency_code: 23,
            updated_at_ms: 1_700_000_000_000,
            export_threshold_minor: 9,
            dynamic_anchor_item: Some("Anchor Pet".into()),
            prices,
            thin_market_keys: vec!["Rare Egg".into()],
            raw_price_catalog_json: None,
            strategy_overrides: None,
        };
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(!snap_json.contains("rawPriceCatalogJson"));
        let snap_back: PriceSnapshotResponse = serde_json::from_str(&snap_json).unwrap();
        assert_eq!(snap, snap_back);

        let lease = ProxyLeaseResponse {
            steam_id: "76561198000000001".into(),
            local_proxy_port: Some(49101),
            proxy_username: None,
            proxy_password: None,
            proxy_label: "HK-01".into(),
            exit_ip: "198.51.100.11".into(),
            healthy: true,
        };
        let lease_back: ProxyLeaseResponse =
            serde_json::from_str(&serde_json::to_string(&lease).unwrap()).unwrap();
        assert_eq!(lease, lease_back);

        // Legacy StrategyOverrides payload (only old export toggles) deserializes cleanly.
        let legacy_ov_json = r#"{
            "exportEquipment": false,
            "exportMonsters": true,
            "eggExportMinPriceMinor": 5,
            "minMarketPriceMinor": 8
        }"#;
        let legacy_ov: StrategyOverrides = serde_json::from_str(legacy_ov_json).unwrap();
        assert_eq!(legacy_ov.strategy_version, 0);
        assert_eq!(legacy_ov.auto_export_market, None);
        assert_eq!(legacy_ov.export_equipment, Some(false));
        assert_eq!(legacy_ov.min_market_price_minor, Some(8));
        assert_eq!(legacy_ov.egg_export_min_price_minor, Some(5));

        // Deterministic strategy_version changes when any strategy field changes.
        let mut full_ov = StrategyOverrides {
            auto_push_stages: Some(true),
            auto_mastery: Some(false),
            auto_open_boxes: Some(true),
            auto_disassemble_low_value: Some(false),
            auto_export_market: Some(true),
            auto_farm_eggs: Some(true),
            egg_low_value_free_hatch: Some(true),
            allow_list_high_tier_assets: Some(false),
            gold_reserve_floor: Some(12_000),
            max_mastery_purchases_per_cycle: Some(4),
            max_push_stall_cycles: Some(5),
            push_target_difficulty: Some("abyss".into()),
            market_price_anchor_key: Some("bread:EXP-BREAD-KING".into()),
            export_equipment: Some(false),
            export_bread: Some(true),
            export_catalysts: Some(false),
            export_monsters: Some(true),
            export_legendary_eggs: Some(false),
            egg_export_min_price_minor: Some(6),
            min_market_price_minor: Some(9),
            strategy_version: 0,
        };
        let v1 = full_ov.compute_version();
        assert_ne!(v1, 0);
        assert_eq!(v1, full_ov.compute_version());
        full_ov.strategy_version = v1;
        let roundtrip: StrategyOverrides =
            serde_json::from_str(&serde_json::to_string(&full_ov).unwrap()).unwrap();
        assert_eq!(roundtrip, full_ov);

        let mut modified = full_ov.clone();
        modified.min_market_price_minor = Some(10);
        assert_ne!(modified.compute_version(), v1);
    }

    #[test]
    fn worker_ping_request_and_response_serde_strict_and_bounded() {
        let minimal = WorkerPingRequest {
            worker_id: "worker-a3-g1".into(),
            pid: 4242,
            seq: None,
            last_ping_rtt_ms: None,
            consecutive_ping_failures: None,
            last_ping_error_kind: None,
            last_telemetry_lock_wait_ms: None,
            last_telemetry_rtt_ms: None,
            last_telemetry_status: None,
            consecutive_telemetry_failures: None,
            last_telemetry_error_kind: None,
        };
        let min_json = serde_json::to_string(&minimal).unwrap();
        assert_eq!(min_json, r#"{"workerId":"worker-a3-g1","pid":4242}"#);
        let parsed_min: WorkerPingRequest = serde_json::from_str(&min_json).unwrap();
        assert_eq!(parsed_min, minimal);

        let full = WorkerPingRequest {
            worker_id: "worker-a3-g2".into(),
            pid: 9999,
            seq: Some(17),
            last_ping_rtt_ms: Some(3),
            consecutive_ping_failures: Some(1),
            last_ping_error_kind: Some(WorkerIpcErrorKind::Timeout),
            last_telemetry_lock_wait_ms: Some(45),
            last_telemetry_rtt_ms: Some(120),
            last_telemetry_status: Some(503),
            consecutive_telemetry_failures: Some(2),
            last_telemetry_error_kind: Some(WorkerIpcErrorKind::Http5xx),
        };
        let full_json = serde_json::to_string(&full).unwrap();
        let parsed_full: WorkerPingRequest = serde_json::from_str(&full_json).unwrap();
        assert_eq!(parsed_full, full);

        // Unknown fields must be rejected (deny_unknown_fields)
        let bad_unknown = r#"{"workerId":"w1","pid":1,"rawSecret":"eyJhbGciOi..."}"#;
        assert!(serde_json::from_str::<WorkerPingRequest>(bad_unknown).is_err());

        // Arbitrary untrusted error string must be rejected by closed enum
        let bad_enum = r#"{"workerId":"w1","pid":1,"lastPingErrorKind":"http://user:pass@host"}"#;
        assert!(serde_json::from_str::<WorkerPingRequest>(bad_enum).is_err());

        let resp = WorkerPingResponse {
            ok: true,
            now_ms: 1_700_000_000_123,
        };
        let resp_json = serde_json::to_string(&resp).unwrap();
        let parsed_resp: WorkerPingResponse = serde_json::from_str(&resp_json).unwrap();
        assert_eq!(parsed_resp, resp);
    }

    #[test]
    fn manifest_and_ipc_requests_accept_null_empty_or_omitted_ticket_identity_and_reject_invalid() {
        let valid_sha = "a".repeat(64);
        for id_field in [
            r#""ticketIdentity": null,"#,
            r#""ticketIdentity": "","#,
            "",
        ] {
            let raw = format!(
                r#"{{
                    "gameCode": "bos",
                    "displayName": "Example Game IDLE",
                    "appId": 5367810,
                    {id_field}
                    "marketAppId": null,
                    "marketContextId": null,
                    "executable": "worker-bos.exe",
                    "sha256": "{valid_sha}",
                    "readonlyProbe": true,
                    "protocolVersion": "hub-ipc-v1"
                }}"#
            );
            let m: WorkerManifest = serde_json::from_str(&raw).expect("manifest json parses");
            assert_eq!(m.ticket_identity, "");
            m.validate_fields()
                .expect("empty/null/omitted ticketIdentity must validate");
        }

        // Whitespace, slashes, control chars, and >64 chars must still be rejected.
        for bad_id in [" ", "bad id", "bad/id", "a\nb", &"x".repeat(65)] {
            let m = WorkerManifest {
                game_code: "bos".into(),
                display_name: "BoS".into(),
                app_id: 5_367_810,
                ticket_identity: bad_id.into(),
                market_app_id: None,
                market_context_id: None,
                executable: "worker-bos.exe".into(),
                sha256: valid_sha.clone(),
                readonly_probe: true,
                protocol_version: PROTOCOL_VERSION.into(),
                bos_runtime: None,
                dko_runtime: None,
            };
            assert!(
                m.validate_fields().is_err(),
                "expected invalid ticketIdentity '{bad_id}' to fail validation"
            );
        }

        // IPC register / presence / ticket requests accept null, empty, or omitted identity.
        let reg: WorkerRegisterRequest = serde_json::from_str(
            r#"{"workerId":"worker-bos-g1","gameCode":"bos","displayName":"BoS","appId":5367810,"identity":null,"pid":100,"protocolVersion":"hub-ipc-v1","readonlyProbe":true}"#,
        )
        .unwrap();
        assert_eq!(reg.identity, "");

        let pres: PresenceLeaseRequest = serde_json::from_str(
            r#"{"workerId":"worker-bos-g1","steamId":"76561198000000001","appId":5367810,"identity":""}"#,
        )
        .unwrap();
        assert_eq!(pres.identity, "");

        let tkt: TicketLeaseRequest = serde_json::from_str(
            r#"{"workerId":"worker-bos-g1","steamId":"76561198000000001","appId":5367810}"#,
        )
        .unwrap();
        assert_eq!(tkt.identity, "");
    }

    #[test]
    fn bos_runtime_manifest_validation_enforces_app_id_and_bounds() {
        let valid_sha = "b".repeat(64);
        let ok: WorkerManifest = serde_json::from_str(&format!(
            r#"{{
                "gameCode":"bos","displayName":"BoS","appId":5367810,"ticketIdentity":"",
                "marketAppId":5367810,"marketContextId":2,"executable":"worker-bos.exe",
                "sha256":"{valid_sha}","readonlyProbe":false,"protocolVersion":"hub-ipc-v1",
                "bosRuntime":{{"allowRegister":true,"enableLiveExport":false,"minExportValueMinor":50,"marketCurrency":23}}
            }}"#
        ))
        .unwrap();
        ok.validate_fields().expect("valid bosRuntime must pass");

        let wrong_app = WorkerManifest {
            app_id: APP_ID_A3,
            ..ok.clone()
        };
        assert!(wrong_app.validate_fields().is_err());

        let readonly_bos = WorkerManifest {
            readonly_probe: true,
            market_app_id: None,
            market_context_id: None,
            ..ok.clone()
        };
        assert!(readonly_bos.validate_fields().is_err());

        let bad_min = WorkerManifest {
            bos_runtime: Some(BosRuntimeManifestConfig {
                min_export_value_minor: Some(-1),
                ..Default::default()
            }),
            ..ok.clone()
        };
        assert!(bad_min.validate_fields().is_err());

        let bad_cur = WorkerManifest {
            bos_runtime: Some(BosRuntimeManifestConfig {
                market_currency: Some(0),
                ..Default::default()
            }),
            ..ok
        };
        assert!(bad_cur.validate_fields().is_err());
    }

    #[test]
    fn dko_runtime_manifest_validation_enforces_app_id_and_bounds() {
        let valid_sha = "c".repeat(64);
        let ok: WorkerManifest = serde_json::from_str(&format!(
            r#"{{
                "gameCode":"dko","displayName":"Dungekon Online","appId":5639130,"ticketIdentity":"dungekon",
                "marketAppId":5639130,"marketContextId":2,"executable":"worker-dko.exe",
                "sha256":"{valid_sha}","readonlyProbe":false,"protocolVersion":"hub-ipc-v1",
                "dkoRuntime":{{"allowCharCreate":true,"defaultClass":"warrior","enableLiveExport":false,"minExportValueMinor":10,"marketCurrency":1}}
            }}"#
        ))
        .unwrap();
        ok.validate_fields().expect("valid dkoRuntime must pass");
        assert!(is_supported_live_market_app_id(APP_ID_DKO));

        let wrong_app = WorkerManifest {
            app_id: APP_ID_BOS,
            ..ok.clone()
        };
        assert!(wrong_app.validate_fields().is_err());

        let readonly_dko = WorkerManifest {
            readonly_probe: true,
            market_app_id: None,
            market_context_id: None,
            ..ok.clone()
        };
        assert!(readonly_dko.validate_fields().is_err());

        let bad_cls = WorkerManifest {
            dko_runtime: Some(DkoRuntimeManifestConfig {
                default_class: Some("BAD CLASS!".into()),
                ..Default::default()
            }),
            ..ok
        };
        assert!(bad_cls.validate_fields().is_err());
    }
}
