//! Async HTTPS JSON REST backend for `Dungekon Online` (Steam AppID `5639130`).
//!
//! Security & Safety Invariants:
//! - Live mode (`allow_loopback == false`) FAILS CLOSED unless:
//!   1. `server_base_url` passes `dko_protocol::validate_server_url(..., false)` (HTTPS + official allowlisted host), AND
//!   2. a per-account `LocalProxyEndpoint` is provided (zero fallback to host direct IP).
//! - Write routes (`/auth/terms`, `/char/create`, `/char/select`, `/char/leave`, `/sync`, `/act`)
//!   FAIL CLOSED unless `allow_gameplay_writes == true`.
//! - Steam export & Trading House mutation ops (`auction_upload`, `auction_withdraw`, `th_*`)
//!   additionally require `allow_export_ops == true`.
//! - Real-money IAP & dev ops (`shop_buy`, `shop_txn`, `shop_done`, `dev`) are unconditionally
//!   rejected with `DkoBackendError::ForbiddenOp`.
//! - Every `/act` and `/op` write MUST carry a non-empty idempotency `rid` before touching the wire.
//! - Any timeout, disconnect, EOF, malformed body, or 5xx AFTER `/act` or `/op` dispatch returns
//!   `ActOutcome::BlockedUnknown` / `OpOutcome::BlockedUnknown` with ZERO silent resend inside
//!   `dko-backend`; callers MUST reconcile via `POST /resync` before taking further action.

pub mod client;
pub mod types;

#[cfg(test)]
mod tests;

pub use client::DkoBackendClient;
pub use dko_protocol::wire::{
    AuthSessionRequest, AuthSessionResponse, CharCreateRequest, CharSelectRequest, GrantKind,
    PacketGrant, RejectedInfo, Segment, SelectResponse, StandingWire, SyncAckBody, SyncAckEntry,
    SyncRequest, TermsAcceptRequest, TermsAcceptResponse,
};
pub use types::{
    ActOutcome, CharListResponse, OpCategory, OpOutcome, OpResponse, RowsResponse,
    TradePriceResponse, TradeResponse,
};

use dko_protocol::constants::{DEFAULT_BUILD, DEFAULT_CLIENT_HASH, DEFAULT_SERVER_URL};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;
use url::Url;

pub const MIN_REQUEST_TIMEOUT_MS: u64 = 100;
pub const MAX_REQUEST_TIMEOUT_MS: u64 = 120_000;
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_OP_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_USER_AGENT: &str = "GodotEngine/4.6.2 (Windows)";

#[derive(Debug, Error)]
pub enum DkoBackendError {
    #[error("live DKO backend requires a per-account LocalProxyEndpoint (fail-closed)")]
    ProxyRequired,
    #[error("gameplay write operations are disabled in DkoBackendConfig (fail-closed)")]
    GameplayWritesDisabled,
    #[error("export/market write operations are disabled in DkoBackendConfig (fail-closed)")]
    ExportOpsDisabled,
    #[error("in-game Trading House write operations are disabled in DkoBackendConfig (fail-closed)")]
    TradeHouseOpsDisabled,
    #[error("character deletion is disabled in DkoBackendConfig (fail-closed)")]
    CharDeleteDisabled,
    #[error("operation '{op}' is forbidden by SteamHub safety policy")]
    ForbiddenOp { op: String },
    #[error("invalid backend configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("write endpoint requires non-empty idempotency rid (fail-closed)")]
    EmptyRid,
    #[error("DKO session is not authenticated (missing bearer token)")]
    NotAuthenticated,
    #[error("DKO login queue: pos={pos}, eta={eta_s}s, retry={retry_s}s")]
    Queue { pos: i64, eta_s: i64, retry_s: i64 },
    #[error("DKO rate limited (http 429, retry_after={retry_after_s}s): {detail}")]
    RateLimited { retry_after_s: u64, detail: String },
    #[error("DKO server overloaded (http {status}): {detail}")]
    ServerOverloaded {
        status: u16,
        retry_after_s: Option<u64>,
        detail: String,
    },
    #[error("DKO session expired (http 401): {detail}")]
    SessionExpired { detail: String },
    #[error("DKO session replaced by another login (http 401)")]
    SessionReplaced,
    #[error("DKO account banned (permanent={permanent}, remaining={remaining_s}s, case={case_id})")]
    Banned {
        permanent: bool,
        remaining_s: i64,
        case_id: String,
    },
    #[error("DKO client outdated (build/hash mismatch): {detail}")]
    ClientOutdated { detail: String },
    #[error("DKO terms acceptance required: {detail}")]
    TermsRequired { detail: String },
    #[error("DKO no character selected (http 409 no_char)")]
    NoChar,
    #[error("DKO server rejected {endpoint} (http {status}, code='{code}'): {detail}")]
    ServerRejected {
        endpoint: &'static str,
        status: u16,
        code: String,
        detail: String,
    },
    #[error("DKO transport error on {endpoint}: {detail}")]
    Transport {
        endpoint: &'static str,
        detail: String,
    },
    #[error("DKO decode error on {endpoint} (http {status}): {detail}")]
    Decode {
        endpoint: &'static str,
        status: u16,
        detail: String,
    },
}

impl DkoBackendError {
    /// True for transient server/network conditions where smooth backoff + retry preserves availability.
    pub fn is_retryable_transient(&self) -> bool {
        matches!(
            self,
            Self::Queue { .. }
                | Self::RateLimited { .. }
                | Self::ServerOverloaded { .. }
                | Self::Transport { .. }
        )
    }

    /// True when the caller should request a fresh Steam WebAPI ticket and re-run `POST /auth/session`.
    pub fn requires_reauth(&self) -> bool {
        matches!(self, Self::SessionExpired { .. } | Self::NotAuthenticated)
    }

    /// True when the account/plugin MUST stop without blind retry.
    pub fn is_hard_stop(&self) -> bool {
        matches!(
            self,
            Self::Banned { .. } | Self::ClientOutdated { .. } | Self::SessionReplaced
        )
    }

    /// Recommended backoff delay in seconds when the server provided a hint.
    pub fn retry_delay_secs(&self) -> Option<u64> {
        match self {
            Self::Queue { retry_s, .. } => Some((*retry_s).clamp(2, 30) as u64),
            Self::RateLimited { retry_after_s, .. } => Some((*retry_after_s).clamp(1, 120)),
            Self::ServerOverloaded { retry_after_s, .. } => {
                Some(retry_after_s.unwrap_or(5).clamp(1, 120))
            }
            _ => None,
        }
    }
}

pub type Result<T> = std::result::Result<T, DkoBackendError>;

/// Per-account proxy endpoint (supports `http://`, `socks5://`, `socks5h://`).
/// Password is redacted in `Debug` and zeroized on `Drop`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalProxyEndpoint {
    #[serde(default = "default_proxy_scheme")]
    pub scheme: String,
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
}

fn default_proxy_scheme() -> String {
    "http".to_string()
}

impl Drop for LocalProxyEndpoint {
    fn drop(&mut self) {
        if let Some(pw) = self.password.as_mut() {
            // Wipe backing bytes before clearing length so credentials do not linger in heap.
            unsafe {
                pw.as_bytes_mut().fill(0);
            }
            pw.clear();
        }
    }
}

impl std::fmt::Debug for LocalProxyEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalProxyEndpoint")
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("has_password", &self.password.is_some())
            .finish()
    }
}

impl LocalProxyEndpoint {
    pub fn loopback(port: u16, username: Option<String>, password: Option<String>) -> Self {
        Self {
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            username,
            password,
        }
    }

    pub fn from_uri(uri: &str, username: Option<String>, password: Option<String>) -> Result<Self> {
        let parsed = Url::parse(uri.trim()).map_err(|e| {
            DkoBackendError::InvalidConfig(format!("invalid proxy uri: {e}"))
        })?;
        let scheme = parsed.scheme().to_ascii_lowercase();
        if !matches!(scheme.as_str(), "http" | "socks5" | "socks5h") {
            return Err(DkoBackendError::InvalidConfig(format!(
                "LocalProxyEndpoint requires http/socks5/socks5h scheme, got '{scheme}'"
            )));
        }
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| DkoBackendError::InvalidConfig("proxy uri missing host".into()))?
            .to_string();
        let port = parsed
            .port()
            .filter(|&p| p > 0)
            .ok_or_else(|| DkoBackendError::InvalidConfig("proxy uri missing port".into()))?;
        let final_user = username.or_else(|| {
            let u = parsed.username();
            if u.is_empty() {
                None
            } else {
                Some(u.to_string())
            }
        });
        let final_pass = password.or_else(|| parsed.password().map(str::to_string));
        Ok(Self {
            scheme,
            host,
            port,
            username: final_user,
            password: final_pass,
        })
    }

    pub fn proxy_url(&self) -> String {
        format!("{}://{}:{}", self.scheme, self.host, self.port)
    }
}

/// Explicit, fail-closed configuration for `DkoBackendClient`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DkoBackendConfig {
    pub server_base_url: String,
    pub build: String,
    pub client_hash: String,
    /// Strictly `false` in production; `true` allows loopback `http://` without proxy for offline tests.
    pub allow_loopback: bool,
    /// Explicit opt-in for host-TUN direct routing when `steam-core --allow-host-tun` is enabled
    /// (default `false`: Fail-Closed unless a per-account `LocalProxyEndpoint` is provided).
    #[serde(default)]
    pub allow_host_tun: bool,
    /// Fail-closed gate for gameplay mutations (`/auth/terms`, `/char/*`, `/sync`, `/act`, gameplay `/op`).
    pub allow_gameplay_writes: bool,
    /// Fail-closed gate for Steam auction export write ops (`auction_upload`, `auction_withdraw`).
    pub allow_export_ops: bool,
    /// Independent fail-closed gate for manual in-game Trading House write ops (`th_*`).
    #[serde(default)]
    pub allow_trade_house_ops: bool,
    /// Fail-closed gate for `/char/delete` (`default = false`).
    pub allow_char_delete: bool,
    /// Per-account proxy endpoint (mandatory when `allow_loopback == false`).
    pub proxy: Option<LocalProxyEndpoint>,
    pub request_timeout_ms: u64,
    pub op_timeout_ms: u64,
    pub user_agent: String,
}

impl Default for DkoBackendConfig {
    fn default() -> Self {
        Self {
            server_base_url: DEFAULT_SERVER_URL.to_string(),
            build: DEFAULT_BUILD.to_string(),
            client_hash: DEFAULT_CLIENT_HASH.to_string(),
            allow_loopback: false,
            allow_host_tun: false,
            allow_gameplay_writes: false,
            allow_export_ops: false,
            allow_trade_house_ops: false,
            allow_char_delete: false,
            proxy: None,
            request_timeout_ms: DEFAULT_REQUEST_TIMEOUT_MS,
            op_timeout_ms: DEFAULT_OP_TIMEOUT_MS,
            user_agent: DEFAULT_USER_AGENT.to_string(),
        }
    }
}

impl DkoBackendConfig {
    pub fn request_timeout(&self) -> Duration {
        Duration::from_millis(
            self.request_timeout_ms
                .clamp(MIN_REQUEST_TIMEOUT_MS, MAX_REQUEST_TIMEOUT_MS),
        )
    }

    pub fn op_timeout(&self) -> Duration {
        Duration::from_millis(
            self.op_timeout_ms
                .clamp(MIN_REQUEST_TIMEOUT_MS, MAX_REQUEST_TIMEOUT_MS),
        )
    }

    pub fn validate(&self) -> Result<Url> {
        let url = dko_protocol::validate_server_url(&self.server_base_url, self.allow_loopback)
            .map_err(DkoBackendError::InvalidConfig)?;
        if self.build.trim().is_empty() {
            return Err(DkoBackendError::InvalidConfig(
                "build string must not be empty".into(),
            ));
        }
        if self.client_hash.trim().len() != 64
            || !self
                .client_hash
                .chars()
                .all(|c| c.is_ascii_hexdigit())
        {
            return Err(DkoBackendError::InvalidConfig(
                "client_hash must be a 64-char hex sha256".into(),
            ));
        }
        if let Some(ref p) = self.proxy {
            if !matches!(p.scheme.as_str(), "http" | "socks5" | "socks5h")
                || p.host.trim().is_empty()
                || p.port == 0
            {
                return Err(DkoBackendError::InvalidConfig(
                    "invalid proxy endpoint (scheme/host/port)".into(),
                ));
            }
        } else if !self.allow_loopback && !self.allow_host_tun {
            return Err(DkoBackendError::ProxyRequired);
        }
        Ok(url)
    }
}
