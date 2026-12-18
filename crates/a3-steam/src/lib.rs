use std::collections::HashMap;
use std::ffi::c_void;
use std::future::Future;
use std::os::windows::io::BorrowedHandle;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use a3_proxy::{AccountLocalProxy, LocalProxyBridge, ProxySpec};
use a3_win::job::ChildJobObject;
use a3_win::layout::IsolationBoundary;
use a3_win::lease::{managed_legacy_lease_paths, SidecarLeaseFence};

pub mod cm_router;
mod synthetic_broker;
pub use cm_router::{global_cm_router, CmEndpointRouter};
pub use synthetic_broker::run_synthetic_steam_broker;
use synthetic_broker::FIXTURE_TICKET;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Error)]
pub enum SteamError {
    #[error("invalid steamId")]
    InvalidSteamId,
    #[error("steam broker not available: {0}")]
    BrokerUnavailable(String),
    #[error("steam broker I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("steam broker JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("steam rate limit exceeded (EResult 84)")]
    RateLimitExceeded,
    #[error("steam broker operation failed at stage {stage}: result={result_code}")]
    OperationFailed { stage: String, result_code: i32 },
    #[error("steam broker timed out waiting for response")]
    Timeout,
    #[error("win32 error: {0}")]
    Win(#[from] a3_win::WinError),
    #[error("proxy error: {0}")]
    Proxy(#[from] a3_proxy::ProxyError),
}

pub type Result<T> = std::result::Result<T, SteamError>;

impl SteamError {
    /// True ONLY when `SessionBroker.cs` failed during pre-auth WebSocket connect
    /// before any credentials, refresh tokens, or ticket calls were dispatched.
    pub fn is_pre_auth_connect_failure(&self) -> bool {
        matches!(self, SteamError::OperationFailed { stage, .. } if stage == "connect")
    }

    /// True when Steam explicitly rejected account credentials/entitlements during logon.
    pub fn is_credential_or_account_denial(&self) -> bool {
        matches!(
            self,
            SteamError::OperationFailed { stage, result_code }
                if stage == "logon" && matches!(result_code, 5 | 15 | 63 | 65 | 87)
        )
    }
}

const OFFLINE_BROKER: &str = "Steam sidecar only provides isolated synthetic sessions";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SteamSessionState {
    Unavailable,
    DiagnosticsOnly,
    Disconnected,
    LoopbackDisconnected,
    LoopbackTest,
    LoggedIn,
}

impl SteamSessionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "broker-unavailable",
            Self::DiagnosticsOnly => "broker-diagnostics-only",
            Self::Disconnected => "disconnected",
            Self::LoopbackDisconnected => "loopback-disconnected",
            Self::LoopbackTest => "loopback-test",
            Self::LoggedIn => "logged-in",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteamStatusResult {
    pub steam_id: String,
    pub ok: bool,
    pub connected: bool,
}

/// Per-account Steam device identity and local bridge proxy profile matching
/// `AccountNetworkProfile.cs` in `SteamKitProbe.exe`.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteamAccountNetworkProfile {
    pub steam_id: String,
    pub profile_id: String,
    pub revision: i64,
    pub steam_device_name: String,
    pub machine_seed: String,
    pub mode: String,
    pub proxy: Option<AccountLocalProxy>,
}

impl Drop for SteamAccountNetworkProfile {
    fn drop(&mut self) {
        self.machine_seed.clear();
    }
}

impl std::fmt::Debug for SteamAccountNetworkProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteamAccountNetworkProfile")
            .field("profile_id", &self.profile_id)
            .field("revision", &self.revision)
            .field("steam_device_name", &self.steam_device_name)
            .field("mode", &self.mode)
            .field("has_proxy", &self.proxy.is_some())
            .finish()
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SteamConnectRequest {
    pub steam_id: String,
    pub account: String,
    pub password: Option<String>,
    pub refresh_token: Option<String>,
    pub endpoint: String,
    pub measure_startup: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<SteamAccountNetworkProfile>,
    #[serde(skip)]
    pub proxy_spec: Option<ProxySpec>,
    #[serde(skip)]
    pub ensure_free_license: bool,
}

impl std::fmt::Debug for SteamConnectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteamConnectRequest")
            .field("endpoint", &self.endpoint)
            .field("has_refresh_token", &self.refresh_token.is_some())
            .field("has_network", &self.network.is_some())
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteamConnectResult {
    pub steam_id: String,
    pub ok: bool,
    pub session_generation: Option<String>,
    pub new_credential: bool,
    pub refresh_token: Option<String>,
}

#[derive(Clone)]
pub struct SteamTicketResult {
    pub steam_id: String,
    pub ticket_bytes: Vec<u8>,
    pub lease: String,
}

impl Drop for SteamTicketResult {
    fn drop(&mut self) {
        for b in &mut self.ticket_bytes {
            *b = 0;
        }
    }
}

impl std::fmt::Debug for SteamTicketResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteamTicketResult")
            .field("ticket_len", &self.ticket_bytes.len())
            .finish()
    }
}

#[derive(Clone)]
pub struct SubmitGuardRequest {
    pub steam_id: String,
    pub request_id: String,
    pub guard_id: String,
    pub code: Option<String>,
    pub confirm: bool,
    pub cancel: bool,
}

#[derive(Clone, Default)]
pub struct SteamWebCookies {
    pub session_id: String,
    pub steam_login_secure: String,
    pub cookies_header: String,
    pub session_generation: String,
    pub network_revision: i64,
}

impl Drop for SteamWebCookies {
    fn drop(&mut self) {
        self.session_id.clear();
        self.steam_login_secure.clear();
        self.cookies_header.clear();
    }
}

impl std::fmt::Debug for SteamWebCookies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteamWebCookies")
            .field("has_session_id", &!self.session_id.is_empty())
            .field("has_login_secure", &!self.steam_login_secure.is_empty())
            .field("network_revision", &self.network_revision)
            .finish()
    }
}

/// Validates a Steam web `accessToken` and constructs `SteamWebCookies`.
/// Fails closed if `access_token` is missing, blank, or contains header/cookie delimiters.
pub fn build_web_cookies_from_token(
    steam_id: &str,
    access_token: Option<&str>,
    session_generation: String,
    network_revision: i64,
) -> Result<SteamWebCookies> {
    validate_steam_id(steam_id)?;
    let token = access_token
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            SteamError::BrokerUnavailable("broker returned empty Steam web accessToken".into())
        })?;
    if token.len() > 8192
        || token
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b == b';')
    {
        return Err(SteamError::BrokerUnavailable(
            "broker returned malformed Steam web accessToken".into(),
        ));
    }
    let steam_login_secure = format!("{steam_id}%7C%7C{token}");
    let session_id = Uuid::new_v4().simple().to_string()[..24].to_string();
    let cookies_header = format!("steamLoginSecure={steam_login_secure}; sessionid={session_id}");
    Ok(SteamWebCookies {
        session_id,
        steam_login_secure,
        cookies_header,
        session_generation,
        network_revision,
    })
}

pub trait SteamSessionProvider: Send + Sync {
    fn session_state(&self, steam_id: &str) -> SteamSessionState;
    fn session_generation(&self, _steam_id: &str) -> Option<String> {
        None
    }
    fn validate_route(&self, proxy: &ProxySpec, loopback_test: bool) -> Result<()>;
    fn provisioner_exited(&self) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async { Ok(false) })
    }
    fn begin_process_shutdown(&self) {}
    fn shutdown_provisioner(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn terminate_provisioner(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(SteamError::BrokerUnavailable("no owned Steam sidecar".into())) })
    }
    fn status<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamStatusResult>>;
    fn connect<'a>(&'a self, req: &'a SteamConnectRequest) -> BoxFuture<'a, Result<SteamConnectResult>>;
    fn auth_session_ticket<'a>(
        &'a self,
        steam_id: &'a str,
        lease: &'a str,
    ) -> BoxFuture<'a, Result<SteamTicketResult>>;
    fn release_ticket<'a>(&'a self, steam_id: &'a str, lease: &'a str) -> BoxFuture<'a, Result<()>>;
    fn disconnect<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<()>>;
    fn submit_guard_code<'a>(&'a self, req: &'a SubmitGuardRequest) -> BoxFuture<'a, Result<()>>;
    fn set_game_presence<'a>(&'a self, steam_id: &'a str, playing: bool) -> BoxFuture<'a, Result<()>>;
    fn web_cookies<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamWebCookies>>;
    fn inventory_details<'a>(
        &'a self,
        steam_id: &'a str,
    ) -> BoxFuture<'a, Result<Value>>;
}

fn validate_steam_id(steam_id: &str) -> Result<()> {
    if steam_id.starts_with("7656119")
        && steam_id.len() == 17
        && steam_id.bytes().all(|b| b.is_ascii_digit())
    {
        Ok(())
    } else {
        Err(SteamError::InvalidSteamId)
    }
}

pub fn validate_account_name(account: &str) -> Result<()> {
    if !account.is_empty()
        && account.len() <= 64
        && account
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        Ok(())
    } else {
        Err(SteamError::BrokerUnavailable(
            "invalid Steam account name (expected [a-zA-Z0-9_]{1,64})".into(),
        ))
    }
}

pub fn validate_cm_endpoint(endpoint: &str) -> Result<()> {
    let Some(host_prefix) = endpoint.strip_suffix(".steamserver.net:443") else {
        return Err(SteamError::BrokerUnavailable(
            "invalid Steam CM endpoint (expected cmp|ext<id>-<region>.steamserver.net:443)".into(),
        ));
    };
    let Some(rest) = host_prefix
        .strip_prefix("cmp")
        .or_else(|| host_prefix.strip_prefix("ext"))
    else {
        return Err(SteamError::BrokerUnavailable(
            "invalid Steam CM endpoint prefix".into(),
        ));
    };
    let Some((digits, region)) = rest.split_once('-') else {
        return Err(SteamError::BrokerUnavailable(
            "invalid Steam CM endpoint format".into(),
        ));
    };
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        Ok(())
    } else {
        Err(SteamError::BrokerUnavailable(
            "invalid Steam CM endpoint components".into(),
        ))
    }
}

#[derive(Debug, Default)]
pub struct MockSteamCounters {
    pub connects: usize,
    pub tickets: usize,
    pub releases: usize,
    pub disconnects: usize,
    pub statuses: usize,
}

#[derive(Debug, Default)]
struct MockSteamState {
    connected: HashMap<String, bool>,
    rate_limit_next_ticket: HashMap<String, usize>,
    counters: MockSteamCounters,
}

/// Deterministic in-memory mock implementing `SteamSessionProvider` for fault injection
/// and 50-account synthetic benchmarks without any network dependencies.
#[derive(Debug, Default)]
pub struct MockSteamSessionProvider {
    state: Mutex<MockSteamState>,
}

impl MockSteamSessionProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inject_rate_limit_tickets(&self, steam_id: &str, count: usize) {
        self.state
            .lock()
            .unwrap()
            .rate_limit_next_ticket
            .insert(steam_id.to_string(), count);
    }

    pub fn counters(&self) -> (usize, usize, usize, usize, usize) {
        let g = self.state.lock().unwrap();
        (
            g.counters.connects,
            g.counters.tickets,
            g.counters.releases,
            g.counters.disconnects,
            g.counters.statuses,
        )
    }
}

impl SteamSessionProvider for MockSteamSessionProvider {
    fn session_state(&self, steam_id: &str) -> SteamSessionState {
        if self.state.lock().unwrap().connected.get(steam_id) == Some(&true) {
            SteamSessionState::LoopbackTest
        } else {
            SteamSessionState::LoopbackDisconnected
        }
    }

    fn session_generation(&self, steam_id: &str) -> Option<String> {
        if self.state.lock().unwrap().connected.get(steam_id) == Some(&true) {
            Some("mock-gen-1".to_string())
        } else {
            None
        }
    }

    fn validate_route(&self, proxy: &ProxySpec, loopback_test: bool) -> Result<()> {
        if !loopback_test || !proxy.is_local_test_route() {
            return Err(SteamError::BrokerUnavailable(
                "synthetic Steam sessions require a local test route".into(),
            ));
        }
        Ok(())
    }

    fn status<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamStatusResult>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let mut g = self.state.lock().unwrap();
            g.counters.statuses += 1;
            let connected = g.connected.get(steam_id).copied().unwrap_or(false);
            Ok(SteamStatusResult {
                steam_id: steam_id.to_string(),
                ok: true,
                connected,
            })
        })
    }

    fn connect<'a>(&'a self, req: &'a SteamConnectRequest) -> BoxFuture<'a, Result<SteamConnectResult>> {
        Box::pin(async move {
            validate_steam_id(&req.steam_id)?;
            let mut g = self.state.lock().unwrap();
            g.counters.connects += 1;
            g.connected.insert(req.steam_id.clone(), true);
            Ok(SteamConnectResult {
                steam_id: req.steam_id.clone(),
                ok: true,
                session_generation: Some(Uuid::new_v4().hyphenated().to_string()),
                new_credential: false,
                refresh_token: None,
            })
        })
    }

    fn auth_session_ticket<'a>(
        &'a self,
        steam_id: &'a str,
        lease: &'a str,
    ) -> BoxFuture<'a, Result<SteamTicketResult>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let mut g = self.state.lock().unwrap();
            g.counters.tickets += 1;
            if let Some(left) = g.rate_limit_next_ticket.get_mut(steam_id) {
                if *left > 0 {
                    *left -= 1;
                    return Err(SteamError::RateLimitExceeded);
                }
            }
            Ok(SteamTicketResult {
                steam_id: steam_id.to_string(),
                ticket_bytes: FIXTURE_TICKET.to_vec(),
                lease: lease.to_string(),
            })
        })
    }

    fn release_ticket<'a>(&'a self, steam_id: &'a str, _lease: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            self.state.lock().unwrap().counters.releases += 1;
            Ok(())
        })
    }

    fn disconnect<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let mut g = self.state.lock().unwrap();
            g.counters.disconnects += 1;
            g.connected.insert(steam_id.to_string(), false);
            Ok(())
        })
    }

    fn submit_guard_code<'a>(&'a self, req: &'a SubmitGuardRequest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(&req.steam_id)?;
            Ok(())
        })
    }

    fn set_game_presence<'a>(&'a self, steam_id: &'a str, _playing: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            Ok(())
        })
    }

    fn web_cookies<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamWebCookies>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            Ok(SteamWebCookies {
                session_id: "mock-session-id".into(),
                steam_login_secure: "mock-login-secure".into(),
                cookies_header: "sessionid=mock-session-id; steamLoginSecure=mock-login-secure".into(),
                session_generation: "mock-gen-1".into(),
                network_revision: 1,
            })
        })
    }

    fn inventory_details<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            Ok(json!({ "ok": true, "assets": [], "descriptions": [] }))
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BrokerMode {
    Synthetic,
    LiveSessionBroker,
}

#[derive(Debug, Clone, Default)]
struct BrokerSessionTrack {
    account: String,
    session_generation: String,
    network_revision: i64,
    ensure_free_license: bool,
    lease: String,
    confirmed: bool,
}

#[derive(Debug, Clone)]
pub struct SteamDisconnectEvent {
    pub steam_id: String,
    pub reason: String,
    pub local_close: bool,
    pub at_ms: i64,
}

/// Computes a 5-character Steam Guard mobile authenticator TOTP code from a base64 `shared_secret`.
pub fn generate_steam_guard_totp(shared_secret_b64: &str, unix_secs: u64) -> Result<String> {
    use hmac::{Hmac, Mac};
    use sha1::Sha1;
    const ALPHABET: &[u8] = b"23456789BCDFGHJKMNPQRTVWXY";
    let trimmed = shared_secret_b64.trim();
    if trimmed.is_empty() {
        return Err(SteamError::BrokerUnavailable(
            "empty Steam Guard shared_secret".into(),
        ));
    }
    let key = base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .map_err(|e| SteamError::BrokerUnavailable(format!("invalid base64 shared_secret: {e}")))?;
    if key.len() < 8 {
        return Err(SteamError::BrokerUnavailable(
            "shared_secret decoded length too short".into(),
        ));
    }
    let mut mac = Hmac::<Sha1>::new_from_slice(&key)
        .map_err(|e| SteamError::BrokerUnavailable(format!("hmac init failed: {e}")))?;
    let counter = (unix_secs / 30).to_be_bytes();
    mac.update(&counter);
    let digest = mac.finalize().into_bytes();
    let offset = (digest[19] & 0x0f) as usize;
    let mut full_code = (((digest[offset] & 0x7f) as u32) << 24)
        | ((digest[offset + 1] as u32) << 16)
        | ((digest[offset + 2] as u32) << 8)
        | (digest[offset + 3] as u32);
    let mut code = String::with_capacity(5);
    for _ in 0..5 {
        code.push(ALPHABET[(full_code % 26) as usize] as char);
        full_code /= 26;
    }
    Ok(code)
}

/// Runs either the executable's synthetic IPC mode or the real `SteamKitProbe.exe --session-broker`
/// sidecar under `KILL_ON_JOB_CLOSE`.
pub struct SteamKitBrokerClient {
    mode: BrokerMode,
    write_tx: Mutex<Option<mpsc::Sender<String>>>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>,
    inventory_chunks: Arc<Mutex<HashMap<String, (usize, Vec<u8>)>>>,
    guard_events: Arc<Mutex<HashMap<String, Vec<Value>>>>,
    guard_secrets: Arc<Mutex<HashMap<String, (String, u8)>>>,
    sessions: Arc<Mutex<HashMap<String, BrokerSessionTrack>>>,
    bridges: Arc<tokio::sync::Mutex<HashMap<String, LocalProxyBridge>>>,
    disconnect_tx: tokio::sync::broadcast::Sender<SteamDisconnectEvent>,
    available: Arc<AtomicBool>,
    writer_fence_root: Option<PathBuf>,
    bindings_file_to_cleanup: Option<PathBuf>,
    writer_fences: Mutex<HashMap<String, SidecarLeaseFence>>,
    process_closing: AtomicBool,
    session_controls: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    _job: Option<ChildJobObject>,
    termination_fixture: Option<synthetic_broker::TerminationFixture>,
    child: tokio::sync::Mutex<Option<Child>>,
    writer_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    reader_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    timeout: Duration,
}

impl SteamKitBrokerClient {
    pub async fn spawn_synthetic(isolation: &IsolationBoundary, request_timeout: Duration) -> Result<Self> {
        let cmd = synthetic_broker::command(isolation)?;
        let termination_fixture = synthetic_broker::termination_fixture()?;
        Self::spawn_with_mode(
            BrokerMode::Synthetic,
            cmd,
            synthetic_broker::READY_KIND,
            termination_fixture,
            request_timeout,
        )
        .await
    }

    /// Spawns the real `SteamKitProbe.exe --session-broker` sidecar under `KILL_ON_JOB_CLOSE`.
    pub async fn spawn_session_broker(
        helper_exe: &Path,
        bindings_file: &Path,
        require_account_network: bool,
        request_timeout: Duration,
    ) -> Result<Self> {
        if !helper_exe.is_file() {
            return Err(SteamError::BrokerUnavailable(format!(
                "SteamKit sidecar executable not found: {}",
                helper_exe.display()
            )));
        }
        if !bindings_file.is_file() {
            return Err(SteamError::BrokerUnavailable(format!(
                "Steam bindings file not found: {}",
                bindings_file.display()
            )));
        }
        let mut cmd = Command::new(helper_exe);
        cmd.arg("--session-broker")
            .env("HTTP_PROXY", "")
            .env("HTTPS_PROXY", "")
            .env("ALL_PROXY", "")
            .env("TBH_BINDINGS_FILE", bindings_file);
        if require_account_network {
            cmd.env("TBH_ACCOUNT_NETWORK", "1");
        }
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        Self::spawn_with_mode(
            BrokerMode::LiveSessionBroker,
            cmd,
            "tbh-local-dpapi-ready-v1",
            None,
            request_timeout,
        )
        .await
    }

    async fn spawn_with_mode(
        mode: BrokerMode,
        mut cmd: Command,
        expected_ready_kind: &'static str,
        termination_fixture: Option<synthetic_broker::TerminationFixture>,
        request_timeout: Duration,
    ) -> Result<Self> {
        // In the isolated termination fixture the child must outlive the
        // parent so the next writer actually encounters the inherited fence.
        let job = if termination_fixture.is_none() {
            Some(ChildJobObject::create_kill_on_close()?)
        } else {
            None
        };
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(job.is_some())
            .spawn()?;

        if let (Some(job), Some(raw_handle)) = (&job, child.raw_handle()) {
            job.assign_raw_handle(raw_handle as *mut c_void)?;
        }

        let stdin: ChildStdin = child
            .stdin
            .take()
            .ok_or_else(|| SteamError::BrokerUnavailable("missing child stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| SteamError::BrokerUnavailable("missing child stdout".into()))?;

        let mut lines = BufReader::new(stdout).lines();
        let ready_line = tokio::time::timeout(Duration::from_secs(15), lines.next_line())
            .await
            .map_err(|_| SteamError::BrokerUnavailable("timed out waiting for ready banner".into()))??
            .ok_or_else(|| SteamError::BrokerUnavailable("broker closed stdout before ready".into()))?;
        let ready: Value = serde_json::from_str(&ready_line)?;
        if ready["kind"] != expected_ready_kind || ready["version"] != 1 {
            return Err(SteamError::BrokerUnavailable(format!(
                "unexpected Steam broker handshake: expected {expected_ready_kind}"
            )));
        }

        let pending: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let inventory_chunks: Arc<Mutex<HashMap<String, (usize, Vec<u8>)>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let guard_events: Arc<Mutex<HashMap<String, Vec<Value>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let guard_secrets: Arc<Mutex<HashMap<String, (String, u8)>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sessions: Arc<Mutex<HashMap<String, BrokerSessionTrack>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let available = Arc::new(AtomicBool::new(true));

        let (write_tx, mut write_rx) = mpsc::channel::<String>(256);
        let write_tx_r = write_tx.clone();
        let available_w = available.clone();
        let sessions_w = sessions.clone();
        let pending_w = pending.clone();
        let chunks_w = inventory_chunks.clone();
        let guards_w = guard_events.clone();
        let guard_secrets_w = guard_secrets.clone();
        let writer_task = tokio::spawn(async move {
            let mut w = stdin;
            while let Some(line) = write_rx.recv().await {
                if w.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if w.write_all(b"\n").await.is_err() {
                    break;
                }
                if w.flush().await.is_err() {
                    break;
                }
            }
            available_w.store(false, Ordering::Release);
            sessions_w.lock().unwrap().clear();
            pending_w.lock().unwrap().clear();
            chunks_w.lock().unwrap().clear();
            guards_w.lock().unwrap().clear();
            guard_secrets_w.lock().unwrap().clear();
            let _ = w.shutdown().await;
        });

        let pending_r = pending.clone();
        let chunks_r = inventory_chunks.clone();
        let guards_r = guard_events.clone();
        let guard_secrets_r = guard_secrets.clone();
        let sessions_r = sessions.clone();
        let bridges = Arc::new(tokio::sync::Mutex::new(HashMap::<String, LocalProxyBridge>::new()));
        let bridges_r = bridges.clone();
        let (disconnect_tx, _) = tokio::sync::broadcast::channel::<SteamDisconnectEvent>(256);
        let disconnect_r = disconnect_tx.clone();
        let available_r = available.clone();
        let reader_task = tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(mut val) = serde_json::from_str::<Value>(&line) {
                    let kind = val.get("kind").and_then(Value::as_str).unwrap_or("");
                    if kind == "session-state" {
                        if val.get("state").and_then(Value::as_str) == Some("closed") {
                            if let Some(sid) = val.get("steamId").and_then(Value::as_str) {
                                let gen = val.get("sessionGeneration").and_then(Value::as_str);
                                let mut matched = false;
                                {
                                    let mut guard = sessions_r.lock().unwrap();
                                    if let Some(track) = guard.get_mut(sid) {
                                        if gen.is_none() || gen == Some(track.session_generation.as_str()) {
                                            track.confirmed = false;
                                            matched = true;
                                        }
                                    }
                                }
                                if matched {
                                    if let Some(mut bridge) = bridges_r.lock().await.remove(sid) {
                                        bridge.shutdown().await;
                                    }
                                    let reason = val
                                        .get("reason")
                                        .or_else(|| val.get("message"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("session-closed")
                                        .to_string();
                                    let local_close = val
                                        .get("localClose")
                                        .and_then(Value::as_bool)
                                        .unwrap_or(false);
                                    let at_ms = std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_millis() as i64;
                                    let _ = disconnect_r.send(SteamDisconnectEvent {
                                        steam_id: sid.to_string(),
                                        reason,
                                        local_close,
                                        at_ms,
                                    });
                                }
                            }
                        }
                        continue;
                    }
                    if kind == "license-generation" {
                        continue;
                    }
                    // H-06: intermediate Steam Guard challenge frames carry the parent `connect`
                    // `request` ID. Route them separately WITHOUT resolving/popping `pending_r`
                    // so the final connect response (completed or cancelled) settles the request cleanly.
                    if kind == "guard" || kind == "guard-prompt" {
                        if let Some(req_id) = val.get("request").and_then(Value::as_str) {
                            let guard_type = val.get("type").and_then(Value::as_str).unwrap_or("");
                            let guard_id = val.get("guardId").and_then(Value::as_str).unwrap_or("");
                            let sid = val.get("steamId").and_then(Value::as_str).unwrap_or("");
                            let prev_incorrect = val
                                .get("previousIncorrect")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let auto_reply = if guard_type == "device-code"
                                && !guard_id.is_empty()
                                && !sid.is_empty()
                            {
                                let mut smap = guard_secrets_r.lock().unwrap();
                                if let Some((secret, attempts)) = smap.get_mut(req_id) {
                                    *attempts = attempts.saturating_add(1);
                                    let now_secs = std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_secs();
                                    if *attempts == 1 && !prev_incorrect {
                                        generate_steam_guard_totp(secret, now_secs)
                                            .ok()
                                            .map(|code| {
                                                json!({
                                                    "op": "guard",
                                                    "request": req_id,
                                                    "steamId": sid,
                                                    "guardId": guard_id,
                                                    "code": code,
                                                })
                                            })
                                    } else if *attempts == 2 {
                                        generate_steam_guard_totp(secret, now_secs.saturating_add(30))
                                            .ok()
                                            .map(|code| {
                                                json!({
                                                    "op": "guard",
                                                    "request": req_id,
                                                    "steamId": sid,
                                                    "guardId": guard_id,
                                                    "code": code,
                                                })
                                            })
                                    } else {
                                        Some(json!({
                                            "op": "guard",
                                            "request": req_id,
                                            "steamId": sid,
                                            "guardId": guard_id,
                                            "cancel": true,
                                        }))
                                    }
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(reply_val) = auto_reply {
                                if let Ok(serialized) = serde_json::to_string(&reply_val) {
                                    let _ = write_tx_r.try_send(serialized);
                                }
                            }
                            let mut map = guards_r.lock().unwrap();
                            let entry = map.entry(req_id.to_owned()).or_default();
                            if entry.len() < 16 {
                                entry.push(val);
                            }
                        }
                        continue;
                    }
                    if kind == "inventory-chunk" {
                        if let (Some(req_id), Some(data)) = (
                            val.get("request").and_then(Value::as_str),
                            val.get("data").and_then(Value::as_str),
                        ) {
                            if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(data) {
                                let mut map = chunks_r.lock().unwrap();
                                let entry = map.entry(req_id.to_owned()).or_insert_with(|| (0, Vec::new()));
                                if entry.1.len() + decoded.len() <= 16 * 1024 * 1024 {
                                    entry.0 += 1;
                                    entry.1.extend_from_slice(&decoded);
                                }
                            }
                        }
                        continue;
                    }
                    if let Some(req_id) = val.get("request").and_then(Value::as_str).map(String::from) {
                        let received = chunks_r.lock().unwrap().remove(&req_id);
                        let expected_chunks = val
                            .get("inventoryChunkCount")
                            .and_then(Value::as_u64)
                            .map(|v| v as usize);
                        let expected_bytes = val
                            .get("inventoryBytes")
                            .and_then(Value::as_u64)
                            .map(|v| v as usize);
                        let verified_empty_inventory = val.get("ok").and_then(Value::as_bool)
                            == Some(true)
                            && val.get("resultStatus").and_then(Value::as_i64) == Some(1)
                            && val.get("source").and_then(Value::as_str)
                                == Some("steam-cm-inventory-get-v1")
                            && expected_chunks == Some(0)
                            && expected_bytes == Some(0);
                        let mut integrity_mismatch = false;
                        match (received, expected_chunks, expected_bytes) {
                            (Some((got_chunks, raw_bytes)), Some(exp_c), Some(exp_b)) => {
                                if got_chunks == exp_c && raw_bytes.len() == exp_b {
                                    if let Ok(json_text) = String::from_utf8(raw_bytes) {
                                        if let Some(obj) = val.as_object_mut() {
                                            obj.insert("inventoryJson".into(), Value::String(json_text));
                                        }
                                    } else {
                                        integrity_mismatch = true;
                                    }
                                } else {
                                    integrity_mismatch = true;
                                }
                            }
                            (None, Some(0), Some(0)) if verified_empty_inventory => {
                                if let Some(obj) = val.as_object_mut() {
                                    obj.insert("inventoryJson".into(), Value::String("[]".into()));
                                }
                            }
                            (None, Some(_), _) | (None, _, Some(_)) => {
                                integrity_mismatch = true;
                            }
                            (Some(_), Some(_), None) | (Some(_), None, Some(_)) => {
                                integrity_mismatch = true;
                            }
                            (Some((_got_chunks, raw_bytes)), None, None) => {
                                if let Ok(json_text) = String::from_utf8(raw_bytes) {
                                    if let Some(obj) = val.as_object_mut() {
                                        obj.insert("inventoryJson".into(), Value::String(json_text));
                                    }
                                } else {
                                    integrity_mismatch = true;
                                }
                            }
                            (None, None, None) => {}
                        }
                        // B4: When chunk count, byte length, or UTF-8 integrity disagrees with the
                        // terminal frame's metadata (e.g. received 1 chunk while terminal claims
                        // 0 chunks / 0 bytes), explicitly strip the contradictory counts and fail
                        // the frame so neither `inventory_details` nor `parse_native_inventory_items`
                        // can mistake a corrupted frame for an empty inventory.
                        if integrity_mismatch {
                            if let Some(obj) = val.as_object_mut() {
                                obj.remove("inventoryJson");
                                obj.remove("inventoryChunkCount");
                                obj.remove("inventoryBytes");
                                obj.insert("ok".into(), Value::Bool(false));
                                obj.insert(
                                    "inventoryIntegrityError".into(),
                                    Value::String("inventory-chunk-integrity-mismatch".into()),
                                );
                                obj.insert(
                                    "error".into(),
                                    Value::String("inventory-chunk-integrity-mismatch".into()),
                                );
                            }
                        }
                        if let Some(tx) = pending_r.lock().unwrap().remove(&req_id) {
                            let _ = tx.send(val);
                        }
                    }
                }
            }
            available_r.store(false, Ordering::Release);
            sessions_r.lock().unwrap().clear();
            pending_r.lock().unwrap().clear();
            chunks_r.lock().unwrap().clear();
            guards_r.lock().unwrap().clear();
            guard_secrets_r.lock().unwrap().clear();
        });

        Ok(Self {
            mode,
            write_tx: Mutex::new(Some(write_tx)),
            pending,
            inventory_chunks,
            guard_events,
            guard_secrets,
            sessions,
            bridges,
            disconnect_tx,
            available,
            writer_fence_root: None,
            bindings_file_to_cleanup: None,
            writer_fences: Mutex::new(HashMap::new()),
            process_closing: AtomicBool::new(false),
            session_controls: Mutex::new(HashMap::new()),
            _job: job,
            termination_fixture,
            child: tokio::sync::Mutex::new(Some(child)),
            writer_task: tokio::sync::Mutex::new(Some(writer_task)),
            reader_task: tokio::sync::Mutex::new(Some(reader_task)),
            timeout: request_timeout,
        })
    }

    pub fn with_writer_fence_root(mut self, root: PathBuf) -> Self {
        self.writer_fence_root = Some(root);
        self
    }

    pub fn with_cleanup_bindings_file(mut self, path: PathBuf) -> Self {
        self.bindings_file_to_cleanup = Some(path);
        self
    }

    pub fn is_available(&self) -> bool {
        self.available.load(Ordering::Acquire)
    }

    pub fn subscribe_disconnects(&self) -> tokio::sync::broadcast::Receiver<SteamDisconnectEvent> {
        self.disconnect_tx.subscribe()
    }

    async fn lock_session_control(&self, steam_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let control = self.session_controls.lock().unwrap().entry(steam_id.to_owned())
            .or_default().clone();
        control.lock_owned().await
    }

    async fn hold_writer_fence(&self, steam_id: &str) -> Result<()> {
        let Some(root) = &self.writer_fence_root else { return Ok(()) };
        let child = self.child.lock().await;
        let raw = child.as_ref().and_then(Child::raw_handle)
            .ok_or_else(|| SteamError::BrokerUnavailable("owned sidecar handle is unavailable".into()))?;
        let mut fences = self.writer_fences.lock().unwrap();
        if !fences.contains_key(steam_id) {
            let paths: Vec<PathBuf> = managed_legacy_lease_paths(root, &format!("m-{steam_id}"))
                .into_iter()
                .filter(|p| p.is_file())
                .collect();
            if !paths.is_empty() {
                let process = unsafe { BorrowedHandle::borrow_raw(raw) };
                let fence = SidecarLeaseFence::acquire(process, &paths)?;
                fences.insert(steam_id.to_owned(), fence);
            }
        }
        Ok(())
    }

    fn release_writer_fence(&self, steam_id: &str) -> Result<()> {
        let mut fences = self.writer_fences.lock().unwrap();
        if self.process_closing.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(fence) = fences.get_mut(steam_id) {
            fence.release()?;
            fences.remove(steam_id);
        }
        Ok(())
    }

    // The caller holds this account's session-control mutex. An acknowledged status
    // therefore cannot be queued merely between fence acquisition and connect dispatch.
    async fn status_ordered(&self, steam_id: &str) -> Result<SteamStatusResult> {
        let generation = self.sessions.lock().unwrap().get(steam_id)
            .map(|track| track.session_generation.clone());
        let response = self.call_broker(json!({ "op": "status", "steamId": steam_id })).await;
        let live = response.as_ref().ok()
            .and_then(|resp| resp.get("connected"))
            .and_then(Value::as_bool);
        let connected = self.sessions.lock().unwrap().get_mut(steam_id)
            .filter(|track| Some(&track.session_generation) == generation.as_ref())
            .is_some_and(|track| {
                track.confirmed = live == Some(true);
                track.confirmed
            });
        response?;
        let live = live.ok_or_else(|| SteamError::BrokerUnavailable(
            "Steam broker status does not report connection state".into(),
        ))?;
        if !live {
            self.release_writer_fence(steam_id)?;
        }
        if live && !connected {
            return Err(SteamError::BrokerUnavailable(
                "Steam broker reports a session without a verified local generation".into(),
            ));
        }
        Ok(SteamStatusResult { steam_id: steam_id.to_owned(), ok: true, connected })
    }

    fn broker_writer(&self) -> Result<mpsc::Sender<String>> {
        self.write_tx.lock().unwrap().clone()
            .ok_or_else(|| SteamError::BrokerUnavailable("broker stdin closed".into()))
    }

    async fn call_broker(&self, cmd: Value) -> Result<Value> {
        self.call_broker_with_guard_secret(cmd, None).await
    }

    async fn call_broker_with_guard_secret(
        &self,
        mut cmd: Value,
        guard_shared_secret: Option<&str>,
    ) -> Result<Value> {
        let steam_id = cmd.get("steamId").and_then(Value::as_str).map(String::from);
        let req_id = Uuid::new_v4().hyphenated().to_string();
        if let Some(obj) = cmd.as_object_mut() {
            obj.insert("request".into(), Value::String(req_id.clone()));
        }
        let serialized = serde_json::to_string(&cmd)?;
        let writer = self.broker_writer()?;
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if !self.available.load(Ordering::Acquire) {
                return Err(SteamError::BrokerUnavailable("broker stdout closed".into()));
            }
            if let Some(sec) = guard_shared_secret.map(str::trim).filter(|s| !s.is_empty()) {
                self.guard_secrets
                    .lock()
                    .unwrap()
                    .insert(req_id.clone(), (sec.to_string(), 0));
            }
            pending.insert(req_id.clone(), tx);
        }

        if writer.send(serialized).await.is_err() {
            self.pending.lock().unwrap().remove(&req_id);
            self.inventory_chunks.lock().unwrap().remove(&req_id);
            self.guard_events.lock().unwrap().remove(&req_id);
            self.guard_secrets.lock().unwrap().remove(&req_id);
            return Err(SteamError::BrokerUnavailable("broker stdin closed".into()));
        }
        drop(writer);
        let op_name = cmd.get("op").and_then(Value::as_str).unwrap_or("");
        let rpc_timeout = if matches!(op_name, "ticket" | "connect") && self.mode == BrokerMode::LiveSessionBroker {
            self.timeout.max(Duration::from_secs(90))
        } else {
            self.timeout
        };
        let resp = tokio::time::timeout(rpc_timeout, rx)
            .await
            .map_err(|_| {
                self.pending.lock().unwrap().remove(&req_id);
                self.inventory_chunks.lock().unwrap().remove(&req_id);
                self.guard_events.lock().unwrap().remove(&req_id);
                self.guard_secrets.lock().unwrap().remove(&req_id);
                SteamError::Timeout
            })?
            .map_err(|_| {
                self.inventory_chunks.lock().unwrap().remove(&req_id);
                self.guard_events.lock().unwrap().remove(&req_id);
                self.guard_secrets.lock().unwrap().remove(&req_id);
                SteamError::BrokerUnavailable("broker response dropped".into())
            })?;
        self.guard_events.lock().unwrap().remove(&req_id);
        self.guard_secrets.lock().unwrap().remove(&req_id);

        if resp.get("steamId").and_then(Value::as_str) != steam_id.as_deref() {
            return Err(SteamError::BrokerUnavailable(
                "broker response belongs to a different Steam account".into(),
            ));
        }
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            let result_code = resp.get("result").and_then(Value::as_i64).unwrap_or(0) as i32;
            let stage = resp
                .get("stage")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            if result_code == 84 {
                return Err(SteamError::RateLimitExceeded);
            }
            return Err(SteamError::OperationFailed { stage, result_code });
        }
        Ok(resp)
    }

    /// Connects an account using password + Steam Guard mobile authenticator TOTP (`shared_secret`),
    /// automatically answering `device-code` guard challenges to mint a persistent Steam Client `refreshToken`.
    pub async fn connect_with_totp(
        &self,
        req: &SteamConnectRequest,
        shared_secret_b64: &str,
    ) -> Result<SteamConnectResult> {
        // Pre-validate base64 shared_secret before touching the broker.
        let _ = generate_steam_guard_totp(shared_secret_b64, 0)?;
        self.connect_inner(req, Some(shared_secret_b64)).await
    }

    async fn connect_inner(
        &self,
        req: &SteamConnectRequest,
        guard_shared_secret: Option<&str>,
    ) -> Result<SteamConnectResult> {
        validate_steam_id(&req.steam_id)?;
        let _ordered = self.lock_session_control(&req.steam_id).await;
        self.hold_writer_fence(&req.steam_id).await?;

        if self.mode == BrokerMode::Synthetic {
            let resp = self
                .call_broker(json!({ "op": "connect", "steamId": req.steam_id }))
                .await?;
            let sess_gen = resp
                .get("sessionGeneration")
                .and_then(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    SteamError::BrokerUnavailable(
                        "Steam broker did not return a session generation".into(),
                    )
                })?;
            {
                let mut guard = self.sessions.lock().unwrap();
                guard.insert(
                    req.steam_id.clone(),
                    BrokerSessionTrack {
                        account: req.account.clone(),
                        session_generation: sess_gen.clone(),
                        network_revision: 0,
                        ensure_free_license: false,
                        lease: String::new(),
                        confirmed: false,
                    },
                );
            }
            if !self.status_ordered(&req.steam_id).await?.connected {
                return Err(SteamError::BrokerUnavailable(
                    "Steam broker did not confirm an active login".into(),
                ));
            }
            return Ok(SteamConnectResult {
                steam_id: req.steam_id.clone(),
                ok: true,
                session_generation: Some(sess_gen),
                new_credential: false,
                refresh_token: None,
            });
        }

        // LiveSessionBroker mode: validate inputs, start per-account LocalProxyBridge if needed,
        // and dispatch the full SessionBroker.cs connect command.
        if let Err(err) =
            validate_account_name(&req.account).and_then(|_| validate_cm_endpoint(&req.endpoint))
        {
            let _ = self.release_writer_fence(&req.steam_id);
            return Err(err);
        }
        self.close_bridge(&req.steam_id).await;

        let mut network_profile = req.network.clone();
        if let Some(ProxySpec::ProxyUrl { .. }) = &req.proxy_spec {
            let Some(ref mut profile) = network_profile else {
                let _ = self.release_writer_fence(&req.steam_id);
                return Err(SteamError::BrokerUnavailable(
                    "upstream proxy requires a valid SteamAccountNetworkProfile".into(),
                ));
            };
            let bridge = match LocalProxyBridge::start(req.proxy_spec.as_ref().unwrap()).await {
                Ok(bridge) => bridge,
                Err(err) => {
                    let _ = self.release_writer_fence(&req.steam_id);
                    return Err(err.into());
                }
            };
            let local_proxy = bridge.local_proxy();
            self.bridges
                .lock()
                .await
                .insert(req.steam_id.clone(), bridge);
            profile.mode = "proxy".to_string();
            profile.proxy = Some(local_proxy);
        } else if let Some(ref mut profile) = network_profile {
            profile.mode = "direct".to_string();
            profile.proxy = None;
        }

        let network_revision = network_profile.as_ref().map_or(0, |p| p.revision);
        let mut cmd = json!({
            "op": "connect",
            "steamId": req.steam_id,
            "account": req.account,
            "endpoint": req.endpoint,
            "networkRevision": network_revision,
        });
        if let Some(obj) = cmd.as_object_mut() {
            if let Some(ref token) = req.refresh_token {
                obj.insert("refreshToken".into(), Value::String(token.clone()));
            }
            if let Some(ref pass) = req.password {
                obj.insert("password".into(), Value::String(pass.clone()));
            }
            if let Some(ref profile) = network_profile {
                obj.insert("network".into(), serde_json::to_value(profile)?);
            }
        }

        let resp = match self
            .call_broker_with_guard_secret(cmd, guard_shared_secret)
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                self.close_bridge(&req.steam_id).await;
                let at_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                let _ = self.disconnect_tx.send(SteamDisconnectEvent {
                    steam_id: req.steam_id.clone(),
                    reason: format!("connect-failed: {err}"),
                    local_close: false,
                    at_ms,
                });
                if matches!(
                    err,
                    SteamError::OperationFailed { .. } | SteamError::RateLimitExceeded
                ) {
                    let _ = self.release_writer_fence(&req.steam_id);
                }
                return Err(err);
            }
        };
        let sess_gen = resp
            .get("sessionGeneration")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .ok_or_else(|| {
                SteamError::BrokerUnavailable(
                    "Steam broker did not return a session generation".into(),
                )
            })?;
        let new_refresh = resp
            .get("refreshToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from);
        {
            let mut guard = self.sessions.lock().unwrap();
            guard.insert(
                req.steam_id.clone(),
                BrokerSessionTrack {
                    account: req.account.clone(),
                    session_generation: sess_gen.clone(),
                    network_revision,
                    ensure_free_license: req.ensure_free_license,
                    lease: String::new(),
                    confirmed: true,
                },
            );
        }
        if !self.status_ordered(&req.steam_id).await?.connected {
            self.close_bridge(&req.steam_id).await;
            return Err(SteamError::BrokerUnavailable(
                "Steam broker did not confirm an active login".into(),
            ));
        }
        Ok(SteamConnectResult {
            steam_id: req.steam_id.clone(),
            ok: true,
            session_generation: Some(sess_gen),
            new_credential: new_refresh.is_some(),
            refresh_token: new_refresh,
        })
    }

    /// Closes broker stdin (EOF), shuts down any per-account proxy bridges, waits for exit, and returns its exit code.
    pub async fn shutdown(&self) -> Result<Option<i32>> {
        self.write_tx.lock().unwrap().take();
        {
            let mut bridges = self.bridges.lock().await;
            for (_, mut bridge) in bridges.drain() {
                bridge.shutdown().await;
            }
        }
        if let Some(h) = self.writer_task.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), h).await;
        }
        let mut guard = self.child.lock().await;
        let code = if let Some(ref mut c) = *guard {
            match tokio::time::timeout(Duration::from_secs(5), c.wait()).await {
                Ok(Ok(status)) => status.code(),
                Ok(Err(err)) => return Err(err.into()),
                Err(_) => {
                    // M-07/H-06: on real sidecar shutdown timeout, force-kill the child so it cannot
                    // linger orphaned, then clean up chunks, fences, and temporary bindings file.
                    if self.termination_fixture.is_none() {
                        let _ = c.kill().await;
                        guard.take();
                        self.available.store(false, Ordering::Release);
                        self.writer_fences.lock().unwrap().clear();
                        self.inventory_chunks.lock().unwrap().clear();
                        self.guard_events.lock().unwrap().clear();
                        if let Some(ref path) = self.bindings_file_to_cleanup {
                            let _ = std::fs::remove_file(path);
                        }
                    }
                    return Err(SteamError::Timeout);
                }
            }
        } else {
            None
        };
        guard.take();
        self.writer_fences.lock().unwrap().clear();
        self.inventory_chunks.lock().unwrap().clear();
        self.guard_events.lock().unwrap().clear();
        if let Some(h) = self.reader_task.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
        }
        if let Some(ref path) = self.bindings_file_to_cleanup {
            let _ = std::fs::remove_file(path);
        }
        Ok(code)
    }

    async fn close_bridge(&self, steam_id: &str) {
        let bridge = self.bridges.lock().await.remove(steam_id);
        if let Some(mut bridge) = bridge {
            bridge.shutdown().await;
        }
    }
}

impl Drop for SteamKitBrokerClient {
    fn drop(&mut self) {
        if let Some(ref path) = self.bindings_file_to_cleanup {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl SteamSessionProvider for SteamKitBrokerClient {
    fn begin_process_shutdown(&self) {
        let _fences = self.writer_fences.lock().unwrap();
        self.process_closing.store(true, Ordering::Release);
    }

    fn provisioner_exited(&self) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async {
            let mut child = self.child.lock().await;
            let exited = match child.as_mut() {
                Some(child) => child.try_wait()?.is_some(),
                None => true,
            };
            if exited {
                self.writer_fences.lock().unwrap().clear();
            }
            Ok(exited)
        })
    }

    fn shutdown_provisioner(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { self.shutdown().await.map(|_| ()) })
    }

    fn terminate_provisioner(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            match self.termination_fixture {
                Some(synthetic_broker::TerminationFixture::Hang) => {
                    eprintln!("synthetic sidecar termination: hanging");
                    return std::future::pending().await;
                }
                Some(synthetic_broker::TerminationFixture::Fail) => {
                    eprintln!("synthetic sidecar termination: failure");
                    return Err(SteamError::BrokerUnavailable("synthetic termination failure".into()));
                }
                None => {}
            }
            let mut owned = self.child.lock().await;
            if let Some(child) = owned.as_mut() {
                // Tokio's kill waits for the actual child exit after the kill request.
                if child.try_wait()?.is_none() {
                    child.kill().await?;
                }
                drop(owned.take());
            }
            self.available.store(false, Ordering::Release);
            self.writer_fences.lock().unwrap().clear();
            Ok(())
        })
    }

    fn session_state(&self, steam_id: &str) -> SteamSessionState {
        if !self.available.load(Ordering::Acquire) {
            return SteamSessionState::Unavailable;
        }
        let active = self.sessions.lock().unwrap().get(steam_id).is_some_and(|s| s.confirmed);
        match (self.mode, active) {
            (BrokerMode::Synthetic, true) => SteamSessionState::LoopbackTest,
            (BrokerMode::Synthetic, false) => SteamSessionState::LoopbackDisconnected,
            (BrokerMode::LiveSessionBroker, true) => SteamSessionState::LoggedIn,
            (BrokerMode::LiveSessionBroker, false) => SteamSessionState::Disconnected,
        }
    }

    fn session_generation(&self, steam_id: &str) -> Option<String> {
        if !self.available.load(Ordering::Acquire) {
            return None;
        }
        self.sessions
            .lock()
            .unwrap()
            .get(steam_id)
            .filter(|s| s.confirmed)
            .map(|s| s.session_generation.clone())
    }

    fn validate_route(&self, proxy: &ProxySpec, loopback_test: bool) -> Result<()> {
        if !self.available.load(Ordering::Acquire) {
            return Err(SteamError::BrokerUnavailable("broker stdout closed".into()));
        }
        match self.mode {
            BrokerMode::Synthetic => {
                if !loopback_test || !proxy.is_local_test_route() {
                    return Err(SteamError::BrokerUnavailable(OFFLINE_BROKER.into()));
                }
                Ok(())
            }
            BrokerMode::LiveSessionBroker => Ok(()),
        }
    }

    fn status<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamStatusResult>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let _ordered = self.lock_session_control(steam_id).await;
            self.status_ordered(steam_id).await
        })
    }

    fn connect<'a>(&'a self, req: &'a SteamConnectRequest) -> BoxFuture<'a, Result<SteamConnectResult>> {
        Box::pin(async move { self.connect_inner(req, None).await })
    }

    fn auth_session_ticket<'a>(
        &'a self,
        steam_id: &'a str,
        lease: &'a str,
    ) -> BoxFuture<'a, Result<SteamTicketResult>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let track = self
                .sessions
                .lock()
                .unwrap()
                .get(steam_id)
                .filter(|track| track.confirmed)
                .cloned()
                .ok_or_else(|| SteamError::BrokerUnavailable("Steam login is not active".into()))?;
            if self.mode == BrokerMode::Synthetic {
                let req_lease = if !lease.is_empty() {
                    lease.to_string()
                } else {
                    track.lease.clone()
                };
                let resp = self
                    .call_broker(json!({
                        "op": "ticket",
                        "steamId": steam_id,
                        "lease": req_lease,
                        "sessionGeneration": track.session_generation,
                    }))
                    .await?;
                let ticket = resp.get("ticket").and_then(Value::as_str).unwrap_or_default();
                if ticket != hex::encode(FIXTURE_TICKET) {
                    return Err(SteamError::OperationFailed {
                        stage: "fixture-ticket".into(),
                        result_code: 0,
                    });
                }
                if resp["lease"] != req_lease {
                    return Err(SteamError::BrokerUnavailable("synthetic ticket lease disagrees".into()));
                }
                if let Some(entry) = self.sessions.lock().unwrap().get_mut(steam_id) {
                    entry.lease = req_lease.clone();
                }
                return Ok(SteamTicketResult {
                    steam_id: steam_id.to_string(),
                    ticket_bytes: FIXTURE_TICKET.to_vec(),
                    lease: req_lease,
                });
            }

            let resp = self
                .call_broker(json!({
                    "op": "ticket",
                    "steamId": steam_id,
                    "networkRevision": track.network_revision,
                    "ensureFreeLicense": track.ensure_free_license,
                }))
                .await?;
            let data_b64 = resp
                .get("data")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| SteamError::BrokerUnavailable("ticket response missing base64 data".into()))?;
            let ticket_bytes = base64::engine::general_purpose::STANDARD
                .decode(data_b64)
                .map_err(|_| SteamError::BrokerUnavailable("ticket response invalid base64".into()))?;
            let broker_lease = resp
                .get("lease")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| SteamError::BrokerUnavailable("ticket response missing lease".into()))?
                .to_string();
            if let Some(entry) = self.sessions.lock().unwrap().get_mut(steam_id) {
                entry.lease = broker_lease.clone();
            }
            Ok(SteamTicketResult {
                steam_id: steam_id.to_string(),
                ticket_bytes,
                lease: broker_lease,
            })
        })
    }

    fn release_ticket<'a>(&'a self, steam_id: &'a str, lease: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let track = self
                .sessions
                .lock()
                .unwrap()
                .get(steam_id)
                .cloned()
                .unwrap_or_default();
            let effective_lease = if !lease.is_empty() {
                lease.to_string()
            } else {
                track.lease.clone()
            };
            let _ = self
                .call_broker(json!({
                    "op": "release",
                    "steamId": steam_id,
                    "lease": effective_lease,
                    "networkRevision": track.network_revision,
                    "sessionGeneration": track.session_generation,
                }))
                .await?;
            if let Some(entry) = self.sessions.lock().unwrap().get_mut(steam_id) {
                entry.lease.clear();
            }
            Ok(())
        })
    }

    fn disconnect<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            validate_steam_id(steam_id)?;
            let _ordered = self.lock_session_control(steam_id).await;
            self.sessions.lock().unwrap().remove(steam_id);
            let res = self
                .call_broker(json!({ "op": "disconnect", "steamId": steam_id }))
                .await;
            self.close_bridge(steam_id).await;
            res?;
            self.release_writer_fence(steam_id)?;
            Ok(())
        })
    }

    fn submit_guard_code<'a>(&'a self, req: &'a SubmitGuardRequest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.mode == BrokerMode::Synthetic {
                return Err(SteamError::BrokerUnavailable(OFFLINE_BROKER.into()));
            }
            validate_steam_id(&req.steam_id)?;
            let mut cmd = json!({
                "op": "guard",
                "request": req.request_id,
                "steamId": req.steam_id,
                "guardId": req.guard_id,
                "confirm": req.confirm,
                "cancel": req.cancel,
            });
            if let (Some(obj), Some(ref code)) = (cmd.as_object_mut(), &req.code) {
                obj.insert("code".into(), Value::String(code.clone()));
            }
            let writer = self.broker_writer()?;
            writer
                .send(serde_json::to_string(&cmd)?)
                .await
                .map_err(|_| SteamError::BrokerUnavailable("broker stdin closed".into()))?;
            Ok(())
        })
    }

    fn set_game_presence<'a>(&'a self, steam_id: &'a str, playing: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.mode == BrokerMode::Synthetic {
                return Err(SteamError::BrokerUnavailable(OFFLINE_BROKER.into()));
            }
            validate_steam_id(steam_id)?;
            let track = self
                .sessions
                .lock()
                .unwrap()
                .get(steam_id)
                .filter(|t| t.confirmed)
                .cloned()
                .ok_or_else(|| SteamError::BrokerUnavailable("Steam login is not active".into()))?;
            self.call_broker(json!({
                "op": "game-presence",
                "steamId": steam_id,
                "networkRevision": track.network_revision,
                "playing": playing,
            }))
            .await?;
            Ok(())
        })
    }

    fn web_cookies<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamWebCookies>> {
        Box::pin(async move {
            if self.mode == BrokerMode::Synthetic {
                return Err(SteamError::BrokerUnavailable(OFFLINE_BROKER.into()));
            }
            validate_steam_id(steam_id)?;
            let track = self
                .sessions
                .lock()
                .unwrap()
                .get(steam_id)
                .filter(|t| t.confirmed)
                .cloned()
                .ok_or_else(|| SteamError::BrokerUnavailable("Steam login is not active".into()))?;
            let resp = self
                .call_broker(json!({
                    "op": "web",
                    "steamId": steam_id,
                    "account": track.account,
                    "sessionGeneration": track.session_generation,
                    "networkRevision": track.network_revision,
                }))
                .await?;
            if let Some(resp_gen) = resp.get("sessionGeneration").and_then(Value::as_str) {
                if resp_gen != track.session_generation {
                    return Err(SteamError::BrokerUnavailable(
                        "Steam session generation changed during web token request".into(),
                    ));
                }
            }
            if let Some(resp_rev) = resp.get("networkRevision").and_then(Value::as_i64) {
                if resp_rev != track.network_revision {
                    return Err(SteamError::BrokerUnavailable(
                        "Steam network revision changed during web token request".into(),
                    ));
                }
            }
            build_web_cookies_from_token(
                steam_id,
                resp.get("accessToken").and_then(Value::as_str),
                track.session_generation,
                track.network_revision,
            )
        })
    }

    fn inventory_details<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            if self.mode == BrokerMode::Synthetic {
                return Err(SteamError::BrokerUnavailable(OFFLINE_BROKER.into()));
            }
            validate_steam_id(steam_id)?;
            let track = self
                .sessions
                .lock()
                .unwrap()
                .get(steam_id)
                .filter(|t| t.confirmed)
                .cloned()
                .ok_or_else(|| SteamError::BrokerUnavailable("Steam login is not active".into()))?;
            self.call_broker(json!({
                "op": "inventory-details",
                "steamId": steam_id,
                "account": track.account,
                "sessionGeneration": track.session_generation,
                "networkRevision": track.network_revision,
            }))
            .await
        })
    }
}

/// Auto-recovering wrapper around a shared `SteamKitBrokerClient` for continuous resident pools.
/// If `SteamKitProbe.exe --session-broker` exits unexpectedly, serializes a bounded respawn
/// (cooldown 30s) with a fresh bindings file while preserving Win32 Job Object isolation.
pub struct ManagedSteamBroker {
    helper_exe: PathBuf,
    bindings_dir: PathBuf,
    bindings_json: Vec<u8>,
    require_account_network: bool,
    request_timeout: Duration,
    current: tokio::sync::RwLock<Option<Arc<SteamKitBrokerClient>>>,
    respawn_lock: tokio::sync::Mutex<()>,
    account_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    last_respawn: Mutex<Option<std::time::Instant>>,
    closed: AtomicBool,
}

impl ManagedSteamBroker {
    const RESPAWN_COOLDOWN: Duration = Duration::from_secs(30);

    pub async fn start(
        helper_exe: PathBuf,
        bindings_dir: PathBuf,
        bindings_json: Vec<u8>,
        require_account_network: bool,
        request_timeout: Duration,
    ) -> Result<Self> {
        let broker = Self::spawn_fresh(
            &helper_exe,
            &bindings_dir,
            &bindings_json,
            require_account_network,
            request_timeout,
        )
        .await?;
        Ok(Self {
            helper_exe,
            bindings_dir,
            bindings_json,
            require_account_network,
            request_timeout,
            current: tokio::sync::RwLock::new(Some(Arc::new(broker))),
            respawn_lock: tokio::sync::Mutex::new(()),
            account_locks: Mutex::new(HashMap::new()),
            last_respawn: Mutex::new(None),
            closed: AtomicBool::new(false),
        })
    }

    /// Serializes per-account CM checkout windows (`connect -> ticket/web_cookies -> disconnect`)
    /// so concurrent resident auth and background market tasks never kill each other's session.
    pub async fn lock_account(&self, steam_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut map = self.account_locks.lock().unwrap_or_else(|e| e.into_inner());
            map.entry(steam_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        lock.lock_owned().await
    }

    async fn spawn_fresh(
        helper_exe: &Path,
        bindings_dir: &Path,
        bindings_json: &[u8],
        require_account_network: bool,
        request_timeout: Duration,
    ) -> Result<SteamKitBrokerClient> {
        let bindings_path = bindings_dir.join(format!("steam-pool-bindings-{}.json", Uuid::new_v4()));
        std::fs::write(&bindings_path, bindings_json)?;
        match SteamKitBrokerClient::spawn_session_broker(
            helper_exe,
            &bindings_path,
            require_account_network,
            request_timeout,
        )
        .await
        {
            Ok(client) => Ok(client.with_cleanup_bindings_file(bindings_path)),
            Err(err) => {
                let _ = std::fs::remove_file(&bindings_path);
                Err(err)
            }
        }
    }

    pub async fn active_client(&self) -> Result<Arc<SteamKitBrokerClient>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SteamError::BrokerUnavailable("managed Steam broker is shutting down".into()));
        }
        {
            let guard = self.current.read().await;
            if let Some(client) = guard.as_ref() {
                if client.is_available() {
                    return Ok(client.clone());
                }
            }
        }
        let _respawn_guard = self.respawn_lock.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(SteamError::BrokerUnavailable("managed Steam broker is shutting down".into()));
        }
        {
            let guard = self.current.read().await;
            if let Some(client) = guard.as_ref() {
                if client.is_available() {
                    return Ok(client.clone());
                }
            }
        }
        {
            let last = self.last_respawn.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ts) = *last {
                if ts.elapsed() < Self::RESPAWN_COOLDOWN {
                    return Err(SteamError::BrokerUnavailable(
                        "Steam broker respawn cooling down after recent crash".into(),
                    ));
                }
            }
        }
        let old = self.current.write().await.take();
        if let Some(old_client) = old {
            let _ = tokio::time::timeout(Duration::from_secs(3), old_client.shutdown()).await;
        }
        *self.last_respawn.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now());
        eprintln!("[steam-broker-watchdog] SteamKitProbe exited unexpectedly; respawning shared broker");
        let fresh = Arc::new(
            Self::spawn_fresh(
                &self.helper_exe,
                &self.bindings_dir,
                &self.bindings_json,
                self.require_account_network,
                self.request_timeout,
            )
            .await?,
        );
        if self.closed.load(Ordering::Acquire) {
            let _ = tokio::time::timeout(Duration::from_secs(3), fresh.shutdown()).await;
            return Err(SteamError::BrokerUnavailable(
                "managed Steam broker is shutting down".into(),
            ));
        }
        *self.current.write().await = Some(fresh.clone());
        Ok(fresh)
    }

    pub async fn subscribe_disconnects(&self) -> Option<tokio::sync::broadcast::Receiver<SteamDisconnectEvent>> {
        self.current.read().await.as_ref().map(|c| c.subscribe_disconnects())
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        let _respawn_guard = self.respawn_lock.lock().await;
        let old = self.current.write().await.take();
        if let Some(client) = old {
            let _ = client.shutdown().await;
        }
        Ok(())
    }
}

impl SteamSessionProvider for ManagedSteamBroker {
    fn session_state(&self, steam_id: &str) -> SteamSessionState {
        match self.current.try_read().ok().and_then(|g| g.clone()) {
            Some(c) => c.session_state(steam_id),
            None => SteamSessionState::Unavailable,
        }
    }

    fn session_generation(&self, steam_id: &str) -> Option<String> {
        self.current
            .try_read()
            .ok()
            .and_then(|g| g.clone())
            .and_then(|c| c.session_generation(steam_id))
    }

    fn validate_route(&self, proxy: &ProxySpec, loopback_test: bool) -> Result<()> {
        match self.current.try_read().ok().and_then(|g| g.clone()) {
            Some(c) => c.validate_route(proxy, loopback_test),
            None => Ok(()),
        }
    }

    fn shutdown_provisioner(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { self.shutdown().await })
    }

    fn status<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamStatusResult>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.status(steam_id).await
        })
    }

    fn connect<'a>(&'a self, req: &'a SteamConnectRequest) -> BoxFuture<'a, Result<SteamConnectResult>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.connect(req).await
        })
    }

    fn auth_session_ticket<'a>(
        &'a self,
        steam_id: &'a str,
        lease: &'a str,
    ) -> BoxFuture<'a, Result<SteamTicketResult>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.auth_session_ticket(steam_id, lease).await
        })
    }

    fn release_ticket<'a>(&'a self, steam_id: &'a str, lease: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.release_ticket(steam_id, lease).await
        })
    }

    fn disconnect<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Some(client) = self.current.read().await.clone() else {
                return Ok(());
            };
            if !client.is_available() {
                return Ok(());
            }
            client.disconnect(steam_id).await
        })
    }

    fn submit_guard_code<'a>(&'a self, req: &'a SubmitGuardRequest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.submit_guard_code(req).await
        })
    }

    fn set_game_presence<'a>(&'a self, steam_id: &'a str, playing: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.set_game_presence(steam_id, playing).await
        })
    }

    fn web_cookies<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<SteamWebCookies>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.web_cookies(steam_id).await
        })
    }

    fn inventory_details<'a>(&'a self, steam_id: &'a str) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            let client = self.active_client().await?;
            client.inventory_details(steam_id).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_steam_provider_tracks_rate_limit_and_leases() {
        let mock = MockSteamSessionProvider::new();
        mock.inject_rate_limit_tickets("76561190000000001", 1);
        let err = mock
            .auth_session_ticket("76561190000000001", "lease-1")
            .await
            .unwrap_err();
        assert!(matches!(err, SteamError::RateLimitExceeded));

        let ok = mock
            .auth_session_ticket("76561190000000001", "lease-2")
            .await
            .unwrap();
        assert_eq!(ok.ticket_bytes, FIXTURE_TICKET);
        mock.release_ticket("76561190000000001", "lease-2")
            .await
            .unwrap();
        assert_eq!(mock.counters().1, 2);
        assert_eq!(mock.counters().2, 1);
    }

    #[test]
    fn credential_fields_require_valid_local_fixture_shapes() {
        assert!(validate_account_name("bad account").is_err());
        assert!(validate_account_name("").is_err());
        validate_account_name("valid_User_01").unwrap();
        assert!(validate_cm_endpoint("steam-cm").is_err());
        assert!(validate_cm_endpoint("cmp1-ORD1.steamserver.net:443").is_err());
        assert!(validate_cm_endpoint("ext1-hkg1.steamserver.net:27018").is_err());
        assert!(validate_cm_endpoint("foo1-hkg1.steamserver.net:443").is_err());
        validate_cm_endpoint("cmp1-ord1.steamserver.net:443").unwrap();
        validate_cm_endpoint("ext1-hkg1.steamserver.net:443").unwrap();
        validate_cm_endpoint("ext2-sgp1.steamserver.net:443").unwrap();
    }

    #[test]
    fn build_web_cookies_fails_closed_on_empty_or_malformed_token() {
        let sid = "76561190000000001";
        assert!(build_web_cookies_from_token(sid, None, "g1".into(), 1).is_err());
        assert!(build_web_cookies_from_token(sid, Some(""), "g1".into(), 1).is_err());
        assert!(build_web_cookies_from_token(sid, Some("   "), "g1".into(), 1).is_err());
        assert!(build_web_cookies_from_token(sid, Some("tok;evil=1"), "g1".into(), 1).is_err());
        assert!(build_web_cookies_from_token(sid, Some("tok\r\nX: 1"), "g1".into(), 1).is_err());

        let ok = build_web_cookies_from_token(sid, Some("eyJ.test.jwt"), "gen-7".into(), 4)
            .expect("valid token must succeed");
        assert_eq!(ok.steam_login_secure, format!("{sid}%7C%7CeyJ.test.jwt"));
        assert!(ok.cookies_header.contains("sessionid="));
        assert_eq!(ok.session_generation, "gen-7");
        assert_eq!(ok.network_revision, 4);
    }

    #[test]
    fn steam_guard_totp_generates_deterministic_5_char_code() {
        let secret = base64::engine::general_purpose::STANDARD.encode(b"12345678901234567890");
        let code = generate_steam_guard_totp(&secret, 1_700_000_000).unwrap();
        assert_eq!(code.len(), 5);
        assert!(code.bytes().all(|b| b"23456789BCDFGHJKMNPQRTVWXY".contains(&b)));
        // Same 30s bucket produces identical code
        assert_eq!(
            generate_steam_guard_totp(&secret, 1_700_000_005).unwrap(),
            code
        );
        assert!(generate_steam_guard_totp("", 1_700_000_000).is_err());
        assert!(generate_steam_guard_totp("!!!not-b64!!!", 1_700_000_000).is_err());
    }
}
