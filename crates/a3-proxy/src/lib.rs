use std::collections::HashMap;
use std::net::Ipv6Addr;
use std::sync::Arc;
use std::time::Duration;

use reqwest::dns::{Name, Resolve, Resolving};
use reqwest::header::{HeaderMap, HOST, PROXY_AUTHORIZATION, UPGRADE};
use reqwest::{Client, Method, Response};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use url::Url;

pub mod bridge;
pub mod clash;
pub mod network_store;
pub mod probe;
pub mod raw_http1;
pub use bridge::{allowed_account_target, AccountLocalProxy, LocalProxyBridge};
pub use raw_http1::{AsyncStream, RawHttpResponse};

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("invalid proxy configuration: {0}")]
    InvalidConfig(String),
    #[error("account-network store conflict: {0}")]
    Conflict(String),
    #[error("HTTP client build error: {0}")]
    ClientBuild(#[from] reqwest::Error),
    #[error("HTTP request error: {0}")]
    Request(#[source] reqwest::Error),
    #[error("unknown proxy profile id: {0}")]
    UnknownProfile(String),
    #[error("OFFLINE_HTTP_DIRECT_REQUIRED")]
    DirectRequired,
    #[error("INVALID_ENDPOINT")]
    InvalidEndpoint,
    #[error("OFFLINE_HTTP_INVALID_REQUEST")]
    InvalidRequest,
    #[error("HTTP request timed out")]
    Timeout,
    #[error("raw HTTP pre-dispatch transport error (0 request bytes written): {0}")]
    PreDispatchIo(String),
    #[error("raw HTTP transport I/O error: {0}")]
    RawIo(String),
    #[error("raw HTTP response body read error (HTTP {status}): {detail}")]
    RawResponseIo {
        status: u16,
        retry_after: Option<String>,
        too_large: bool,
        detail: String,
    },
}

pub type Result<T> = std::result::Result<T, ProxyError>;

impl ProxyError {
    /// Returns `true` ONLY when `reqwest::Error::is_connect()` is true, proving
    /// TCP/TLS/proxy CONNECT handshake failed before any HTTP request bytes were sent.
    /// Timeouts, mid-response disconnects, partial reads, and other errors strictly return `false`.
    pub fn is_connect_before_send(&self) -> bool {
        matches!(self, ProxyError::Request(e) if e.is_connect())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ProxySpec {
    Direct,
    ProxyUrl { url: String },
}

impl Default for ProxySpec {
    fn default() -> Self {
        Self::Direct
    }
}

impl ProxySpec {
    /// Fixture HTTP is always sent directly to a loopback listener.
    pub fn is_local_test_route(&self) -> bool {
        matches!(self, Self::Direct)
    }

    /// Parses an explicit proxy string (`"direct"` -> Direct, or `http://`, `https://`, `socks5://`, `socks5h://`).
    /// Never silently falls back to direct when configuration is missing, blank, or invalid.
    pub fn parse(raw: Option<&str>) -> Result<Self> {
        let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(ProxyError::InvalidConfig(
                "missing or empty proxy configuration; explicit \"direct\" or proxy URL required".into(),
            ));
        };
        if trimmed.eq_ignore_ascii_case("direct") {
            return Ok(Self::Direct);
        }
        let parsed = Url::parse(trimmed)
            .map_err(|e| ProxyError::InvalidConfig(format!("malformed proxy URL: {e}")))?;
        match parsed.scheme() {
            "http" | "socks5" | "socks5h" => {}
            other => {
                return Err(ProxyError::InvalidConfig(format!(
                    "unsupported proxy scheme {other:?}"
                )));
            }
        }
        if parsed.host_str().is_none() || parsed.port().is_none() {
            return Err(ProxyError::InvalidConfig(
                "proxy URL must specify host and port".into(),
            ));
        }
        Ok(Self::ProxyUrl {
            url: parsed.to_string(),
        })
    }

    /// Parses an account proxy binding JSON value (`"direct"`, URL string, or `{ mode, url/proxyUrl }`).
    /// Fails closed on null, missing mode/url, or invalid URLs.
    pub fn from_account_proxy_binding(val: &Value) -> Result<Self> {
        match val {
            Value::String(s) => Self::parse(Some(s)),
            Value::Object(map) => {
                if let Some(mode) = map.get("mode").and_then(Value::as_str) {
                    if mode.trim().eq_ignore_ascii_case("direct") {
                        return Ok(Self::Direct);
                    }
                    if let Some(url_val) = map.get("url").or_else(|| map.get("proxyUrl")).and_then(Value::as_str) {
                        return Self::parse(Some(url_val));
                    }
                    return Err(ProxyError::InvalidConfig(format!(
                        "proxy mode {mode:?} missing proxy url"
                    )));
                }
                let url_val = map
                    .get("url")
                    .or_else(|| map.get("proxyUrl"))
                    .and_then(Value::as_str);
                Self::parse(url_val)
            }
            _ => Err(ProxyError::InvalidConfig(
                "proxy binding must be an explicit string or object".into(),
            )),
        }
    }

    /// Redacted display string safe for logs and UI status (never reveals credentials).
    pub fn redacted_label(&self) -> String {
        match self {
            Self::Direct => "direct".to_string(),
            Self::ProxyUrl { url } => match Url::parse(url) {
                Ok(u) => {
                    let scheme = u.scheme();
                    let host = u.host_str().unwrap_or("?");
                    let port = u.port().unwrap_or(0);
                    format!("{scheme}://{host}:{port}")
                }
                Err(_) => "invalid-proxy".to_string(),
            },
        }
    }
}

/// Parse the literal authority before URL normalization. Browsers and URL parsers
/// accept aliases such as 127.1 and 0x7f000001, which are unsuitable fixture inputs.
pub fn parse_loopback_http_url(raw: &str) -> Option<Url> {
    if raw.bytes().any(|byte| byte.is_ascii_control() || byte == b'\\') {
        return None;
    }
    let authority = raw.strip_prefix("http://")?.split(['/', '?', '#']).next()?;
    let port_suffix = if let Some(ip_and_suffix) = authority.strip_prefix('[') {
        let (host, suffix) = ip_and_suffix.split_once(']')?;
        if host.parse::<Ipv6Addr>().ok()? != Ipv6Addr::LOCALHOST {
            return None;
        }
        suffix
    } else {
        authority.strip_prefix("127.0.0.1")?
    };
    if !port_suffix.is_empty() && port_suffix.strip_prefix(':')?.parse::<u16>().ok()? == 0 {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    url.fragment().is_none().then_some(url)
}

struct RejectDns;

impl Resolve for RejectDns {
    fn resolve(&self, _name: Name) -> Resolving {
        Box::pin(async {
            Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "offline HTTP only accepts literal loopback addresses").into())
        })
    }
}

/// HTTP transport for one account. Supports both isolated loopback-only fixtures
/// (`loopback_only == true`) and formal per-account proxy routing (`loopback_only == false`).
#[derive(Clone)]
pub struct AccountHttpClient {
    client: Client,
    spec: ProxySpec,
    request_timeout: Duration,
    loopback_only: bool,
}

impl std::fmt::Debug for AccountHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountHttpClient")
            .field("proxy", &self.spec.redacted_label())
            .field("loopback_only", &self.loopback_only)
            .finish()
    }
}

fn normalized_reqwest_proxy_url(raw: &str) -> Result<String> {
    let parsed = Url::parse(raw)
        .map_err(|e| ProxyError::InvalidConfig(format!("malformed proxy URL: {e}")))?;
    if parsed.scheme() == "socks5" {
        // Force remote DNS resolution (socks5h://) so account targets never leak to local DNS.
        let mut upgraded = parsed.clone();
        upgraded
            .set_scheme("socks5h")
            .map_err(|_| ProxyError::InvalidConfig("failed to upgrade socks5 to socks5h".into()))?;
        return Ok(upgraded.to_string());
    }
    Ok(parsed.to_string())
}

pub fn parse_loopback_ws_url(raw: &str) -> Option<Url> {
    if raw.bytes().any(|byte| byte.is_ascii_control() || byte == b'\\') {
        return None;
    }
    let authority = raw.strip_prefix("ws://")?.split(['/', '?', '#']).next()?;
    let port_suffix = if let Some(ip_and_suffix) = authority.strip_prefix('[') {
        let (host, suffix) = ip_and_suffix.split_once(']')?;
        if host.parse::<Ipv6Addr>().ok()? != Ipv6Addr::LOCALHOST {
            return None;
        }
        suffix
    } else {
        authority.strip_prefix("127.0.0.1")?
    };
    if !port_suffix.is_empty() && port_suffix.strip_prefix(':')?.parse::<u16>().ok()? == 0 {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    url.fragment().is_none().then_some(url)
}

pub(crate) fn parse_formal_wss_url(raw: &str) -> Option<Url> {
    if raw.bytes().any(|byte| byte.is_ascii_control() || byte == b'\\') {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "wss"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let port = url.port_or_known_default().unwrap_or(443);
    if !allowed_account_target(host, port) {
        return None;
    }
    Some(url)
}

pub(crate) fn parse_formal_https_url(raw: &str) -> Option<Url> {
    if raw.bytes().any(|byte| byte.is_ascii_control() || byte == b'\\') {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let port = url.port_or_known_default().unwrap_or(443);
    if !allowed_account_target(host, port)
        && !matches!(host, "open.er-api.com")
    {
        return None;
    }
    Some(url)
}

impl AccountHttpClient {
    /// Isolated loopback-only HTTP client (rejects non-direct proxy specs and non-loopback URLs).
    pub fn new(spec: ProxySpec, request_timeout: Duration) -> Result<Self> {
        if !spec.is_local_test_route() {
            return Err(ProxyError::DirectRequired);
        }
        let client = Client::builder()
            .no_proxy()
            .dns_resolver(Arc::new(RejectDns))
            .pool_max_idle_per_host(2)
            // Keep-alive across 30s-60s reconcile cycles to avoid redundant TLS handshakes,
            // paired with 30s TCP keepalive probes to catch half-open NAT sockets before writes.
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Some(Duration::from_secs(30)))
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(15))
            .timeout(request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self {
            client,
            spec,
            request_timeout,
            loopback_only: true,
        })
    }

    /// Formal per-account HTTP client supporting Direct, HTTP CONNECT, and SOCKS5H (remote DNS).
    /// Environment proxies (`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`) are always ignored.
    pub fn new_formal(
        spec: ProxySpec,
        request_timeout: Duration,
        allow_loopback_http: bool,
    ) -> Result<Self> {
        if allow_loopback_http {
            return Self::new(spec, request_timeout);
        }
        let mut builder = Client::builder()
            .no_proxy()
            .http1_only()
            .pool_max_idle_per_host(2)
            // Keep-alive across 30s-60s reconcile cycles to avoid redundant TLS handshakes,
            // paired with 30s TCP keepalive probes to catch half-open NAT sockets before writes.
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Some(Duration::from_secs(30)))
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(15))
            .timeout(request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never());
        if let ProxySpec::ProxyUrl { ref url } = spec {
            let proxy_url = normalized_reqwest_proxy_url(url)?;
            builder = builder.proxy(reqwest::Proxy::all(&proxy_url)?);
        }
        let client = builder.build()?;
        Ok(Self {
            client,
            spec,
            request_timeout,
            loopback_only: false,
        })
    }

    pub fn direct(request_timeout: Duration) -> Result<Self> {
        Self::new(ProxySpec::Direct, request_timeout)
    }

    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    pub async fn request_raw(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<RawHttpResponse> {
        let body_opt = if body.is_empty() { None } else { Some(body) };
        raw_http1::request_raw(
            &self.spec,
            method,
            url,
            headers,
            body_opt,
            self.request_timeout,
            self.loopback_only,
        )
        .await
    }

    pub async fn request(
        &self,
        method: Method,
        url: &str,
        headers: HeaderMap,
        body: &[u8],
    ) -> Result<Response> {
        self.request_with_timeout(method, url, headers, body, None)
            .await
    }

    pub async fn request_with_timeout(
        &self,
        method: Method,
        url: &str,
        headers: HeaderMap,
        body: &[u8],
        timeout_override: Option<Duration>,
    ) -> Result<Response> {
        let url = if self.loopback_only {
            parse_loopback_http_url(url).ok_or(ProxyError::InvalidEndpoint)?
        } else {
            parse_formal_https_url(url)
                .or_else(|| parse_loopback_http_url(url))
                .ok_or(ProxyError::InvalidEndpoint)?
        };
        if !matches!(
            method,
            Method::GET | Method::POST | Method::PATCH | Method::DELETE
        )
            || headers.contains_key(HOST)
            || headers.contains_key(PROXY_AUTHORIZATION)
            || headers.contains_key("proxy-connection")
            || headers.contains_key(UPGRADE)
        {
            return Err(ProxyError::InvalidRequest);
        }
        let mut request = self.client.request(method.clone(), url).headers(headers);
        if let Some(t) = timeout_override {
            request = request.timeout(t);
        }
        if !body.is_empty() || matches!(method, Method::POST | Method::PATCH) {
            request = request.body(body.to_vec());
        }
        request.send().await.map_err(ProxyError::Request)
    }

    /// Opens a raw TCP or TLS transport stream for an allowlisted WebSocket endpoint (`wss://` in
    /// formal mode, or `ws://127.0.0.1` in loopback/test mode) using this account's exact proxy
    /// tunnel (Direct / HTTP CONNECT / SOCKS5H remote DNS).
    pub async fn open_websocket_stream(
        &self,
        url: &str,
        allow_loopback_override: bool,
    ) -> Result<Box<dyn AsyncStream>> {
        let parsed = if self.loopback_only || allow_loopback_override {
            parse_loopback_ws_url(url)
                .or_else(|| (!self.loopback_only).then(|| parse_formal_wss_url(url)).flatten())
                .ok_or(ProxyError::InvalidEndpoint)?
        } else {
            parse_formal_wss_url(url).ok_or(ProxyError::InvalidEndpoint)?
        };
        let connect_timeout = Duration::from_secs(15);
        tokio::time::timeout(
            connect_timeout,
            raw_http1::open_transport_stream(&self.spec, &parsed),
        )
        .await
        .map_err(|_| ProxyError::Timeout)?
    }

    pub fn spec(&self) -> &ProxySpec {
        &self.spec
    }

    pub fn redacted_label(&self) -> String {
        self.spec.redacted_label()
    }
}

/// Registry holding isolated `AccountHttpClient` instances keyed by `steam_id` so two accounts
/// never share connection pools or proxy credentials.
#[derive(Debug, Default)]
pub struct ProxyPoolRegistry {
    clients: HashMap<String, AccountHttpClient>,
}

impl ProxyPoolRegistry {
    pub fn new() -> Self {
        Self {
            clients: HashMap::new(),
        }
    }

    pub fn register(
        &mut self,
        steam_id: impl Into<String>,
        spec: ProxySpec,
        timeout: Duration,
    ) -> Result<&AccountHttpClient> {
        let sid = steam_id.into();
        let client = AccountHttpClient::new(spec, timeout)?;
        self.clients.insert(sid.clone(), client);
        Ok(&self.clients[&sid])
    }

    pub fn get(&self, steam_id: &str) -> Result<&AccountHttpClient> {
        self.clients
            .get(steam_id)
            .ok_or_else(|| ProxyError::UnknownProfile(steam_id.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_direct_and_socks_and_redacts_credentials() {
        assert_eq!(ProxySpec::parse(Some("direct")).unwrap(), ProxySpec::Direct);
        assert_eq!(ProxySpec::parse(Some(" DIRECT ")).unwrap(), ProxySpec::Direct);
        assert_eq!(
            ProxySpec::from_account_proxy_binding(&serde_json::json!({ "mode": "direct" })).unwrap(),
            ProxySpec::Direct
        );
        assert_eq!(
            ProxySpec::from_account_proxy_binding(&serde_json::json!({ "url": "http://127.0.0.1:18080" })).unwrap(),
            ProxySpec::ProxyUrl { url: "http://127.0.0.1:18080/".to_string() }
        );

        let socks = ProxySpec::parse(Some("socks5h://user99:secretPass@127.0.0.1:1080")).unwrap();
        assert_eq!(socks.redacted_label(), "socks5h://127.0.0.1:1080");
        assert!(matches!(
            AccountHttpClient::new(socks, Duration::from_secs(10)),
            Err(ProxyError::DirectRequired)
        ));
    }

    #[test]
    fn rejects_invalid_or_missing_port_fail_closed() {
        assert!(ProxySpec::parse(None).is_err());
        assert!(ProxySpec::parse(Some("  ")).is_err());
        assert!(ProxySpec::from_account_proxy_binding(&serde_json::json!(null)).is_err());
        assert!(ProxySpec::from_account_proxy_binding(&serde_json::json!({})).is_err());
        assert!(ProxySpec::parse(Some("ftp://127.0.0.1:21")).is_err());
        assert!(ProxySpec::parse(Some("http://127.0.0.1")).is_err());
        assert!(ProxySpec::parse(Some("not a url")).is_err());
    }

    #[test]
    fn only_registers_direct_clients() {
        let mut reg = ProxyPoolRegistry::new();
        reg.register(
            "76561190000000001",
            ProxySpec::Direct,
            Duration::from_secs(5),
        )
        .unwrap();
        let rejected = reg.register(
            "76561190000000002",
            ProxySpec::parse(Some("http://127.0.0.1:18002")).unwrap(),
            Duration::from_secs(5),
        );
        assert!(matches!(rejected, Err(ProxyError::DirectRequired)));
        assert!(reg.get("76561190000000001").is_ok());
        assert!(reg.get("76561190000000002").is_err());
    }

    #[test]
    fn fixture_endpoint_requires_a_literal_loopback_authority() {
        for allowed in [
            "http://127.0.0.1:1234/fixture",
            "http://[::1]:1234/fixture",
            "http://[0:0:0:0:0:0:0:1]:1234/fixture",
        ] {
            assert!(parse_loopback_http_url(allowed).is_some(), "{allowed}");
        }
        for denied in [
            "https://127.0.0.1:1234",
            "http://localhost:1234",
            "http://127.1:1234",
            "http://127.0.0.1.:1234",
            "http://2130706433:1234",
            "http://0x7f000001:1234",
            "http://0177.0.0.1:1234",
            "http://[::ffff:127.0.0.1]:1234",
            "http://127.0.0.1:0",
            "http://127.0.0.1.example.test:1234",
            "http://127.0.0.1@localhost:1234",
            "http://@127.0.0.1:1234",
            "http://127.0.0.1:1234/#section",
            "http://api.thebackend.io",
            "http://127.0.0.1\\@localhost:1234",
            "http://127.0.0.1:\t1234",
            "http:///127.0.0.1:1234",
        ] {
            assert!(parse_loopback_http_url(denied).is_none(), "{denied}");
        }
    }

    #[test]
    fn ignores_environment_proxies_and_keeps_redirects_as_responses() {
        const VAR: &str = "TBH_HTTP_POLICY_TEST_CHILD";
        if std::env::var_os(VAR).is_none() {
            let trap = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let proxy = format!("http://{}", trap.local_addr().unwrap());
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::ignores_environment_proxies_and_keeps_redirects_as_responses", "--nocapture"])
                .env(VAR, "1")
                .env("HTTP_PROXY", &proxy)
                .env("HTTPS_PROXY", &proxy)
                .env("ALL_PROXY", &proxy)
                .env("NO_PROXY", "")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            trap.set_nonblocking(true).unwrap();
            assert_eq!(trap.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let listen = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/fixture", listen.local_addr().unwrap());
            let redirected_uri = format!("http://{}/redirected", target.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listen.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                assert!(request.starts_with(b"GET /fixture HTTP/1.1"));
                stream.write_all(format!(
                    "HTTP/1.1 302 Found\r\nLocation: {redirected_uri}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                ).as_bytes()).await.unwrap();
            });
            let client = AccountHttpClient::direct(Duration::from_secs(2)).unwrap();
            let mut headers = HeaderMap::new();
            headers.insert(HOST, "api.thebackend.io".parse().unwrap());
            assert!(matches!(
                client.request(Method::GET, &url, headers, &[]).await,
                Err(ProxyError::InvalidRequest)
            ));
            assert!(matches!(
                client.request(Method::CONNECT, &url, HeaderMap::new(), &[]).await,
                Err(ProxyError::InvalidRequest)
            ));
            let result = client.request(Method::GET, &url, HeaderMap::new(), &[]).await.unwrap();
            assert_eq!(result.status(), reqwest::StatusCode::FOUND);
            server.await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(100), target.accept()).await.is_err());
        });
    }

    #[tokio::test]
    async fn is_connect_before_send_distinguishes_connect_failure_from_timeout_and_reset() {
        // 1. Non-request variants must return false.
        assert!(!ProxyError::Timeout.is_connect_before_send());
        assert!(!ProxyError::InvalidRequest.is_connect_before_send());
        assert!(!ProxyError::RawIo("reset".into()).is_connect_before_send());

        // 2. Refused connection on closed loopback port -> is_connect_before_send() == true.
        // Windows loopback SYN-retry takes ~1-2s before WSAECONNREFUSED, so use a 5s timeout here.
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let connect_client = AccountHttpClient::direct(Duration::from_secs(5)).unwrap();
        let err_conn = connect_client
            .request(Method::GET, &format!("http://{closed_addr}/probe"), HeaderMap::new(), &[])
            .await
            .unwrap_err();
        assert!(
            err_conn.is_connect_before_send(),
            "expected connect-before-send for closed port, got: {err_conn}"
        );

        let client = AccountHttpClient::direct(Duration::from_millis(400)).unwrap();

        // 3. Accepted socket that stalls past request timeout -> is_connect_before_send() == false.
        let hang_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_addr = hang_listener.local_addr().unwrap();
        let hang_srv = tokio::spawn(async move {
            let (_stream, _) = hang_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let err_timeout = client
            .request(Method::GET, &format!("http://{hang_addr}/slow"), HeaderMap::new(), &[])
            .await
            .unwrap_err();
        assert!(
            !err_timeout.is_connect_before_send(),
            "timeout after connect MUST NOT be classified as connect-before-send: {err_timeout}"
        );
        hang_srv.abort();

        // 4. Accepted socket that reads request and drops without response -> is_connect_before_send() == false.
        let drop_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let drop_addr = drop_listener.local_addr().unwrap();
        let drop_srv = tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let (mut stream, _) = drop_listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf).await;
            drop(stream);
        });
        let err_drop = client
            .request(Method::POST, &format!("http://{drop_addr}/drop"), HeaderMap::new(), b"{}")
            .await
            .unwrap_err();
        assert!(
            !err_drop.is_connect_before_send(),
            "post-send connection drop MUST NOT be classified as connect-before-send: {err_drop}"
        );
        let _ = drop_srv.await;
    }
}
