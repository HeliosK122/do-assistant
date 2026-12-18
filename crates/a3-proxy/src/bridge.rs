use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;
use url::Url;

use crate::{ProxyError, ProxySpec, Result};

const BRIDGE_USERNAME: &str = "wog";
const MAX_BRIDGE_CONNECTIONS: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_HEADER_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetPolicy {
    AccountAllowlist,
    BackendOnly,
    LoopbackTest,
}

/// Local loopback proxy endpoint exposed to `SessionBroker` (`AccountNetworkProfile.LocalProxy`).
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountLocalProxy {
    pub uri: String,
    pub username: String,
    pub password: String,
}

impl Drop for AccountLocalProxy {
    fn drop(&mut self) {
        self.password.clear();
    }
}

impl std::fmt::Debug for AccountLocalProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountLocalProxy")
            .field("uri", &self.uri)
            .field("username", &self.username)
            .finish()
    }
}

#[derive(Clone)]
enum UpstreamProtocol {
    HttpConnect,
    Socks5,
}

#[derive(Clone)]
struct UpstreamEndpoint {
    protocol: UpstreamProtocol,
    host: String,
    port: u16,
    username: String,
    password: String,
}

impl UpstreamEndpoint {
    fn from_proxy_spec(spec: &ProxySpec) -> Result<Self> {
        let ProxySpec::ProxyUrl { url } = spec else {
            return Err(ProxyError::InvalidConfig(
                "local proxy bridge requires an upstream proxy URL".into(),
            ));
        };
        let parsed = Url::parse(url)
            .map_err(|e| ProxyError::InvalidConfig(format!("invalid upstream proxy URL: {e}")))?;
        let protocol = match parsed.scheme() {
            "http" => UpstreamProtocol::HttpConnect,
            "socks5" | "socks5h" => UpstreamProtocol::Socks5,
            other => {
                return Err(ProxyError::InvalidConfig(format!(
                    "unsupported upstream bridge protocol {other:?}"
                )));
            }
        };
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| ProxyError::InvalidConfig("upstream proxy missing host".into()))?
            .to_string();
        let port = parsed
            .port()
            .filter(|&p| p > 0)
            .ok_or_else(|| ProxyError::InvalidConfig("upstream proxy missing port".into()))?;
        let username = percent_decode(parsed.username())?;
        let password = match parsed.password() {
            Some(p) => percent_decode(p)?,
            None => String::new(),
        };
        Ok(Self {
            protocol,
            host,
            port,
            username,
            password,
        })
    }
}

fn percent_decode(raw: &str) -> Result<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push(((h << 4) | l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out)
        .map_err(|_| ProxyError::InvalidConfig("non-UTF-8 proxy credential".into()))
}

fn is_valid_steam_cm_host(host: &str) -> bool {
    let Some(rest) = host
        .strip_prefix("cmp")
        .or_else(|| host.strip_prefix("ext"))
        .and_then(|s| s.strip_suffix(".steamserver.net"))
    else {
        return false;
    };
    let Some((digits, region)) = rest.split_once('-') else {
        return false;
    };
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

/// Strict game-backend allowlist for the sandboxed Dungekon Online worker (`TargetPolicy::BackendOnly`).
/// Blocks Steam Community / Steam CM / arbitrary hosts while permitting official DKO backends on 443.
pub fn allowed_game_backend_target(host: &str, port: u16) -> bool {
    port == 443
        && (host == "api.dungekon.com"
            || host == "dungekon-steam-server-production.up.railway.app"
            || host == "dungekon-server-production.up.railway.app")
}

/// Target allowlist for supported game backends + Steam hosts (443, plus Steam CM WS ports 27000..=27100).
pub fn allowed_account_target(host: &str, port: u16) -> bool {
    if is_valid_steam_cm_host(host) {
        return port == 443 || (27000..=27100).contains(&port);
    }
    if allowed_game_backend_target(host, port) {
        return true;
    }
    if port == 443 {
        return matches!(
            host,
            "api.steampowered.com"
                | "steamcommunity.com"
                | "store.steampowered.com"
                | "login.steampowered.com"
                | "checkout.steampowered.com"
                | "api.ipify.org"
        );
    }
    false
}

/// Authenticated loopback HTTP CONNECT bridge for one account's immutable upstream proxy.
/// Target hostnames are always forwarded to the upstream proxy (remote DNS via HTTP CONNECT or SOCKS5 ATYP=0x03).
pub struct LocalProxyBridge {
    proxy: AccountLocalProxy,
    closed: Arc<AtomicBool>,
    shutdown_tx: watch::Sender<bool>,
    conn_sem: Arc<Semaphore>,
    max_connections: usize,
    handshake_errors: Arc<AtomicUsize>,
    tunnel_errors: Arc<AtomicUsize>,
    task: Option<JoinHandle<()>>,
}

impl LocalProxyBridge {
    pub async fn start(spec: &ProxySpec) -> Result<Self> {
        Self::start_with_policy(spec, TargetPolicy::AccountAllowlist, MAX_BRIDGE_CONNECTIONS).await
    }

    /// Starts a bridge restricted strictly to registered game backends on 443 for sandboxed game workers.
    pub async fn start_backend_only(spec: &ProxySpec) -> Result<Self> {
        Self::start_with_policy(spec, TargetPolicy::BackendOnly, MAX_BRIDGE_CONNECTIONS).await
    }

    /// Starts a bridge that also accepts `127.0.0.1` targets for local integration tests.
    pub async fn start_for_loopback_test(spec: &ProxySpec) -> Result<Self> {
        Self::start_with_policy(spec, TargetPolicy::LoopbackTest, MAX_BRIDGE_CONNECTIONS).await
    }

    #[cfg(test)]
    async fn start_for_loopback_test_with_limit(
        spec: &ProxySpec,
        max_connections: usize,
    ) -> Result<Self> {
        Self::start_with_policy(spec, TargetPolicy::LoopbackTest, max_connections.max(1)).await
    }

    pub fn port(&self) -> u16 {
        Url::parse(&self.proxy.uri)
            .ok()
            .and_then(|u| u.port())
            .unwrap_or(0)
    }

    async fn start_with_policy(
        spec: &ProxySpec,
        policy: TargetPolicy,
        max_connections: usize,
    ) -> Result<Self> {
        let upstream = Arc::new(UpstreamEndpoint::from_proxy_spec(spec)?);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to bind local proxy bridge: {e}")))?;
        let port = listener
            .local_addr()
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to read bridge address: {e}")))?
            .port();

        let mut secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut secret);
        let password = hex::encode(secret);
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD
                .encode(format!("{BRIDGE_USERNAME}:{password}"))
        );

        let proxy = AccountLocalProxy {
            uri: format!("http://127.0.0.1:{port}/"),
            username: BRIDGE_USERNAME.to_string(),
            password,
        };

        let closed = Arc::new(AtomicBool::new(false));
        let (shutdown_tx, mut task_shutdown_rx) = watch::channel(false);
        let conn_sem = Arc::new(Semaphore::new(max_connections));
        let handshake_errors = Arc::new(AtomicUsize::new(0));
        let tunnel_errors = Arc::new(AtomicUsize::new(0));

        let task_closed = closed.clone();
        let task_sem = conn_sem.clone();
        let task_hs_errs = handshake_errors.clone();
        let task_tun_errs = tunnel_errors.clone();
        let expected_auth_bytes = Arc::new(expected_auth.into_bytes());

        let task = tokio::spawn(async move {
            loop {
                if *task_shutdown_rx.borrow() {
                    break;
                }
                tokio::select! {
                    _ = task_shutdown_rx.changed() => {
                        if *task_shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            if task_closed.load(Ordering::Acquire) {
                                break;
                            }
                            continue;
                        };
                        let upstream = upstream.clone();
                        let expected = expected_auth_bytes.clone();
                        let closed = task_closed.clone();
                        let sem = task_sem.clone();
                        let hs_errs = task_hs_errs.clone();
                        let tun_errs = task_tun_errs.clone();
                        let client_shutdown_rx = task_shutdown_rx.clone();
                        tokio::spawn(async move {
                            handle_client(
                                stream,
                                upstream,
                                expected,
                                closed,
                                sem,
                                max_connections,
                                hs_errs,
                                tun_errs,
                                client_shutdown_rx,
                                policy,
                            )
                            .await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            proxy,
            closed,
            shutdown_tx,
            conn_sem,
            max_connections,
            handshake_errors,
            tunnel_errors,
            task: Some(task),
        })
    }

    pub fn local_proxy(&self) -> AccountLocalProxy {
        self.proxy.clone()
    }

    pub fn active_connections(&self) -> usize {
        self.max_connections
            .saturating_sub(self.conn_sem.available_permits())
    }

    pub fn handshake_error_count(&self) -> usize {
        self.handshake_errors.load(Ordering::Acquire)
    }

    pub fn tunnel_error_count(&self) -> usize {
        self.tunnel_errors.load(Ordering::Acquire)
    }

    pub async fn shutdown(&mut self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }
    }
}

impl Drop for LocalProxyBridge {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_client(
    mut client: TcpStream,
    upstream: Arc<UpstreamEndpoint>,
    expected_auth: Arc<Vec<u8>>,
    closed: Arc<AtomicBool>,
    conn_sem: Arc<Semaphore>,
    max_connections: usize,
    handshake_errors: Arc<AtomicUsize>,
    tunnel_errors: Arc<AtomicUsize>,
    mut shutdown_rx: watch::Receiver<bool>,
    policy: TargetPolicy,
) {
    let _ = client.set_nodelay(true);
    let head = match tokio::time::timeout(HANDSHAKE_TIMEOUT, read_http_head(&mut client)).await {
        Ok(Ok(head)) => head,
        Ok(Err(e)) => {
            handshake_errors.fetch_add(1, Ordering::AcqRel);
            eprintln!(
                "[a3-proxy-bridge] handshake_client_read_failed kind={:?} err={e}",
                e.kind()
            );
            return;
        }
        Err(_) => {
            handshake_errors.fetch_add(1, Ordering::AcqRel);
            eprintln!("[a3-proxy-bridge] handshake_client_read_timeout");
            return;
        }
    };
    let head_str = match std::str::from_utf8(&head.header) {
        Ok(s) => s,
        Err(_) => {
            let _ = client
                .write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
                .await;
            return;
        }
    };
    let mut lines = head_str.split("\r\n");
    let Some(request_line) = lines.next() else {
        return;
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let authority = parts.next().unwrap_or("");
    if method != "CONNECT" {
        let _ = client
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nConnection: close\r\n\r\n")
            .await;
        return;
    }

    let mut proxy_auth: Option<&str> = None;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("proxy-authorization") {
                proxy_auth = Some(value.trim());
                break;
            }
        }
    }

    let Some(received_auth) = proxy_auth.filter(|v| !v.is_empty()) else {
        let _ = client
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"WOG\"\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            )
            .await;
        return;
    };

    let auth_ok = received_auth.len() == expected_auth.len()
        && bool::from(received_auth.as_bytes().ct_eq(expected_auth.as_slice()));

    let target = parse_connect_authority(authority);
    let target_allowed = target.as_ref().is_some_and(|(host, port)| match policy {
        TargetPolicy::AccountAllowlist => allowed_account_target(host, *port),
        TargetPolicy::BackendOnly => allowed_game_backend_target(host, *port),
        TargetPolicy::LoopbackTest => {
            allowed_account_target(host, *port) || (host == "127.0.0.1" && *port > 0)
        }
    });

    if closed.load(Ordering::Acquire) || !auth_ok || !target_allowed {
        let _ = client
            .write_all(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n")
            .await;
        return;
    }

    let (target_host, target_port) = target.unwrap();
    // Atomic capacity acquisition via Tokio Semaphore (eliminates load-then-fetch_add TOCTOU race).
    let Ok(_permit) = conn_sem.clone().try_acquire_owned() else {
        handshake_errors.fetch_add(1, Ordering::AcqRel);
        eprintln!(
            "[a3-proxy-bridge] handshake_capacity_rejected target={target_host}:{target_port} max={max_connections}"
        );
        let _ = client
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n")
            .await;
        return;
    };

    let mut remote = match tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        open_upstream_tunnel(&upstream, &target_host, target_port),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(err)) => {
            handshake_errors.fetch_add(1, Ordering::AcqRel);
            eprintln!(
                "[a3-proxy-bridge] handshake_upstream_failed target={target_host}:{target_port} upstream={}:{} kind={:?} err={err}",
                upstream.host,
                upstream.port,
                err.kind()
            );
            let _ = client
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
                .await;
            return;
        }
        Err(_) => {
            handshake_errors.fetch_add(1, Ordering::AcqRel);
            eprintln!(
                "[a3-proxy-bridge] handshake_upstream_timeout target={target_host}:{target_port} upstream={}:{}",
                upstream.host, upstream.port
            );
            let _ = client
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
                .await;
            return;
        }
    };

    if closed.load(Ordering::Acquire) {
        return;
    }

    if let Err(err) = client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
    {
        handshake_errors.fetch_add(1, Ordering::AcqRel);
        eprintln!(
            "[a3-proxy-bridge] handshake_reply_failed target={target_host}:{target_port} kind={:?} err={err}",
            err.kind()
        );
        return;
    }
    if !head.rest.is_empty() {
        if let Err(err) = remote.write_all(&head.rest).await {
            handshake_errors.fetch_add(1, Ordering::AcqRel);
            eprintln!(
                "[a3-proxy-bridge] handshake_initial_forward_failed target={target_host}:{target_port} kind={:?} err={err}",
                err.kind()
            );
            return;
        }
    }

    if *shutdown_rx.borrow() || closed.load(Ordering::Acquire) {
        return;
    }

    tokio::select! {
        _ = async {
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
        } => {}
        copy_res = tokio::io::copy_bidirectional(&mut client, &mut remote) => {
            if let Err(err) = copy_res {
                tunnel_errors.fetch_add(1, Ordering::AcqRel);
                eprintln!(
                    "[a3-proxy-bridge] tunnel_teardown_error target={target_host}:{target_port} kind={:?} err={err}",
                    err.kind()
                );
            }
        }
    }
}

struct HttpHead {
    header: Vec<u8>,
    rest: Vec<u8>,
}

async fn read_http_head(stream: &mut TcpStream) -> std::io::Result<HttpHead> {
    let mut buf = Vec::with_capacity(512);
    let mut tmp = [0u8; 1024];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "EOF before HTTP header end",
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let rest = buf.split_off(pos + 4);
            return Ok(HttpHead { header: buf, rest });
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP header exceeds limit",
            ));
        }
    }
}

fn parse_connect_authority(authority: &str) -> Option<(String, u16)> {
    let (host, port_str) = authority.rsplit_once(':')?;
    if host.is_empty() || host.len() > 253 {
        return None;
    }
    if !host
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
    {
        return None;
    }
    let port: u16 = port_str.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some((host.to_string(), port))
}

async fn open_upstream_tunnel(
    upstream: &UpstreamEndpoint,
    target_host: &str,
    target_port: u16,
) -> std::io::Result<TcpStream> {
    let mut stream = TcpStream::connect((upstream.host.as_str(), upstream.port)).await?;
    let _ = stream.set_nodelay(true);
    match upstream.protocol {
        UpstreamProtocol::HttpConnect => {
            let auth_header = if !upstream.username.is_empty() {
                let encoded = base64::engine::general_purpose::STANDARD
                    .encode(format!("{}:{}", upstream.username, upstream.password));
                format!("Proxy-Authorization: Basic {encoded}\r\n")
            } else {
                String::new()
            };
            let req = format!(
                "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n{auth_header}\r\n"
            );
            stream.write_all(req.as_bytes()).await?;
            let reply = read_http_head(&mut stream).await?;
            let line = reply
                .header
                .split(|&b| b == b'\r')
                .next()
                .and_then(|l| std::str::from_utf8(l).ok())
                .unwrap_or("");
            if !(line.starts_with("HTTP/1.1 200") || line.starts_with("HTTP/1.0 200")) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "upstream HTTP CONNECT rejected tunnel",
                ));
            }
            Ok(stream)
        }
        UpstreamProtocol::Socks5 => {
            let use_auth = !upstream.username.is_empty();
            let greeting = if use_auth { [5u8, 1, 2] } else { [5u8, 1, 0] };
            stream.write_all(&greeting).await?;
            let mut reply = [0u8; 2];
            stream.read_exact(&mut reply).await?;
            let expected_method = if use_auth { 2 } else { 0 };
            if reply[0] != 5 || reply[1] != expected_method {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "SOCKS5 method mismatch",
                ));
            }
            if use_auth {
                let u = upstream.username.as_bytes();
                let p = upstream.password.as_bytes();
                if u.len() > 255 || p.len() > 255 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "SOCKS5 credentials too long",
                    ));
                }
                let mut auth_req = Vec::with_capacity(3 + u.len() + p.len());
                auth_req.push(1);
                auth_req.push(u.len() as u8);
                auth_req.extend_from_slice(u);
                auth_req.push(p.len() as u8);
                auth_req.extend_from_slice(p);
                stream.write_all(&auth_req).await?;
                let mut auth_reply = [0u8; 2];
                stream.read_exact(&mut auth_reply).await?;
                if auth_reply[0] != 1 || auth_reply[1] != 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "SOCKS5 authentication failed",
                    ));
                }
            }

            // Always send ATYP = 0x03 (domain name) so DNS is resolved remotely by the upstream proxy.
            let host_bytes = target_host.as_bytes();
            if host_bytes.len() > 255 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "target host too long",
                ));
            }
            let mut connect_req = Vec::with_capacity(7 + host_bytes.len());
            connect_req.extend_from_slice(&[5, 1, 0, 3, host_bytes.len() as u8]);
            connect_req.extend_from_slice(host_bytes);
            connect_req.extend_from_slice(&target_port.to_be_bytes());
            stream.write_all(&connect_req).await?;

            let mut resp_head = [0u8; 4];
            stream.read_exact(&mut resp_head).await?;
            if resp_head[0] != 5 || resp_head[1] != 0 || resp_head[2] != 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "SOCKS5 upstream rejected CONNECT",
                ));
            }
            let addr_len = match resp_head[3] {
                1 => 4usize,
                4 => 16usize,
                3 => {
                    let mut len_buf = [0u8; 1];
                    stream.read_exact(&mut len_buf).await?;
                    len_buf[0] as usize
                }
                _ => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "invalid SOCKS5 ATYP",
                    ));
                }
            };
            let mut tail = vec![0u8; addr_len + 2];
            stream.read_exact(&mut tail).await?;
            Ok(stream)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlist_matches_steam_and_backend_targets() {
        assert!(allowed_account_target("api.dungekon.com", 443));
        assert!(!allowed_account_target("api.dungekon.com", 80));
        assert!(allowed_game_backend_target("api.dungekon.com", 443));
        assert!(!allowed_game_backend_target("api.dungekon.com", 80));
        assert!(!allowed_game_backend_target("steamcommunity.com", 443));
        assert!(!allowed_account_target("api.thebackend.io", 443));
        assert!(!allowed_account_target("auth.thebackend.io", 443));
        assert!(allowed_account_target("api.steampowered.com", 443));
        assert!(allowed_account_target("cmp1-iad1.steamserver.net", 443));
        assert!(allowed_account_target("ext1-hkg1.steamserver.net", 443));
        assert!(allowed_account_target("ext2-sgp1.steamserver.net", 443));
        assert!(allowed_account_target("ext1-hkg1.steamserver.net", 27018));
        assert!(allowed_account_target("cmp2-fra1.steamserver.net", 27000));
        assert!(allowed_account_target("ext2-sgp1.steamserver.net", 27100));
        assert!(!allowed_account_target("ext1-hkg1.steamserver.net", 26999));
        assert!(!allowed_account_target("ext1-hkg1.steamserver.net", 27101));
        assert!(!allowed_account_target("api.dungekon.com", 27018));
        assert!(!allowed_account_target("cmp1-iad1.steamserver.net", 80));
        assert!(!allowed_account_target("foo1-hkg1.steamserver.net", 443));
        assert!(!allowed_account_target("example.com", 443));
    }

    #[tokio::test]
    async fn bridge_tunnels_http_connect_and_enforces_auth_and_allowlist() {
        // Echo target server
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut s, _) = target.accept().await.unwrap();
            let mut buf = [0u8; 16];
            let n = s.read(&mut buf).await.unwrap();
            s.write_all(&buf[..n]).await.unwrap();
        });

        // Mock upstream HTTP CONNECT proxy requiring auth
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut s, _) = upstream.accept().await.unwrap();
            let head = read_http_head(&mut s).await.unwrap();
            let text = String::from_utf8_lossy(&head.header);
            assert!(text.contains(&format!("CONNECT 127.0.0.1:{target_port}")));
            assert!(text.contains("Proxy-Authorization: Basic "));
            let mut dst = TcpStream::connect(("127.0.0.1", target_port)).await.unwrap();
            s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let _ = tokio::io::copy_bidirectional(&mut s, &mut dst).await;
        });

        let spec = ProxySpec::parse(Some(&format!(
            "http://upuser:uppass@127.0.0.1:{upstream_port}"
        )))
        .unwrap();
        let mut bridge = LocalProxyBridge::start_for_loopback_test(&spec)
            .await
            .unwrap();
        let local = bridge.local_proxy();
        assert!(local.uri.starts_with("http://127.0.0.1:"));
        assert!(local.uri.ends_with('/'));
        assert_eq!(local.username, "wog");
        assert_eq!(local.password.len(), 64);

        let bridge_addr = local
            .uri
            .trim_start_matches("http://")
            .trim_end_matches('/');

        // 1. Missing auth -> 407
        let mut s407 = TcpStream::connect(bridge_addr).await.unwrap();
        s407.write_all(format!("CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\nHost: 127.0.0.1:{target_port}\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let r407 = read_http_head(&mut s407).await.unwrap();
        assert!(String::from_utf8_lossy(&r407.header).starts_with("HTTP/1.1 407"));

        // 2. Wrong password -> 403
        let mut s403 = TcpStream::connect(bridge_addr).await.unwrap();
        let bad = base64::engine::general_purpose::STANDARD.encode("wog:wrong");
        s403.write_all(format!("CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\nProxy-Authorization: Basic {bad}\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let r403 = read_http_head(&mut s403).await.unwrap();
        assert!(String::from_utf8_lossy(&r403.header).starts_with("HTTP/1.1 403"));

        // 3. Valid auth + allowed target -> 200 + echo
        let mut ok_stream = TcpStream::connect(bridge_addr).await.unwrap();
        let good = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", local.username, local.password));
        ok_stream
            .write_all(
                format!(
                    "CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\nProxy-Authorization: Basic {good}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let r200 = read_http_head(&mut ok_stream).await.unwrap();
        assert!(String::from_utf8_lossy(&r200.header).starts_with("HTTP/1.1 200"));
        ok_stream.write_all(b"ping-http").await.unwrap();
        let mut echo = [0u8; 9];
        ok_stream.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"ping-http");

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn bridge_tunnels_socks5_with_remote_domain_atyp_and_auth() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut s, _) = target.accept().await.unwrap();
            let mut buf = [0u8; 16];
            let n = s.read(&mut buf).await.unwrap();
            s.write_all(&buf[..n]).await.unwrap();
        });

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut s, _) = upstream.accept().await.unwrap();
            let mut g = [0u8; 3];
            s.read_exact(&mut g).await.unwrap();
            assert_eq!(g, [5, 1, 2]);
            s.write_all(&[5, 2]).await.unwrap();
            let mut auth_head = [0u8; 2];
            s.read_exact(&mut auth_head).await.unwrap();
            assert_eq!(auth_head[0], 1);
            let mut u = vec![0u8; auth_head[1] as usize];
            s.read_exact(&mut u).await.unwrap();
            let mut plen = [0u8; 1];
            s.read_exact(&mut plen).await.unwrap();
            let mut p = vec![0u8; plen[0] as usize];
            s.read_exact(&mut p).await.unwrap();
            assert_eq!(u, b"socksuser");
            assert_eq!(p, b"sockspass");
            s.write_all(&[1, 0]).await.unwrap();

            let mut req = [0u8; 5];
            s.read_exact(&mut req).await.unwrap();
            assert_eq!(&req[..4], &[5, 1, 0, 3]); // ATYP 0x03 remote DNS
            let mut host = vec![0u8; req[4] as usize];
            s.read_exact(&mut host).await.unwrap();
            let mut port_b = [0u8; 2];
            s.read_exact(&mut port_b).await.unwrap();
            assert_eq!(host, b"127.0.0.1");
            assert_eq!(u16::from_be_bytes(port_b), target_port);

            let mut dst = TcpStream::connect(("127.0.0.1", target_port)).await.unwrap();
            s.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0]).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut s, &mut dst).await;
        });

        let spec = ProxySpec::parse(Some(&format!(
            "socks5h://socksuser:sockspass@127.0.0.1:{upstream_port}"
        )))
        .unwrap();
        let mut bridge = LocalProxyBridge::start_for_loopback_test(&spec)
            .await
            .unwrap();
        let local = bridge.local_proxy();
        let bridge_addr = local
            .uri
            .trim_start_matches("http://")
            .trim_end_matches('/');

        let mut ok_stream = TcpStream::connect(bridge_addr).await.unwrap();
        let good = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", local.username, local.password));
        ok_stream
            .write_all(
                format!(
                    "CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\nProxy-Authorization: Basic {good}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let r200 = read_http_head(&mut ok_stream).await.unwrap();
        assert!(String::from_utf8_lossy(&r200.header).starts_with("HTTP/1.1 200"));
        ok_stream.write_all(b"ping-socks").await.unwrap();
        let mut echo = [0u8; 10];
        ok_stream.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"ping-socks");

        bridge.shutdown().await;
    }

    #[test]
    fn allows_dko_api_over_formal_https_443_only() {
        assert!(allowed_account_target("api.dungekon.com", 443));
        assert!(!allowed_account_target("api.dungekon.com", 80));
        assert!(crate::parse_formal_https_url("https://api.dungekon.com/health").is_some());
        assert!(crate::parse_formal_https_url("https://api.thebackend.io/data/time/v1").is_none());
        assert!(crate::parse_formal_wss_url("wss://cmp1-iad1.steamserver.net/cmsocket/").is_some());
        assert!(crate::parse_formal_wss_url("ws://cmp1-iad1.steamserver.net/cmsocket/").is_none());
    }

    #[tokio::test]
    async fn bridge_enforces_atomic_connection_cap_and_releases_permits() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = target.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 32];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        if s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = upstream.accept().await {
                tokio::spawn(async move {
                    if read_http_head(&mut s).await.is_err() {
                        return;
                    }
                    let Ok(mut dst) = TcpStream::connect(("127.0.0.1", target_port)).await else {
                        return;
                    };
                    if s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut s, &mut dst).await;
                });
            }
        });

        let spec = ProxySpec::parse(Some(&format!("http://127.0.0.1:{upstream_port}"))).unwrap();
        let mut bridge = LocalProxyBridge::start_for_loopback_test_with_limit(&spec, 2)
            .await
            .unwrap();
        let local = bridge.local_proxy();
        let bridge_addr = local
            .uri
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let auth = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", local.username, local.password));
        let connect_req = format!(
            "CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\nProxy-Authorization: Basic {auth}\r\n\r\n"
        );

        // Open 2 tunnels up to cap=2 and keep both open.
        let mut s1 = TcpStream::connect(&bridge_addr).await.unwrap();
        s1.write_all(connect_req.as_bytes()).await.unwrap();
        let r1 = read_http_head(&mut s1).await.unwrap();
        assert!(String::from_utf8_lossy(&r1.header).starts_with("HTTP/1.1 200"));

        let mut s2 = TcpStream::connect(&bridge_addr).await.unwrap();
        s2.write_all(connect_req.as_bytes()).await.unwrap();
        let r2 = read_http_head(&mut s2).await.unwrap();
        assert!(String::from_utf8_lossy(&r2.header).starts_with("HTTP/1.1 200"));
        assert_eq!(bridge.active_connections(), 2);

        // 3rd concurrent tunnel MUST be atomically rejected with 503 and increment handshake errors.
        let mut s3 = TcpStream::connect(&bridge_addr).await.unwrap();
        s3.write_all(connect_req.as_bytes()).await.unwrap();
        let r3 = read_http_head(&mut s3).await.unwrap();
        assert!(
            String::from_utf8_lossy(&r3.header).starts_with("HTTP/1.1 503"),
            "expected 503 when bridge cap reached, got {}",
            String::from_utf8_lossy(&r3.header)
        );
        assert_eq!(bridge.active_connections(), 2);
        assert!(bridge.handshake_error_count() >= 1);

        // Closing s1 releases permit cleanly -> new connection succeeds!
        drop(s1);
        for _ in 0..40 {
            if bridge.active_connections() < 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(bridge.active_connections(), 1);

        let mut s4 = TcpStream::connect(&bridge_addr).await.unwrap();
        s4.write_all(connect_req.as_bytes()).await.unwrap();
        let r4 = read_http_head(&mut s4).await.unwrap();
        assert!(String::from_utf8_lossy(&r4.header).starts_with("HTTP/1.1 200"));
        assert_eq!(bridge.active_connections(), 2);

        drop(s2);
        drop(s4);
        bridge.shutdown().await;
    }

    #[test]
    fn allowed_game_backend_target_permits_dko_https_only() {
        assert!(allowed_game_backend_target(
            "dungekon-steam-server-production.up.railway.app",
            443
        ));
        assert!(allowed_game_backend_target(
            "dungekon-server-production.up.railway.app",
            443
        ));
        assert!(!allowed_game_backend_target(
            "dungekon-steam-server-production.up.railway.app",
            80
        ));
        assert!(!allowed_game_backend_target("evil.up.railway.app", 443));
    }
}
