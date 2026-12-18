use std::io::Read;
use std::time::Duration;

use base64::Engine;
use flate2::read::{DeflateDecoder, GzDecoder, ZlibDecoder};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_native_tls::native_tls;
use url::Url;

use crate::{parse_formal_https_url, parse_loopback_http_url, ProxyError, ProxySpec, Result};

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RawHttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl RawHttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}

fn invalid_req(msg: impl Into<String>) -> ProxyError {
    ProxyError::InvalidConfig(msg.into())
}

fn raw_io(msg: impl Into<String>) -> ProxyError {
    ProxyError::RawIo(msg.into())
}

fn percent_decode_str(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn format_host_header(url: &Url) -> Result<String> {
    let host = url
        .host_str()
        .ok_or(ProxyError::InvalidEndpoint)?;
    let default_port = match url.scheme() {
        "https" => 443,
        "http" => 80,
        _ => return Err(ProxyError::InvalidEndpoint),
    };
    match url.port() {
        Some(port) if port != default_port => Ok(format!("{host}:{port}")),
        _ => Ok(host.to_string()),
    }
}

fn validate_target_url(url_str: &str, loopback_only: bool) -> Result<Url> {
    if loopback_only {
        parse_loopback_http_url(url_str).ok_or(ProxyError::InvalidEndpoint)
    } else {
        parse_formal_https_url(url_str)
            .or_else(|| parse_loopback_http_url(url_str))
            .ok_or(ProxyError::InvalidEndpoint)
    }
}

async fn read_crlf_headers_unbuffered(stream: &mut TcpStream) -> Result<String> {
    let mut buf = Vec::with_capacity(512);
    let mut peek_buf = [0u8; 1024];
    loop {
        let n = stream
            .peek(&mut peek_buf)
            .await
            .map_err(|e| raw_io(format!("proxy handshake EOF/IO: {e}")))?;
        if n == 0 {
            return Err(raw_io("proxy handshake EOF before header end"));
        }
        let prev_len = buf.len();
        // Scan combined tail + newly peeked slice for `\r\n\r\n` so we consume exact header bytes
        // without ever over-reading past the CONNECT response boundary.
        let mut probe = Vec::with_capacity(prev_len.min(3) + n);
        let tail_start = prev_len.saturating_sub(3);
        probe.extend_from_slice(&buf[tail_start..]);
        probe.extend_from_slice(&peek_buf[..n]);
        if let Some(pos) = probe.windows(4).position(|w| w == b"\r\n\r\n") {
            let need = (pos + 4).saturating_sub(prev_len - tail_start);
            let mut consume = vec![0u8; need];
            stream
                .read_exact(&mut consume)
                .await
                .map_err(|e| raw_io(format!("proxy handshake read_exact failed: {e}")))?;
            buf.extend_from_slice(&consume);
            if buf.len() > MAX_HEADER_BYTES {
                return Err(raw_io("proxy handshake headers too large"));
            }
            return Ok(String::from_utf8_lossy(&buf).into_owned());
        }
        let mut consume = vec![0u8; n];
        stream
            .read_exact(&mut consume)
            .await
            .map_err(|e| raw_io(format!("proxy handshake read_exact failed: {e}")))?;
        buf.extend_from_slice(&consume);
        if buf.len() > MAX_HEADER_BYTES {
            return Err(raw_io("proxy handshake headers too large"));
        }
    }
}

async fn connect_http_tunnel(
    proxy_url: &Url,
    target_host: &str,
    target_port: u16,
) -> Result<TcpStream> {
    let proxy_host = proxy_url
        .host_str()
        .ok_or_else(|| invalid_req("HTTP proxy missing host"))?;
    let proxy_port = proxy_url
        .port_or_known_default()
        .ok_or_else(|| invalid_req("HTTP proxy missing port"))?;
    let mut stream = tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect((proxy_host, proxy_port)),
    )
    .await
    .map_err(|_| raw_io("HTTP proxy TCP connect timed out"))?
    .map_err(|e| raw_io(format!("HTTP proxy TCP connect failed: {e}")))?;
    let _ = stream.set_nodelay(true);

    let authority = if target_host.contains(':') && !target_host.starts_with('[') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if !proxy_url.username().is_empty() || proxy_url.password().is_some() {
        let user = percent_decode_str(proxy_url.username());
        let pass = percent_decode_str(proxy_url.password().unwrap_or(""));
        let creds = format!("{user}:{pass}");
        let encoded = base64::engine::general_purpose::STANDARD.encode(creds.as_bytes());
        req.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| raw_io(format!("HTTP CONNECT write failed: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| raw_io(format!("HTTP CONNECT flush failed: {e}")))?;

    let raw_hdr = read_crlf_headers_unbuffered(&mut stream).await?;
    let status_line = raw_hdr.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| raw_io(format!("invalid HTTP CONNECT status line: {status_line:?}")))?;
    if !(200..300).contains(&code) {
        return Err(raw_io(format!("HTTP CONNECT rejected with status {code}")));
    }
    Ok(stream)
}

async fn connect_socks5_tunnel(
    proxy_url: &Url,
    target_host: &str,
    target_port: u16,
) -> Result<TcpStream> {
    let proxy_host = proxy_url
        .host_str()
        .ok_or_else(|| invalid_req("SOCKS5 proxy missing host"))?;
    let proxy_port = proxy_url.port().unwrap_or(1080);
    let host_bytes = target_host.as_bytes();
    if host_bytes.is_empty() || host_bytes.len() > u8::MAX as usize {
        return Err(ProxyError::InvalidEndpoint);
    }

    let mut stream = tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect((proxy_host, proxy_port)),
    )
    .await
    .map_err(|_| raw_io("SOCKS5 proxy TCP connect timed out"))?
    .map_err(|e| raw_io(format!("SOCKS5 proxy TCP connect failed: {e}")))?;
    let _ = stream.set_nodelay(true);

    let has_auth = !proxy_url.username().is_empty() || proxy_url.password().is_some();
    if has_auth {
        stream
            .write_all(&[0x05, 0x02, 0x00, 0x02])
            .await
            .map_err(|e| raw_io(format!("SOCKS5 greeting write failed: {e}")))?;
    } else {
        stream
            .write_all(&[0x05, 0x01, 0x00])
            .await
            .map_err(|e| raw_io(format!("SOCKS5 greeting write failed: {e}")))?;
    }
    let mut method_rep = [0u8; 2];
    stream
        .read_exact(&mut method_rep)
        .await
        .map_err(|e| raw_io(format!("SOCKS5 greeting read failed: {e}")))?;
    if method_rep[0] != 0x05 {
        return Err(raw_io(format!("invalid SOCKS version {}", method_rep[0])));
    }
    match method_rep[1] {
        0x00 => {}
        0x02 if has_auth => {
            let user = percent_decode_str(proxy_url.username());
            let pass = percent_decode_str(proxy_url.password().unwrap_or(""));
            if user.len() > u8::MAX as usize || pass.len() > u8::MAX as usize {
                return Err(invalid_req("SOCKS5 credentials exceed 255 bytes"));
            }
            let mut auth_req = Vec::with_capacity(3 + user.len() + pass.len());
            auth_req.push(0x01);
            auth_req.push(user.len() as u8);
            auth_req.extend_from_slice(user.as_bytes());
            auth_req.push(pass.len() as u8);
            auth_req.extend_from_slice(pass.as_bytes());
            stream
                .write_all(&auth_req)
                .await
                .map_err(|e| raw_io(format!("SOCKS5 auth write failed: {e}")))?;
            let mut auth_rep = [0u8; 2];
            stream
                .read_exact(&mut auth_rep)
                .await
                .map_err(|e| raw_io(format!("SOCKS5 auth read failed: {e}")))?;
            if auth_rep[1] != 0x00 {
                return Err(raw_io("SOCKS5 username/password authentication failed"));
            }
        }
        other => {
            return Err(raw_io(format!(
                "SOCKS5 proxy rejected auth methods (chosen={other})"
            )));
        }
    }

    let mut connect_req = Vec::with_capacity(7 + host_bytes.len());
    connect_req.extend_from_slice(&[0x05, 0x01, 0x00, 0x03, host_bytes.len() as u8]);
    connect_req.extend_from_slice(host_bytes);
    connect_req.extend_from_slice(&target_port.to_be_bytes());
    stream
        .write_all(&connect_req)
        .await
        .map_err(|e| raw_io(format!("SOCKS5 CONNECT write failed: {e}")))?;

    let mut head = [0u8; 4];
    stream
        .read_exact(&mut head)
        .await
        .map_err(|e| raw_io(format!("SOCKS5 CONNECT reply failed: {e}")))?;
    if head[0] != 0x05 || head[1] != 0x00 {
        return Err(raw_io(format!(
            "SOCKS5 CONNECT failed with code {}",
            head[1]
        )));
    }
    let drain_len = match head[3] {
        0x01 => 4 + 2,
        0x04 => 16 + 2,
        0x03 => {
            let len = stream
                .read_u8()
                .await
                .map_err(|e| raw_io(format!("SOCKS5 domain len read failed: {e}")))?;
            usize::from(len) + 2
        }
        atyp => {
            return Err(raw_io(format!("SOCKS5 unsupported reply ATYP {atyp}")));
        }
    };
    let mut discard = vec![0u8; drain_len];
    stream
        .read_exact(&mut discard)
        .await
        .map_err(|e| raw_io(format!("SOCKS5 bind drain failed: {e}")))?;
    Ok(stream)
}

pub(crate) async fn open_transport_stream(proxy: &ProxySpec, url: &Url) -> Result<Box<dyn AsyncStream>> {
    let host = url.host_str().ok_or(ProxyError::InvalidEndpoint)?;
    let port = url
        .port_or_known_default()
        .ok_or(ProxyError::InvalidEndpoint)?;

    let tcp = match proxy {
        ProxySpec::Direct => TcpStream::connect((host, port))
            .await
            .map_err(|e| raw_io(format!("direct TCP connect failed: {e}")))?,
        ProxySpec::ProxyUrl { url: proxy_raw } => {
            let proxy_url = Url::parse(proxy_raw)
                .map_err(|e| ProxyError::InvalidConfig(format!("malformed proxy URL: {e}")))?;
            match proxy_url.scheme() {
                "http" => connect_http_tunnel(&proxy_url, host, port).await?,
                "socks5" | "socks5h" => connect_socks5_tunnel(&proxy_url, host, port).await?,
                other => {
                    return Err(ProxyError::InvalidConfig(format!(
                        "unsupported proxy scheme {other:?}"
                    )));
                }
            }
        }
    };

    if matches!(url.scheme(), "https" | "wss") {
        let native_cx = native_tls::TlsConnector::new()
            .map_err(|e| invalid_req(format!("TLS connector init failed: {e}")))?;
        let cx = tokio_native_tls::TlsConnector::from(native_cx);
        let tls = cx
            .connect(host, tcp)
            .await
            .map_err(|e| raw_io(format!("TLS handshake failed: {e}")))?;
        Ok(Box::new(tls))
    } else {
        Ok(Box::new(tcp))
    }
}

fn decompress_body(encoding: Option<&str>, raw: Vec<u8>) -> Result<Vec<u8>> {
    let Some(enc_raw) = encoding else {
        return Ok(raw);
    };
    let enc = enc_raw
        .split(',')
        .next()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if enc.is_empty() || enc == "identity" {
        return Ok(raw);
    }
    if enc == "gzip" {
        let mut decoder = GzDecoder::new(&raw[..]).take((MAX_BODY_BYTES + 1) as u64);
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|e| raw_io(format!("gzip decode failed: {e}")))?;
        if out.len() > MAX_BODY_BYTES {
            return Err(raw_io("decompressed response exceeds MAX_BODY_BYTES"));
        }
        return Ok(out);
    }
    if enc == "deflate" {
        let mut zlib = ZlibDecoder::new(&raw[..]).take((MAX_BODY_BYTES + 1) as u64);
        let mut out = Vec::new();
        if zlib.read_to_end(&mut out).is_ok() {
            if out.len() > MAX_BODY_BYTES {
                return Err(raw_io("decompressed response exceeds MAX_BODY_BYTES"));
            }
            return Ok(out);
        }
        let mut raw_deflate = DeflateDecoder::new(&raw[..]).take((MAX_BODY_BYTES + 1) as u64);
        out.clear();
        raw_deflate
            .read_to_end(&mut out)
            .map_err(|e| raw_io(format!("deflate decode failed: {e}")))?;
        if out.len() > MAX_BODY_BYTES {
            return Err(raw_io("decompressed response exceeds MAX_BODY_BYTES"));
        }
        return Ok(out);
    }
    Ok(raw)
}

async fn read_chunked_body<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let mut size_line = String::new();
        let n = reader
            .read_line(&mut size_line)
            .await
            .map_err(|e| raw_io(format!("chunk size read failed: {e}")))?;
        if n == 0 {
            return Err(raw_io("unexpected EOF reading chunked size"));
        }
        let size_hex = size_line
            .trim_end_matches(['\r', '\n'])
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let chunk_len = usize::from_str_radix(size_hex, 16)
            .map_err(|_| raw_io(format!("invalid chunk size {size_hex:?}")))?;
        if chunk_len == 0 {
            loop {
                let mut trailer = String::new();
                let tn = reader
                    .read_line(&mut trailer)
                    .await
                    .map_err(|e| raw_io(format!("chunk trailer read failed: {e}")))?;
                if tn == 0 || trailer == "\r\n" || trailer == "\n" {
                    break;
                }
            }
            return Ok(out);
        }
        if out.len().saturating_add(chunk_len) > MAX_BODY_BYTES {
            return Err(raw_io("chunked response exceeds MAX_BODY_BYTES"));
        }
        let prev_len = out.len();
        out.resize(prev_len + chunk_len, 0);
        reader
            .read_exact(&mut out[prev_len..])
            .await
            .map_err(|e| raw_io(format!("chunk payload read failed: {e}")))?;
        let mut crlf = [0u8; 2];
        reader
            .read_exact(&mut crlf)
            .await
            .map_err(|e| raw_io(format!("chunk CRLF read failed: {e}")))?;
        if &crlf != b"\r\n" {
            return Err(raw_io("malformed CRLF after chunk payload"));
        }
    }
}

async fn request_raw_inner(
    proxy: &ProxySpec,
    method: &str,
    url_str: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    loopback_only: bool,
) -> Result<RawHttpResponse> {
    if method.is_empty()
        || method.bytes().any(|b| !b.is_ascii_alphabetic() && b != b'-')
        || method.eq_ignore_ascii_case("CONNECT")
    {
        return Err(ProxyError::InvalidRequest);
    }
    let url = validate_target_url(url_str, loopback_only)?;
    let body_bytes = body.unwrap_or(&[]);

    for (k, v) in headers {
        if k.is_empty()
            || k.bytes().any(|b| b <= b' ' || b == b':' || b == 127)
            || v.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
        {
            return Err(ProxyError::InvalidRequest);
        }
        if k.eq_ignore_ascii_case("host") {
            let expected = format_host_header(&url)?;
            if !v.trim().eq_ignore_ascii_case(&expected) {
                return Err(ProxyError::InvalidRequest);
            }
        }
    }

    let mut path_and_query = url.path().to_string();
    if path_and_query.is_empty() {
        path_and_query.push('/');
    }
    if let Some(q) = url.query() {
        path_and_query.push('?');
        path_and_query.push_str(q);
    }
    let host_header = format_host_header(&url)?;
    let has_host = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host"));
    let has_content_length = headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-length"));

    let mut wire = Vec::with_capacity(512 + body_bytes.len());
    wire.extend_from_slice(method.as_bytes());
    wire.extend_from_slice(b" ");
    wire.extend_from_slice(path_and_query.as_bytes());
    wire.extend_from_slice(b" HTTP/1.1\r\n");
    if !has_host {
        wire.extend_from_slice(b"Host: ");
        wire.extend_from_slice(host_header.as_bytes());
        wire.extend_from_slice(b"\r\n");
    }
    for (k, v) in headers {
        wire.extend_from_slice(k.as_bytes());
        wire.extend_from_slice(b": ");
        wire.extend_from_slice(v.as_bytes());
        wire.extend_from_slice(b"\r\n");
    }
    if !has_content_length && (!body_bytes.is_empty() || method.eq_ignore_ascii_case("POST") || method.eq_ignore_ascii_case("PUT")) {
        wire.extend_from_slice(b"Content-Length: ");
        wire.extend_from_slice(body_bytes.len().to_string().as_bytes());
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"\r\n");
    if !body_bytes.is_empty() {
        wire.extend_from_slice(body_bytes);
    }

    let mut stream = open_transport_stream(proxy, &url).await.map_err(|err| match err {
        ProxyError::RawIo(detail) => ProxyError::PreDispatchIo(detail),
        other => other,
    })?;
    stream
        .write_all(&wire)
        .await
        .map_err(|e| raw_io(format!("HTTP request write failed: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| raw_io(format!("HTTP request flush failed: {e}")))?;

    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    let n = reader
        .read_line(&mut status_line)
        .await
        .map_err(|e| raw_io(format!("HTTP status read failed: {e}")))?;
    if n == 0 {
        return Err(raw_io("HTTP response EOF before status line"));
    }
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| raw_io(format!("malformed HTTP status line: {status_line:?}")))?;

    let mut resp_headers = Vec::new();
    let mut total_header_bytes = status_line.len();
    loop {
        let mut line = String::new();
        let ln = reader
            .read_line(&mut line)
            .await
            .map_err(|e| raw_io(format!("HTTP header read failed: {e}")))?;
        if ln == 0 {
            return Err(raw_io("unexpected EOF reading response headers"));
        }
        total_header_bytes = total_header_bytes.saturating_add(ln);
        if total_header_bytes > MAX_HEADER_BYTES {
            return Err(raw_io("response headers exceed MAX_HEADER_BYTES"));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        let Some((name, val)) = trimmed.split_once(':') else {
            return Err(raw_io(format!("malformed response header line: {trimmed:?}")));
        };
        resp_headers.push((name.trim().to_string(), val.trim().to_string()));
    }

    let find_header = |target: &str| -> Option<String> {
        resp_headers
            .iter()
            .rfind(|(k, _)| k.eq_ignore_ascii_case(target))
            .map(|(_, v)| v.clone())
    };
    let is_chunked = find_header("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let content_length = find_header("content-length")
        .and_then(|v| v.trim().parse::<usize>().ok());
    let content_encoding = find_header("content-encoding");
    let retry_after = find_header("retry-after");
    let wrap_body_err = |err: ProxyError| -> ProxyError {
        match err {
            ProxyError::RawIo(detail) => {
                let too_large = detail.contains("MAX_BODY_BYTES");
                ProxyError::RawResponseIo {
                    status,
                    retry_after: retry_after.clone(),
                    too_large,
                    detail,
                }
            }
            other => other,
        }
    };

    let empty_body = method.eq_ignore_ascii_case("HEAD")
        || (100..200).contains(&status)
        || matches!(status, 204 | 304);
    let raw_body = if empty_body {
        Vec::new()
    } else if is_chunked {
        read_chunked_body(&mut reader).await.map_err(&wrap_body_err)?
    } else if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(ProxyError::RawResponseIo {
                status,
                retry_after,
                too_large: true,
                detail: "response Content-Length exceeds MAX_BODY_BYTES".to_string(),
            });
        }
        let mut buf = vec![0u8; len];
        reader
            .read_exact(&mut buf)
            .await
            .map_err(|e| wrap_body_err(raw_io(format!("HTTP body read_exact({len}) failed: {e}"))))?;
        buf
    } else {
        let mut buf = Vec::new();
        let mut limited = (&mut reader).take((MAX_BODY_BYTES + 1) as u64);
        limited
            .read_to_end(&mut buf)
            .await
            .map_err(|e| wrap_body_err(raw_io(format!("HTTP body read_to_end failed: {e}"))))?;
        if buf.len() > MAX_BODY_BYTES {
            return Err(ProxyError::RawResponseIo {
                status,
                retry_after,
                too_large: true,
                detail: "HTTP body exceeds MAX_BODY_BYTES".to_string(),
            });
        }
        buf
    };

    let body = if raw_body.is_empty() {
        raw_body
    } else {
        decompress_body(content_encoding.as_deref(), raw_body).map_err(&wrap_body_err)?
    };
    Ok(RawHttpResponse {
        status,
        headers: resp_headers,
        body,
    })
}

pub async fn request_raw(
    proxy: &ProxySpec,
    method: &str,
    url_str: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
    loopback_only: bool,
) -> Result<RawHttpResponse> {
    if timeout.is_zero() {
        return Err(ProxyError::Timeout);
    }
    tokio::time::timeout(
        timeout,
        request_raw_inner(proxy, method, url_str, headers, body, loopback_only),
    )
    .await
    .map_err(|_| ProxyError::Timeout)?
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::write::{GzEncoder, ZlibEncoder};
    use flate2::Compression;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn request_raw_preserves_exact_header_casing_and_order_and_decodes_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let captured_srv = captured.clone();

        let srv = tokio::spawn(async move {
            for round in 0..4 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut raw_req = Vec::new();
                while !raw_req.ends_with(b"\r\n\r\n") {
                    raw_req.push(stream.read_u8().await.unwrap());
                }
                let head_str = String::from_utf8_lossy(&raw_req).into_owned();
                let mut clen = 0usize;
                for line in head_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("content-length") {
                            clen = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                if clen > 0 {
                    let mut body_buf = vec![0u8; clen];
                    stream.read_exact(&mut body_buf).await.unwrap();
                }
                captured_srv.lock().unwrap().push(head_str);

                match round {
                    0 => {
                        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                        enc.write_all(b"{\"ok\":\"gzip\"}").unwrap();
                        let gz = enc.finish().unwrap();
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
                            gz.len()
                        );
                        stream.write_all(hdr.as_bytes()).await.unwrap();
                        stream.write_all(&gz).await.unwrap();
                    }
                    1 => {
                        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
                        enc.write_all(b"{\"ok\":\"deflate\"}").unwrap();
                        let df = enc.finish().unwrap();
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: deflate\r\nContent-Length: {}\r\n\r\n",
                            df.len()
                        );
                        stream.write_all(hdr.as_bytes()).await.unwrap();
                        stream.write_all(&df).await.unwrap();
                    }
                    2 => {
                        stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n7\r\n{\"ok\":1\r\n1\r\n}\r\n0\r\n\r\n",
                            )
                            .await
                            .unwrap();
                    }
                    _ => {
                        stream
                            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                            .await
                            .unwrap();
                    }
                }
                // Keep socket open briefly to verify Content-Length / chunked / 204 never hang on EOF.
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        });

        let headers = vec![
            ("User-Agent".into(), "UnityPlayer/6000.0.72f1".into()),
            ("Accept".into(), "*/*".into()),
            ("Accept-Encoding".into(), "deflate, gzip".into()),
            ("backendFunctionToken".into(), "tok-xyz".into()),
            ("X-Unity-Version".into(), "6000.0.72f1".into()),
        ];

        let r0 = request_raw(
            &ProxySpec::Direct,
            "POST",
            &format!("http://{addr}/backend-function/base/v1"),
            &headers,
            Some(b"{}"),
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap();
        assert_eq!(r0.body, br#"{"ok":"gzip"}"#);

        let r1 = request_raw(
            &ProxySpec::Direct,
            "GET",
            &format!("http://{addr}/deflate"),
            &headers,
            None,
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap();
        assert_eq!(r1.body, br#"{"ok":"deflate"}"#);

        let r2 = request_raw(
            &ProxySpec::Direct,
            "GET",
            &format!("http://{addr}/chunked"),
            &headers,
            None,
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap();
        assert_eq!(r2.body, br#"{"ok":1}"#);

        let r3 = request_raw(
            &ProxySpec::Direct,
            "GET",
            &format!("http://{addr}/game/setting/v1"),
            &headers,
            None,
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap();
        assert_eq!(r3.status, 204);
        assert!(r3.body.is_empty());

        srv.await.unwrap();
        let req0 = &captured.lock().unwrap()[0];
        let header_names: Vec<&str> = req0
            .lines()
            .skip(1)
            .filter_map(|l| l.split_once(':').map(|(k, _)| k))
            .collect();
        assert_eq!(
            header_names,
            vec![
                "Host",
                "User-Agent",
                "Accept",
                "Accept-Encoding",
                "backendFunctionToken",
                "X-Unity-Version",
                "Content-Length",
            ]
        );
    }

    #[tokio::test]
    async fn request_raw_supports_http_connect_and_socks5_tunnels() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut s, _) = target.accept().await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(s.read_u8().await.unwrap());
                }
                s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
            }
        });

        // 1. HTTP CONNECT proxy with Basic Auth
        let http_proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_proxy_addr = http_proxy.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut client, _) = http_proxy.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(client.read_u8().await.unwrap());
            }
            let head_str = String::from_utf8_lossy(&head);
            assert!(head_str.starts_with(&format!("CONNECT {target_addr} HTTP/1.1")));
            assert!(head_str.contains("Proxy-Authorization: Basic dXNlcjpwYXNz"));
            client
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let mut upstream = TcpStream::connect(target_addr).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        });

        let proxy_http = ProxySpec::ProxyUrl {
            url: format!("http://user:pass@{http_proxy_addr}"),
        };
        let url_http = format!("http://{target_addr}/via-connect");
        let hdrs = [("Accept".into(), "*/*".into())];
        let r_http = request_raw(
            &proxy_http,
            "GET",
            &url_http,
            &hdrs,
            None,
            Duration::from_secs(2),
            false,
        )
        .await
        .unwrap();
        assert_eq!(r_http.body, b"ok");

        // 2. SOCKS5 proxy with RFC1929 auth
        let socks_proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socks_addr = socks_proxy.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut client, _) = socks_proxy.accept().await.unwrap();
            let mut hello = [0u8; 4];
            client.read_exact(&mut hello).await.unwrap();
            assert_eq!(&hello, &[0x05, 0x02, 0x00, 0x02]);
            client.write_all(&[0x05, 0x02]).await.unwrap();
            let mut uhead = [0u8; 2];
            client.read_exact(&mut uhead).await.unwrap();
            let mut u = vec![0u8; usize::from(uhead[1])];
            client.read_exact(&mut u).await.unwrap();
            let plen = client.read_u8().await.unwrap();
            let mut p = vec![0u8; usize::from(plen)];
            client.read_exact(&mut p).await.unwrap();
            assert_eq!(u, b"u1");
            assert_eq!(p, b"p2");
            client.write_all(&[0x01, 0x00]).await.unwrap();

            let mut req_head = [0u8; 5];
            client.read_exact(&mut req_head).await.unwrap();
            assert_eq!(&req_head[..4], &[0x05, 0x01, 0x00, 0x03]);
            let mut host_port = vec![0u8; usize::from(req_head[4]) + 2];
            client.read_exact(&mut host_port).await.unwrap();
            client
                .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 80])
                .await
                .unwrap();
            let mut upstream = TcpStream::connect(target_addr).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        });

        let r_socks = request_raw(
            &ProxySpec::ProxyUrl {
                url: format!("socks5h://u1:p2@{socks_addr}"),
            },
            "GET",
            &format!("http://{target_addr}/via-socks"),
            &[("Accept".into(), "*/*".into())],
            None,
            Duration::from_secs(2),
            false,
        )
        .await
        .unwrap();
        assert_eq!(r_socks.body, b"ok");

        // 3. loopback_only=true rejects formal https:// endpoints before opening any socket
        let denied = request_raw(
            &ProxySpec::Direct,
            "GET",
            "https://api.dungekon.com/health",
            &[("Accept".into(), "*/*".into())],
            None,
            Duration::from_secs(2),
            true,
        )
        .await;
        assert!(matches!(denied, Err(ProxyError::InvalidEndpoint)));
    }

    #[tokio::test]
    async fn request_raw_preserves_status_and_retry_after_on_truncated_429_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let resp = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 5\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial";
            let _ = sock.write_all(resp).await;
            let _ = sock.shutdown().await;
        });

        let err = request_raw(
            &ProxySpec::Direct,
            "POST",
            &format!("http://{addr}/truncated-429"),
            &[("Accept".into(), "*/*".into())],
            Some(b"{}"),
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap_err();
        srv.await.unwrap();

        match err {
            ProxyError::RawResponseIo {
                status,
                retry_after,
                too_large,
                ..
            } => {
                assert_eq!(status, 429);
                assert_eq!(retry_after.as_deref(), Some("5"));
                assert!(!too_large);
            }
            other => panic!("expected RawResponseIo, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn request_raw_distinguishes_pre_dispatch_connect_failure_from_post_write_eof() {
        // 1. Pre-dispatch failure: HTTP CONNECT tunnel fails before any HTTP request bytes are written -> PreDispatchIo.
        let bad_proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_proxy_addr = bad_proxy.local_addr().unwrap();
        let proxy_srv = tokio::spawn(async move {
            let (mut sock, _) = bad_proxy.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
            let _ = sock.shutdown().await;
        });
        let pre_err = request_raw(
            &ProxySpec::ProxyUrl {
                url: format!("http://{bad_proxy_addr}"),
            },
            "POST",
            "https://api.dungekon.com/sync",
            &[("Accept".into(), "*/*".into())],
            Some(b"{}"),
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap_err();
        proxy_srv.await.unwrap();
        assert!(
            matches!(pre_err, ProxyError::PreDispatchIo(_)),
            "expected PreDispatchIo before write, got {pre_err:?}"
        );

        // 2. Post-write EOF: server accepts, reads request bytes, and drops before status line -> RawIo (NOT PreDispatchIo).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let _ = sock.shutdown().await;
        });
        let post_err = request_raw(
            &ProxySpec::Direct,
            "POST",
            &format!("http://{addr}/post-write-eof"),
            &[("Accept".into(), "*/*".into())],
            Some(b"{}"),
            Duration::from_secs(2),
            true,
        )
        .await
        .unwrap_err();
        srv.await.unwrap();
        assert!(
            matches!(post_err, ProxyError::RawIo(_)),
            "expected RawIo after write, got {post_err:?}"
        );
    }
}
