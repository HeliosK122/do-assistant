use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use rand::RngCore;
use reqwest::header::{ACCEPT_ENCODING, AUTHORIZATION};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use url::Url;

use crate::{ProxyError, Result};

pub const MAX_CLASH_CONFIG_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_CLASH_PROXIES: usize = 500;
pub const CLASH_PROXIES_SUBDIR: &str = "clash-proxies";

const SUPPORTED_PROTOCOLS: &[&str] = &[
    "ss",
    "vmess",
    "vless",
    "trojan",
    "hysteria",
    "hysteria2",
    "tuic",
    "socks5",
    "http",
    "ssr",
    "snell",
    "anytls",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedClashNode {
    pub id: String,
    pub label: String,
    pub protocol: String,
    pub fingerprint: String,
    pub supported: bool,
    pub requires_insecure_tls: bool,
    pub reason: Option<String>,
    pub raw_config: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedClashDocument {
    pub nodes: Vec<ParsedClashNode>,
    pub skipped_info_rows: usize,
    pub total_raw_entries: usize,
}

/// Cyber `proxy-label.mjs` parity: filter subscription traffic/expiry banner rows.
pub fn is_subscription_info_label(label: &str) -> bool {
    let lower = label.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return true;
    }
    const PATTERNS: &[&str] = &[
        "剩余流量",
        "套餐到期",
        "距离下次重置",
        "过期时间",
        "到期时间",
        "官网",
        "最新网址",
        "流量剩余",
        "重置剩余",
        "订阅链接",
        "expire",
        "traffic",
        "remaining",
        "website",
        "update:",
    ];
    PATTERNS.iter().any(|p| label.contains(p) || lower.contains(p))
}

fn canonical_json_bytes(val: &Value) -> Vec<u8> {
    fn sort_value(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let mut sorted = BTreeMap::new();
                for (k, val) in map {
                    sorted.insert(k.clone(), sort_value(val));
                }
                let mut out = Map::new();
                for (k, val) in sorted {
                    out.insert(k, val);
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(sort_value).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_vec(&sort_value(val)).unwrap_or_default()
}

fn compute_node_fingerprint(node: &Value) -> String {
    let mut clone = node.clone();
    if let Some(obj) = clone.as_object_mut() {
        obj.remove("name");
    }
    let mut hasher = Sha256::new();
    hasher.update(canonical_json_bytes(&clone));
    hex::encode(hasher.finalize())
}

fn parse_scalar(raw: &str) -> Value {
    let s = raw.trim();
    if s.is_empty() || s == "~" || s.eq_ignore_ascii_case("null") {
        return Value::Null;
    }
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        if s.starts_with('"') {
            if let Ok(unquoted) = serde_json::from_str::<String>(s) {
                return Value::String(unquoted);
            }
        }
        let inner = &s[1..s.len() - 1];
        return Value::String(inner.replace("''", "'"));
    }
    if s.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if s.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if let Ok(i) = s.parse::<i64>() {
        return Value::from(i);
    }
    if s.starts_with('{') && s.ends_with('}') {
        if let Ok(v) = parse_flow_object(s) {
            return v;
        }
    }
    if s.starts_with('[') && s.ends_with(']') {
        if let Ok(v) = parse_flow_array(s) {
            return v;
        }
    }
    Value::String(s.to_string())
}

fn strip_yaml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let bytes = line.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
        } else if b == b'\'' && !in_double {
            in_single = !in_single;
        } else if b == b'#' && !in_single && !in_double {
            if i == 0 || bytes[i - 1].is_ascii_whitespace() {
                return &line[..i];
            }
        }
    }
    line
}

fn split_flow_items(inner: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let mut depth_brace = 0usize;
    let mut depth_bracket = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut start = 0usize;
    for (i, ch) in inner.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double && ch == '\\' {
            escaped = true;
            continue;
        }
        match ch {
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '{' if !in_single && !in_double => depth_brace += 1,
            '}' if !in_single && !in_double => depth_brace = depth_brace.saturating_sub(1),
            '[' if !in_single && !in_double => depth_bracket += 1,
            ']' if !in_single && !in_double => depth_bracket = depth_bracket.saturating_sub(1),
            ',' if !in_single && !in_double && depth_brace == 0 && depth_bracket == 0 => {
                items.push(inner[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    let tail = inner[start..].trim();
    if !tail.is_empty() {
        items.push(tail);
    }
    items
}

fn split_key_value(entry: &str) -> Option<(&str, &str)> {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let bytes = entry.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
        } else if b == b'\'' && !in_double {
            in_single = !in_single;
        } else if b == b':' && !in_single && !in_double {
            let next_is_sep = i + 1 == bytes.len() || bytes[i + 1].is_ascii_whitespace();
            if next_is_sep {
                let k = entry[..i].trim().trim_matches('"').trim_matches('\'');
                let v = entry[i + 1..].trim();
                return Some((k, v));
            }
        }
    }
    None
}

fn parse_flow_array(raw: &str) -> Result<Value> {
    let trimmed = raw.trim();
    if !(trimmed.starts_with('[') && trimmed.ends_with(']')) {
        return Err(ProxyError::InvalidConfig("invalid flow array".into()));
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    let mut out = Vec::new();
    for part in split_flow_items(inner) {
        if !part.is_empty() {
            out.push(parse_scalar(part));
        }
    }
    Ok(Value::Array(out))
}

fn parse_flow_object(raw: &str) -> Result<Value> {
    let trimmed = raw.trim();
    if !(trimmed.starts_with('{') && trimmed.ends_with('}')) {
        return Err(ProxyError::InvalidConfig("invalid flow object".into()));
    }
    if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
        if v.is_object() {
            return Ok(v);
        }
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    let mut map = Map::new();
    for part in split_flow_items(inner) {
        if let Some((k, v)) = split_key_value(part) {
            if !k.is_empty() {
                map.insert(k.to_string(), parse_scalar(v));
            }
        }
    }
    Ok(Value::Object(map))
}

/// Offline-safe parser for Clash YAML / JSON documents extracting `proxies` and `hosts`.
fn extract_clash_proxies_and_hosts(text: &str) -> Result<(Vec<Value>, HashMap<String, String>)> {
    if text.len() > MAX_CLASH_CONFIG_BYTES {
        return Err(ProxyError::InvalidConfig(
            "Clash configuration exceeds 4 MiB limit".into(),
        ));
    }
    let trimmed = text.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Err(ProxyError::InvalidConfig("empty Clash configuration".into()));
    }
    // Fast path: JSON document (or pure JSON array of proxies)
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
            if let Some(arr) = val.as_array() {
                return Ok((arr.clone(), HashMap::new()));
            }
            if let Some(obj) = val.as_object() {
                let proxies = obj
                    .get("proxies")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut hosts = HashMap::new();
                if let Some(hmap) = obj.get("hosts").and_then(Value::as_object) {
                    for (k, v) in hmap {
                        if let Some(s) = v.as_str() {
                            hosts.insert(k.to_ascii_lowercase(), s.to_string());
                        }
                    }
                }
                return Ok((proxies, hosts));
            }
        }
    }

    // YAML line parser focused on top-level `proxies:` and `hosts:` blocks.
    let lines: Vec<&str> = trimmed.lines().collect();
    let mut hosts = HashMap::new();
    let mut proxies: Vec<Value> = Vec::new();
    let mut idx = 0usize;

    while idx < lines.len() {
        let raw_line = strip_yaml_comment(lines[idx]);
        let indent = raw_line.len() - raw_line.trim_start_matches(' ').len();
        let content = raw_line.trim();
        if content.is_empty() {
            idx += 1;
            continue;
        }
        if indent == 0 && (content == "hosts:" || content.starts_with("hosts:")) {
            idx += 1;
            while idx < lines.len() {
                let l = strip_yaml_comment(lines[idx]);
                let ind = l.len() - l.trim_start_matches(' ').len();
                let c = l.trim();
                if c.is_empty() {
                    idx += 1;
                    continue;
                }
                if ind == 0 {
                    break;
                }
                if let Some((k, v)) = split_key_value(c) {
                    if let Value::String(s) = parse_scalar(v) {
                        hosts.insert(k.to_ascii_lowercase(), s);
                    }
                }
                idx += 1;
            }
            continue;
        }
        if indent == 0 && (content == "proxies:" || content.starts_with("proxies:")) {
            let after_colon = content.strip_prefix("proxies:").unwrap_or("").trim();
            if after_colon.starts_with('[') && after_colon.ends_with(']') {
                if let Ok(Value::Array(arr)) = parse_flow_array(after_colon) {
                    proxies.extend(arr);
                }
                idx += 1;
                continue;
            }
            idx += 1;
            // Parse YAML sequence under `proxies:`
            let mut current_item: Option<Map<String, Value>> = None;
            let mut item_indent: Option<usize> = None;
            // Multi-level indent stack supporting arbitrarily nested maps (e.g. `ws-opts.headers.Host`).
            let mut key_stack: Vec<(String, usize, bool)> = Vec::new();

            fn insert_at_path(
                root: &mut Map<String, Value>,
                path: &[(String, usize, bool)],
                leaf_key: &str,
                leaf_val: Value,
            ) {
                let mut cur = root;
                for (seg, _, _) in path {
                    let entry = cur
                        .entry(seg.clone())
                        .or_insert_with(|| Value::Object(Map::new()));
                    if !entry.is_object() {
                        *entry = Value::Object(Map::new());
                    }
                    cur = entry.as_object_mut().expect("object inserted above");
                }
                cur.insert(leaf_key.to_string(), leaf_val);
            }

            fn push_array_at_path(
                root: &mut Map<String, Value>,
                path: &[(String, usize, bool)],
                elem: Value,
            ) {
                if let Some((last_key, _, _)) = path.last() {
                    let mut cur = root;
                    for (seg, _, _) in &path[..path.len() - 1] {
                        let entry = cur
                            .entry(seg.clone())
                            .or_insert_with(|| Value::Object(Map::new()));
                        if !entry.is_object() {
                            *entry = Value::Object(Map::new());
                        }
                        cur = entry.as_object_mut().expect("object inserted above");
                    }
                    let arr = cur
                        .entry(last_key.clone())
                        .or_insert_with(|| Value::Array(Vec::new()));
                    if let Some(vec) = arr.as_array_mut() {
                        vec.push(elem);
                    }
                }
            }

            while idx < lines.len() {
                let l = strip_yaml_comment(lines[idx]);
                let ind = l.len() - l.trim_start_matches(' ').len();
                let c = l.trim();
                if c.is_empty() {
                    idx += 1;
                    continue;
                }
                if ind == 0 && !c.starts_with('-') {
                    break;
                }
                // New list element at sequence indent
                let is_new_item = c.starts_with("- ") || c == "-";
                let at_item_level = item_indent.is_none_or(|ii| ind <= ii);
                if is_new_item && at_item_level {
                    if let Some(done) = current_item.take() {
                        if !done.is_empty() {
                            proxies.push(Value::Object(done));
                            if proxies.len() >= MAX_CLASH_PROXIES {
                                break;
                            }
                        }
                    }
                    key_stack.clear();
                    item_indent = Some(ind);
                    let rest = c.strip_prefix('-').unwrap_or("").trim();
                    if rest.starts_with('{') && rest.ends_with('}') {
                        if let Ok(Value::Object(map)) = parse_flow_object(rest) {
                            proxies.push(Value::Object(map));
                            if proxies.len() >= MAX_CLASH_PROXIES {
                                break;
                            }
                        }
                    } else {
                        let mut map = Map::new();
                        if let Some((k, v)) = split_key_value(rest) {
                            if v.is_empty() {
                                key_stack.push((k.to_string(), ind + 2, false));
                            } else {
                                map.insert(k.to_string(), parse_scalar(v));
                            }
                        }
                        current_item = Some(map);
                    }
                    idx += 1;
                    continue;
                }

                // Inside current block item: pop frames strictly deeper than current line.
                // Standard YAML allows sequence entries (`- item`) at the same indent as their parent key.
                if let Some(ref mut map) = current_item {
                    let is_seq_elem = c.starts_with("- ");
                    while key_stack.last().is_some_and(|(_, sk_ind, _)| {
                        if is_seq_elem {
                            ind < *sk_ind
                        } else {
                            ind <= *sk_ind
                        }
                    }) {
                        key_stack.pop();
                    }
                    if !key_stack.is_empty() {
                        if let Some(rest) = c.strip_prefix("- ") {
                            if let Some(top) = key_stack.last_mut() {
                                top.2 = true;
                            }
                            push_array_at_path(map, &key_stack, parse_scalar(rest));
                            idx += 1;
                            continue;
                        }
                    }
                    if let Some((k, v)) = split_key_value(c) {
                        if v.is_empty() {
                            key_stack.push((k.to_string(), ind, false));
                        } else {
                            insert_at_path(map, &key_stack, k, parse_scalar(v));
                        }
                    }
                }
                idx += 1;
            }
            if let Some(done) = current_item.take() {
                if !done.is_empty() && proxies.len() < MAX_CLASH_PROXIES {
                    proxies.push(Value::Object(done));
                }
            }
            continue;
        }
        idx += 1;
    }

    if proxies.len() > MAX_CLASH_PROXIES {
        proxies.truncate(MAX_CLASH_PROXIES);
    }
    Ok((proxies, hosts))
}

/// Validates and normalizes Clash proxies (Cyber `clash-node-source.mjs` + `clash-node-protocols.mjs` parity).
pub fn parse_clash_config(text: &str, allow_insecure_tls: bool) -> Result<ParsedClashDocument> {
    let (raw_proxies, hosts) = extract_clash_proxies_and_hosts(text)?;
    let total_raw_entries = raw_proxies.len();
    let mut skipped_info_rows = 0usize;
    let mut nodes = Vec::new();
    let mut seen_fingerprints = std::collections::HashSet::new();

    for (idx, mut raw) in raw_proxies.into_iter().enumerate() {
        let Some(obj) = raw.as_object_mut() else {
            continue;
        };
        let label = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        if is_subscription_info_label(&label) {
            skipped_info_rows += 1;
            continue;
        }
        let protocol = obj
            .get("type")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let server = obj
            .get("server")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let port = obj
            .get("port")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .and_then(|p| u16::try_from(p).ok())
            .unwrap_or(0);

        // Apply `hosts:` alias while preserving original TLS sni/servername.
        if !server.is_empty() {
            if let Some(resolved_ip) = hosts.get(&server.to_ascii_lowercase()) {
                if !obj.contains_key("sni") && !obj.contains_key("servername") {
                    obj.insert("sni".into(), Value::String(server.clone()));
                }
                obj.insert("server".into(), Value::String(resolved_ip.clone()));
            }
        }

        let has_dialer_proxy = obj
            .get("dialer-proxy")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        let skip_cert = obj
            .get("skip-cert-verify")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let mut supported = true;
        let mut reason = None;
        let mut requires_insecure_tls = false;

        if !SUPPORTED_PROTOCOLS.contains(&protocol.as_str()) {
            supported = false;
            reason = Some(format!("不支持的协议类型: {protocol}"));
        } else if server.is_empty() || port == 0 {
            supported = false;
            reason = Some("缺少 server 或有效端口".to_string());
        } else if has_dialer_proxy {
            supported = false;
            reason = Some("暂不支持链式 dialer-proxy 节点".to_string());
        } else if skip_cert && !allow_insecure_tls {
            supported = false;
            requires_insecure_tls = true;
            reason = Some("节点启用了 skip-cert-verify，需用户确认后导入".to_string());
        }

        let fingerprint = compute_node_fingerprint(&Value::Object(obj.clone()));
        if !seen_fingerprints.insert(fingerprint.clone()) {
            continue;
        }

        nodes.push(ParsedClashNode {
            id: format!("clash-node-{idx}-{}", &fingerprint[..10]),
            label,
            protocol,
            fingerprint,
            supported,
            requires_insecure_tls,
            reason,
            raw_config: Value::Object(obj.clone()),
        });
    }

    Ok(ParsedClashDocument {
        nodes,
        skipped_info_rows,
        total_raw_entries,
    })
}

fn is_fake_ip_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    o[0] == 198 && (o[1] == 18 || o[1] == 19)
}

fn is_disallowed_subscription_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || is_fake_ip_v4(v4)
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64) // CGNAT 100.64.0.0/10
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (v6.segments()[0] & 0xfe00) == 0xfc00 // ULA
                || (v6.segments()[0] & 0xffc0) == 0xfe80 // link-local
        }
    }
}

pub fn validate_subscription_url(raw: &str) -> Result<Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 8192 {
        return Err(ProxyError::InvalidConfig("subscription URL must be 1..=8192 chars".into()));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|e| ProxyError::InvalidConfig(format!("invalid subscription URL: {e}")))?;
    if parsed.scheme() != "https" {
        return Err(ProxyError::InvalidConfig("subscription URL must use https://".into()));
    }
    if parsed.port().is_some_and(|p| p != 443) {
        return Err(ProxyError::InvalidConfig("subscription URL must use default HTTPS port 443".into()));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() {
        return Err(ProxyError::InvalidConfig("subscription URL must not contain credentials or fragment".into()));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| ProxyError::InvalidConfig("subscription URL missing host".into()))?;
    if host.eq_ignore_ascii_case("localhost") || host.ends_with(".local") || host.ends_with(".internal") {
        return Err(ProxyError::InvalidConfig("subscription URL must point to a public host".into()));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_disallowed_subscription_ip(ip) {
            return Err(ProxyError::InvalidConfig("subscription URL cannot target private or fake IP".into()));
        }
    }
    Ok(parsed)
}

async fn resolve_public_ip_via_doh(host: &str) -> Result<IpAddr> {
    let doh_client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .resolve("cloudflare-dns.com", SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)), 443))
        .build()?;
    let resp = doh_client
        .get("https://cloudflare-dns.com/dns-query")
        .query(&[("name", host), ("type", "A")])
        .header("accept", "application/dns-json")
        .send()
        .await
        .map_err(ProxyError::Request)?;
    let json: Value = resp.json().await.map_err(ProxyError::Request)?;
    if let Some(answers) = json.get("Answer").and_then(Value::as_array) {
        for ans in answers {
            if let Some(data) = ans.get("data").and_then(Value::as_str) {
                if let Ok(ip) = data.parse::<IpAddr>() {
                    if !is_disallowed_subscription_ip(ip) {
                        return Ok(ip);
                    }
                }
            }
        }
    }
    Err(ProxyError::InvalidConfig(format!(
        "DoH failed to resolve a public IP for {host}"
    )))
}

async fn resolve_subscription_public_ip(host: &str) -> Result<IpAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_disallowed_subscription_ip(ip) {
            return Err(ProxyError::InvalidConfig("private or reserved IP rejected".into()));
        }
        return Ok(ip);
    }
    let mut saw_fake_ip = false;
    if let Ok(addrs) = tokio::net::lookup_host((host, 443)).await {
        for addr in addrs {
            let ip = addr.ip();
            if let IpAddr::V4(v4) = ip {
                if is_fake_ip_v4(v4) {
                    saw_fake_ip = true;
                    continue;
                }
            }
            if !is_disallowed_subscription_ip(ip) {
                return Ok(ip);
            }
        }
    }
    if saw_fake_ip {
        return resolve_public_ip_via_doh(host).await;
    }
    // Fallback to DoH if local DNS failed or returned only private/fake records.
    resolve_public_ip_via_doh(host).await
}

/// Downloads a Clash YAML subscription with SSRF defense, Fake-IP DoH fallback,
/// 4 MiB body limit, 3-redirect cap, and 20 s timeout.
pub async fn download_clash_subscription(raw_url: &str) -> Result<String> {
    let mut current = validate_subscription_url(raw_url)?;
    for _redirect in 0..=3 {
        let host = current
            .host_str()
            .ok_or_else(|| ProxyError::InvalidConfig("missing host".into()))?
            .to_string();
        let ip = resolve_subscription_public_ip(&host).await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .resolve(&host, SocketAddr::new(ip, 443))
            .build()?;
        let resp = client
            .get(current.clone())
            .header(ACCEPT_ENCODING, "identity")
            .header("User-Agent", "clash.meta")
            .send()
            .await
            .map_err(ProxyError::Request)?;
        let status = resp.status();
        if status.is_redirection() {
            let Some(loc) = resp.headers().get("location").and_then(|v| v.to_str().ok()) else {
                return Err(ProxyError::InvalidConfig("redirect missing Location header".into()));
            };
            let next = current
                .join(loc)
                .map_err(|e| ProxyError::InvalidConfig(format!("invalid redirect URL: {e}")))?;
            current = validate_subscription_url(next.as_str())?;
            continue;
        }
        if !status.is_success() {
            return Err(ProxyError::InvalidConfig(format!(
                "subscription server returned HTTP {}",
                status.as_u16()
            )));
        }
        let mut bytes = Vec::new();
        let mut stream = resp;
        while let Some(chunk) = stream.chunk().await.map_err(ProxyError::Request)? {
            if bytes.len() + chunk.len() > MAX_CLASH_CONFIG_BYTES {
                return Err(ProxyError::InvalidConfig(
                    "subscription payload exceeds 4 MiB limit".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| ProxyError::InvalidConfig("subscription response is not valid UTF-8".into()))?;
        // Support base64-encoded Clash YAML or raw YAML
        if !text.contains("proxies:") && !text.trim_start().starts_with('{') {
            use base64::Engine as _;
            let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
            if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(&compact) {
                if let Ok(decoded_str) = String::from_utf8(decoded) {
                    if decoded_str.contains("proxies:") {
                        return Ok(decoded_str);
                    }
                }
            }
        }
        return Ok(text);
    }
    Err(ProxyError::InvalidConfig("too many subscription redirects (max 3)".into()))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalClashSource {
    pub executable: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
}

/// Discovers Clash Verge / Mihomo executable and config YAML on Windows.
/// Checks standard disk paths first (sub-millisecond, zero subprocesses) with a 5-minute TTL cache,
/// falling back to process inspection only when standard paths miss.
pub fn discover_local_clash_source() -> LocalClashSource {
    const CACHE_TTL: Duration = Duration::from_secs(300);
    static CACHED: std::sync::OnceLock<Mutex<Option<(std::time::Instant, LocalClashSource)>>> =
        std::sync::OnceLock::new();
    let lock = CACHED.get_or_init(|| Mutex::new(None));
    {
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((captured_at, src)) = guard.as_ref() {
            if captured_at.elapsed() < CACHE_TTL
                && src.executable.as_ref().is_some_and(|p| p.exists())
                && src.config_path.as_ref().is_some_and(|p| p.exists())
            {
                return src.clone();
            }
        }
    }
    let fresh = discover_local_clash_source_uncached();
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = Some((std::time::Instant::now(), fresh.clone()));
    fresh
}

fn discover_local_clash_source_uncached() -> LocalClashSource {
    let mut executable: Option<PathBuf> = None;
    let mut config_path: Option<PathBuf> = None;

    let exe_candidates = [
        PathBuf::from(r"C:\Program Files\Clash Verge\verge-mihomo.exe"),
        PathBuf::from(r"C:\Program Files\Clash Verge\mihomo.exe"),
        PathBuf::from(r"C:\Program Files (x86)\Clash Verge\verge-mihomo.exe"),
    ];
    for c in exe_candidates {
        if c.exists() {
            executable = Some(c);
            break;
        }
    }

    let mut cfg_candidates = Vec::new();
    if let Ok(appdata) = std::env::var("APPDATA") {
        let verge = PathBuf::from(&appdata).join("io.github.clash-verge-rev.clash-verge-rev");
        cfg_candidates.push(verge.join("clash-verge.yaml"));
        cfg_candidates.push(verge.join("config.yaml"));
        if let Ok(profiles_yaml) = fs::read_to_string(verge.join("profiles.yaml")) {
            for line in profiles_yaml.lines() {
                let trimmed = line.trim();
                if let Some(rest) = trimmed.strip_prefix("current:") {
                    let uid = rest.trim().trim_matches('"').trim_matches('\'');
                    if !uid.is_empty()
                        && uid
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    {
                        cfg_candidates.push(verge.join("profiles").join(format!("{uid}.yaml")));
                        cfg_candidates.push(verge.join("profiles").join(format!("{uid}.yml")));
                    }
                    break;
                }
            }
        }
        if let Ok(rd) = fs::read_dir(verge.join("profiles")) {
            for entry in rd.flatten() {
                let p = entry.path();
                if p.extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("yaml") || e.eq_ignore_ascii_case("yml"))
                {
                    cfg_candidates.push(p);
                }
            }
        }
    }
    if let Ok(profile) = std::env::var("USERPROFILE") {
        cfg_candidates.push(PathBuf::from(&profile).join(".config").join("clash").join("config.yaml"));
        cfg_candidates.push(PathBuf::from(&profile).join(".config").join("mihomo").join("config.yaml"));
    }
    for c in cfg_candidates {
        if c.exists() {
            if let Ok(text) = fs::read_to_string(&c) {
                if text.contains("proxies:") {
                    config_path = Some(c);
                    break;
                }
            }
        }
    }

    // Fallback to process inspection ONLY if standard disk paths missed executable or config.
    #[cfg(windows)]
    if executable.is_none() || config_path.is_none() {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        if let Ok(out) = Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process -Filter \"Name LIKE '%mihomo%' OR Name LIKE '%clash%'\" | Select-Object ExecutablePath, CommandLine | ConvertTo-Json -Compress",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .output()
        {
            if let Ok(text) = String::from_utf8(out.stdout) {
                if let Ok(val) = serde_json::from_str::<Value>(text.trim()) {
                    let rows: Vec<&Value> = match &val {
                        Value::Array(a) => a.iter().collect(),
                        Value::Object(_) => vec![&val],
                        _ => vec![],
                    };
                    for row in rows {
                        let exe = row
                            .get("ExecutablePath")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let cmd = row
                            .get("CommandLine")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if cmd.to_ascii_lowercase().contains("clash-proxies") {
                            continue;
                        }
                        if let Some(e) = exe {
                            let lower = e.to_ascii_lowercase();
                            if (lower.ends_with("verge-mihomo.exe")
                                || lower.ends_with("mihomo.exe")
                                || lower.ends_with("clash-meta.exe"))
                                && executable.is_none()
                            {
                                executable = Some(PathBuf::from(e));
                            }
                        }
                        if config_path.is_none() {
                            if let Some(cfg) = extract_flag_path(cmd, "-f") {
                                if cfg.exists() {
                                    config_path = Some(cfg);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    LocalClashSource {
        executable,
        config_path,
    }
}

/// Discovers sibling remote subscription YAML files managed by Clash Verge Rev when
/// `primary_cfg_path` points to a Clash Verge runtime `clash-verge.yaml` alongside
/// `profiles.yaml` and `profiles/`. Returns deterministically sorted regular YAML paths
/// (`type: remote` only), or empty for standalone/explicit single-file configs.
pub fn discover_clash_verge_remote_profile_paths(primary_cfg_path: &Path) -> Vec<PathBuf> {
    let is_verge_runtime = primary_cfg_path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.eq_ignore_ascii_case("clash-verge.yaml"));
    if !is_verge_runtime {
        return Vec::new();
    }
    let Some(base_dir) = primary_cfg_path.parent() else {
        return Vec::new();
    };
    let manifest_path = base_dir.join("profiles.yaml");
    let profiles_dir = base_dir.join("profiles");
    if !manifest_path.is_file() || !profiles_dir.is_dir() {
        return Vec::new();
    }
    let Ok(meta) = fs::metadata(&manifest_path) else {
        return Vec::new();
    };
    if !meta.is_file() || meta.len() > 2 * 1024 * 1024 {
        return Vec::new();
    }
    let Ok(text) = fs::read_to_string(&manifest_path) else {
        return Vec::new();
    };

    let mut in_items = false;
    let mut cur_type: Option<String> = None;
    let mut cur_file: Option<String> = None;
    let mut files: Vec<String> = Vec::new();

    let flush_item = |cur_type: &mut Option<String>,
                      cur_file: &mut Option<String>,
                      files: &mut Vec<String>| {
        if cur_type
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("remote"))
        {
            if let Some(f) = cur_file.as_deref() {
                let lower = f.to_ascii_lowercase();
                let safe_name = !f.is_empty()
                    && !f.contains('/')
                    && !f.contains('\\')
                    && !f.contains("..")
                    && (lower.ends_with(".yaml") || lower.ends_with(".yml"));
                if safe_name {
                    files.push(f.to_string());
                }
            }
        }
        *cur_type = None;
        *cur_file = None;
    };

    let unquote = |raw: &str| -> String {
        let s = raw.trim();
        if s.len() >= 2
            && ((s.starts_with('"') && s.ends_with('"'))
                || (s.starts_with('\'') && s.ends_with('\'')))
        {
            s[1..s.len() - 1].trim().to_string()
        } else {
            s.to_string()
        }
    };

    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if !line.starts_with(' ') && !line.starts_with('-') {
            if in_items {
                flush_item(&mut cur_type, &mut cur_file, &mut files);
                in_items = false;
            }
            if trimmed == "items:" {
                in_items = true;
            }
            continue;
        }
        if !in_items {
            continue;
        }
        if let Some(rest) = line.strip_prefix("- ") {
            flush_item(&mut cur_type, &mut cur_file, &mut files);
            if let Some(val) = rest.strip_prefix("type:") {
                cur_type = Some(unquote(val));
            } else if let Some(val) = rest.strip_prefix("file:") {
                cur_file = Some(unquote(val));
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("  ") {
            if !rest.starts_with(' ') {
                if let Some(val) = rest.strip_prefix("type:") {
                    cur_type = Some(unquote(val));
                } else if let Some(val) = rest.strip_prefix("file:") {
                    cur_file = Some(unquote(val));
                }
            }
        }
    }
    flush_item(&mut cur_type, &mut cur_file, &mut files);

    files.sort();
    files.dedup();
    files
        .into_iter()
        .map(|name| profiles_dir.join(name))
        .filter(|path| {
            fs::metadata(path)
                .map(|m| m.is_file() && m.len() <= MAX_CLASH_CONFIG_BYTES as u64)
                .unwrap_or(false)
        })
        .collect()
}

fn extract_flag_path(cmd: &str, flag: &str) -> Option<PathBuf> {
    let idx = cmd.find(&format!(" {flag} "))?;
    let rest = cmd[idx + flag.len() + 2..].trim_start();
    if let Some(quoted) = rest.strip_prefix('"') {
        let end = quoted.find('"')?;
        Some(PathBuf::from(&quoted[..end]))
    } else {
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        Some(PathBuf::from(&rest[..end]))
    }
}

fn random_hex_32() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

fn reserve_free_loopback_ports(count: usize) -> Result<Vec<u16>> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let l = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to reserve loopback port: {e}")))?;
        let p = l
            .local_addr()
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to read local port: {e}")))?
            .port();
        ports.push(p);
        listeners.push(l);
    }
    drop(listeners);
    Ok(ports)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedClashNodeBinding {
    pub label: String,
    pub node_name: String,
    pub fingerprint: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub raw_config: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedClashGroupSnapshot {
    pub schema: String,
    pub group_id: String,
    pub executable: String,
    pub api_port: u16,
    pub secret: String,
    pub nodes: Vec<ManagedClashNodeBinding>,
    pub created_at: i64,
}

/// RAII guard ensuring startup-phase Mihomo child process, plaintext config YAML,
/// and temporary `probe-tmp-*` runtime directory are cleaned up on early `?` return
/// or async future cancellation.
struct StartupCleanupGuard {
    cfg_path: Option<PathBuf>,
    temp_runtime_dir: Option<PathBuf>,
    child: Option<Child>,
}

impl StartupCleanupGuard {
    fn new(cfg_path: PathBuf, temp_runtime_dir: Option<PathBuf>) -> Self {
        Self {
            cfg_path: Some(cfg_path),
            temp_runtime_dir,
            child: None,
        }
    }

    fn remove_cfg_now(&mut self) {
        if let Some(path) = self.cfg_path.as_ref() {
            match fs::remove_file(path) {
                Ok(()) => {
                    self.cfg_path = None;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    self.cfg_path = None;
                }
                Err(_) => {
                    // Keep `self.cfg_path` armed so `Drop` retries removal once AV/file lock clears.
                }
            }
        }
    }

    fn disarm_into_child(mut self) -> Option<Child> {
        self.remove_cfg_now();
        self.temp_runtime_dir = None;
        self.child.take()
    }
}

impl Drop for StartupCleanupGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(path) = self.cfg_path.take() {
            let _ = fs::remove_file(path);
        }
        if let Some(dir) = self.temp_runtime_dir.take() {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

/// Manages isolated Mihomo cores (1–128 nodes per core, each pinned to
/// its own authenticated `127.0.0.1:<port>` HTTP listener + `MATCH,REJECT`),
/// with runtime watchdog crash detection and bounded self-recovery.
pub struct ManagedMihomoPool {
    private_root: PathBuf,
    children: Mutex<HashMap<String, Child>>,
    snapshots: Mutex<HashMap<String, (ManagedClashGroupSnapshot, bool)>>,
    restart_history: Mutex<HashMap<String, Vec<std::time::Instant>>>,
    retired_groups: Mutex<HashSet<String>>,
    recover_lock: tokio::sync::Mutex<()>,
    #[cfg(windows)]
    job: std::result::Result<a3_win::job::ChildJobObject, String>,
}

impl ManagedMihomoPool {
    pub fn new(private_root: PathBuf) -> Self {
        Self {
            private_root,
            children: Mutex::new(HashMap::new()),
            snapshots: Mutex::new(HashMap::new()),
            restart_history: Mutex::new(HashMap::new()),
            retired_groups: Mutex::new(HashSet::new()),
            recover_lock: tokio::sync::Mutex::new(()),
            #[cfg(windows)]
            job: a3_win::job::ChildJobObject::create_kill_on_close().map_err(|e| e.to_string()),
        }
    }

    pub fn clash_dir(&self) -> PathBuf {
        self.private_root.join(CLASH_PROXIES_SUBDIR)
    }

    fn detect_windows_tun_bypass_interface() -> Option<String> {
        const CACHE_TTL: Duration = Duration::from_secs(300);
        static CACHED: std::sync::OnceLock<Mutex<Option<(std::time::Instant, Option<String>)>>> =
            std::sync::OnceLock::new();
        let lock = CACHED.get_or_init(|| Mutex::new(None));
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((captured_at, iface)) = guard.as_ref() {
            if captured_at.elapsed() < CACHE_TTL {
                return iface.clone();
            }
        }
        let fresh = Self::detect_windows_tun_bypass_interface_uncached();
        *guard = Some((std::time::Instant::now(), fresh.clone()));
        fresh
    }

    async fn detect_windows_tun_bypass_interface_async() -> Option<String> {
        tokio::task::spawn_blocking(Self::detect_windows_tun_bypass_interface)
            .await
            .ok()
            .flatten()
    }

    fn detect_windows_tun_bypass_interface_uncached() -> Option<String> {
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            // Detect whether a host TUN/Fake-IP default route (e.g. Clash Verge Mihomo Meta Tunnel
            // 198.18.0.0/15) is active, and if so return the lowest-metric physical IPv4 interface
            // so secondary Mihomo cores bind directly to the physical NIC and resolve proxy servers
            // without looping through host Fake-IP TUN.
            let ps = r#"
$ErrorActionPreference = 'SilentlyContinue'
$routes = @(Get-NetRoute -AddressFamily IPv4 -DestinationPrefix '0.0.0.0/0')
$adapters = @(Get-NetAdapter | Where-Object { $_.Status -eq 'Up' })
$byIdx = @{}
foreach ($a in $adapters) { $byIdx[[int]$a.ifIndex] = $a }
$hasTun = $false
foreach ($r in $routes) {
  $a = $byIdx[[int]$r.ifIndex]
  $desc = if ($a) { ($a.Name + ' ' + $a.InterfaceDescription) } else { $r.InterfaceAlias }
  if ($r.NextHop -match '^198\.(18|19)\.' -or $desc -match 'Mihomo|Meta Tunnel|Clash|Wintun') {
    $hasTun = $true
    break
  }
}
if (-not $hasTun) { return }
$phys = $routes | Where-Object {
  $a = $byIdx[[int]$_.ifIndex]
  $a -and $a.HardwareInterface -eq $true -and ($_.NextHop -notmatch '^198\.(18|19)\.')
} | Sort-Object { [int]$_.RouteMetric + [int]$_.InterfaceMetric } | Select-Object -First 1
if ($phys) {
  $a = $byIdx[[int]$phys.ifIndex]
  if ($a -and $a.Name) { [System.Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($a.Name)) }
}
"#;
            let out = Command::new("powershell")
                .args(["-NoProfile", "-Command", ps])
                .creation_flags(CREATE_NO_WINDOW)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            let b64 = String::from_utf8(out.stdout).ok()?;
            let trimmed = b64.trim();
            if trimmed.is_empty() {
                return None;
            }
            use base64::Engine as _;
            let raw = base64::engine::general_purpose::STANDARD
                .decode(trimmed)
                .ok()?;
            String::from_utf8(raw)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        }
        #[cfg(not(windows))]
        {
            None
        }
    }

    fn build_mihomo_config(
        snapshot: &ManagedClashGroupSnapshot,
        tun_bypass_interface: Option<&str>,
    ) -> Value {
        let mut listeners = Vec::with_capacity(snapshot.nodes.len());
        let mut proxies = Vec::with_capacity(snapshot.nodes.len());
        for node in &snapshot.nodes {
            let mut p = node.raw_config.clone();
            if let Some(obj) = p.as_object_mut() {
                obj.insert("name".into(), Value::String(node.node_name.clone()));
            }
            proxies.push(p);
            listeners.push(json!({
                "name": format!("in-{}", node.node_name),
                "type": "http",
                "listen": "127.0.0.1",
                "port": node.port,
                "proxy": node.node_name,
                "users": [{
                    "username": node.username,
                    "password": node.password,
                }],
            }));
        }
        let mut cfg = json!({
            "mode": "rule",
            "log-level": "silent",
            "allow-lan": false,
            "ipv6": false,
            "external-controller": format!("127.0.0.1:{}", snapshot.api_port),
            "secret": snapshot.secret,
            "tun": { "enable": false },
            "dns": { "enable": false },
            "sniffer": { "enable": false },
            "listeners": listeners,
            "proxies": proxies,
            "rules": ["MATCH,REJECT"]
        });
        if let Some(iface) = tun_bypass_interface.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(obj) = cfg.as_object_mut() {
                obj.insert("interface-name".into(), Value::String(iface.to_string()));
                obj.insert(
                    "dns".into(),
                    json!({
                        "enable": true,
                        "nameserver": ["223.5.5.5", "119.29.29.29"],
                    }),
                );
            }
        }
        cfg
    }

    async fn check_controller_ready(api_port: u16, secret: &str, expected_names: &[String]) -> bool {
        let Ok(client) = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(800))
            .build()
        else {
            return false;
        };
        let url = format!("http://127.0.0.1:{api_port}/proxies");
        let Ok(resp) = client
            .get(&url)
            .header(AUTHORIZATION, format!("Bearer {secret}"))
            .send()
            .await
        else {
            return false;
        };
        if !resp.status().is_success() {
            return false;
        }
        let Ok(val) = resp.json::<Value>().await else {
            return false;
        };
        let Some(map) = val.get("proxies").and_then(Value::as_object) else {
            return false;
        };
        expected_names.iter().all(|n| map.contains_key(n))
    }

    /// Maximum nodes per temporary probe core (small blast radius during untrusted YAML probing).
    pub const MAX_PROBE_GROUP_NODES: usize = 6;
    /// Maximum nodes per persistent managed Mihomo core (single core hosts 50+ listeners cleanly).
    pub const MAX_PERSISTENT_GROUP_NODES: usize = 128;

    /// Launches a temporary or persistent isolated Mihomo core.
    /// Temporary probe cores accept 1..=6 nodes; persistent cores accept 1..=128 nodes.
    pub async fn spawn_group(
        &self,
        executable: &Path,
        nodes: &[ParsedClashNode],
        persistent: bool,
    ) -> Result<ManagedClashGroupSnapshot> {
        let max_nodes = if persistent {
            Self::MAX_PERSISTENT_GROUP_NODES
        } else {
            Self::MAX_PROBE_GROUP_NODES
        };
        self.spawn_group_inner(executable, nodes, max_nodes, persistent)
            .await
    }

    /// Launches an ephemeral multi-account pool Mihomo core serving 1..=128 isolated
    /// authenticated loopback ports without writing `.dpapi.json`; cleaned up on stop/drop.
    pub async fn spawn_ephemeral_pool_group(
        &self,
        executable: &Path,
        nodes: &[ParsedClashNode],
    ) -> Result<ManagedClashGroupSnapshot> {
        self.spawn_group_inner(executable, nodes, Self::MAX_PERSISTENT_GROUP_NODES, false)
            .await
    }

    /// Runs `mihomo -t` config validation only (no daemon process spawned, no OS port binding)
    /// so callers can isolate malformed subscription nodes before starting a single batch core.
    pub async fn validate_ephemeral_pool_nodes(
        &self,
        executable: &Path,
        nodes: &[ParsedClashNode],
    ) -> Result<()> {
        if nodes.is_empty() || nodes.len() > Self::MAX_PERSISTENT_GROUP_NODES {
            return Err(ProxyError::InvalidConfig(format!(
                "managed Mihomo group accepts 1..={} nodes",
                Self::MAX_PERSISTENT_GROUP_NODES
            )));
        }
        let group_id = format!("clash-validate-{}", uuid::Uuid::new_v4());
        let mut bindings = Vec::with_capacity(nodes.len());
        for (i, node) in nodes.iter().enumerate() {
            let fp_prefix: String = node.fingerprint.chars().take(8).collect();
            bindings.push(ManagedClashNodeBinding {
                label: node.label.clone(),
                node_name: format!("tbh-v{i}-{fp_prefix}"),
                fingerprint: node.fingerprint.clone(),
                port: 40001u16.saturating_add(i as u16),
                username: "wog".to_string(),
                password: "validate-only-password".to_string(),
                raw_config: node.raw_config.clone(),
            });
        }
        let snapshot = ManagedClashGroupSnapshot {
            schema: "tbh-clash-group-v1".to_string(),
            group_id: group_id.clone(),
            executable: executable.to_string_lossy().to_string(),
            api_port: 40000,
            secret: "validate-only-secret".to_string(),
            nodes: bindings,
            created_at: chrono::Utc::now().timestamp_millis(),
        };
        let runtime_dir = self.clash_dir().join(format!("validate-tmp-{group_id}"));
        fs::create_dir_all(&runtime_dir).map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to create Mihomo validate dir: {e}"))
        })?;
        let cfg_path = runtime_dir.join(format!("config-{}.yaml", uuid::Uuid::new_v4()));
        let _cleanup_guard = StartupCleanupGuard::new(cfg_path.clone(), Some(runtime_dir.clone()));
        let bypass_iface = Self::detect_windows_tun_bypass_interface_async().await;
        let cfg_json =
            serde_json::to_vec_pretty(&Self::build_mihomo_config(&snapshot, bypass_iface.as_deref()))
                .map_err(|e| {
                    ProxyError::InvalidConfig(format!("failed to encode Mihomo config: {e}"))
                })?;
        fs::write(&cfg_path, &cfg_json).map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to write Mihomo config: {e}"))
        })?;
        let mut test_cmd = tokio::process::Command::new(&snapshot.executable);
        test_cmd
            .args([
                "-t",
                "-d",
                &runtime_dir.to_string_lossy(),
                "-f",
                &cfg_path.to_string_lossy(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            test_cmd.creation_flags(CREATE_NO_WINDOW);
        }
        let test_out = tokio::time::timeout(Duration::from_secs(10), test_cmd.output())
            .await
            .map_err(|_| {
                ProxyError::InvalidConfig(
                    "Mihomo config validation (-t) timed out after 10s".into(),
                )
            })?;
        match test_out {
            Ok(out) if out.status.success() => Ok(()),
            Ok(out) => {
                let msg = String::from_utf8_lossy(&out.stderr);
                Err(ProxyError::InvalidConfig(format!(
                    "Mihomo config validation (-t) failed: {}",
                    msg.trim()
                )))
            }
            Err(e) => Err(ProxyError::InvalidConfig(format!(
                "failed to invoke Mihomo executable {}: {e}",
                snapshot.executable
            ))),
        }
    }

    /// Binary-searches `nodes` using `mihomo -t` (bounded to 24 probes) to isolate and discard
    /// malformed subscription nodes so one bad node never aborts an entire 128-node batch.
    pub async fn isolate_malformed_pool_nodes(
        &self,
        executable: &Path,
        nodes: &[ParsedClashNode],
    ) -> Vec<ParsedClashNode> {
        if nodes.is_empty() {
            return Vec::new();
        }
        if self.validate_ephemeral_pool_nodes(executable, nodes).await.is_ok() {
            return nodes.to_vec();
        }
        let mut budget: usize = 24;
        let mut queue: std::collections::VecDeque<Vec<ParsedClashNode>> =
            std::collections::VecDeque::new();
        queue.push_back(nodes.to_vec());
        let mut valid: Vec<ParsedClashNode> = Vec::new();
        while let Some(part) = queue.pop_front() {
            if part.is_empty() {
                continue;
            }
            if part.len() == 1 {
                if budget > 0 {
                    budget -= 1;
                    if self.validate_ephemeral_pool_nodes(executable, &part).await.is_ok() {
                        valid.extend(part);
                    }
                }
                continue;
            }
            if budget == 0 {
                break;
            }
            let mid = part.len() / 2;
            let left = part[..mid].to_vec();
            let right = part[mid..].to_vec();
            for half in [left, right] {
                if budget == 0 {
                    break;
                }
                budget -= 1;
                if self.validate_ephemeral_pool_nodes(executable, &half).await.is_ok() {
                    valid.extend(half);
                } else if half.len() > 1 {
                    queue.push_back(half);
                }
            }
        }
        valid
    }

    async fn spawn_group_inner(
        &self,
        executable: &Path,
        nodes: &[ParsedClashNode],
        max_nodes: usize,
        persistent: bool,
    ) -> Result<ManagedClashGroupSnapshot> {
        if nodes.is_empty() || nodes.len() > max_nodes {
            return Err(ProxyError::InvalidConfig(format!(
                "managed Mihomo group accepts 1..={max_nodes} nodes"
            )));
        }
        // Warm up cached bypass interface detection BEFORE reserving loopback ports so we shrink
        // the TOCTOU window between port reservation and Mihomo bind.
        let _ = Self::detect_windows_tun_bypass_interface_async().await;
        let group_id = format!("clash-proxy-import-{}", uuid::Uuid::new_v4());
        let ports = reserve_free_loopback_ports(1 + nodes.len())?;
        let api_port = ports[0];
        let secret = random_hex_32();
        let mut bindings = Vec::with_capacity(nodes.len());
        for (i, node) in nodes.iter().enumerate() {
            bindings.push(ManagedClashNodeBinding {
                label: node.label.clone(),
                node_name: format!("tbh-n{i}-{}", &node.fingerprint[..8]),
                fingerprint: node.fingerprint.clone(),
                port: ports[1 + i],
                username: "wog".to_string(),
                password: random_hex_32(),
                raw_config: node.raw_config.clone(),
            });
        }
        let snapshot = ManagedClashGroupSnapshot {
            schema: "tbh-clash-group-v1".to_string(),
            group_id: group_id.clone(),
            executable: executable.to_string_lossy().to_string(),
            api_port,
            secret,
            nodes: bindings,
            created_at: chrono::Utc::now().timestamp_millis(),
        };
        self.start_from_snapshot(&snapshot, persistent).await?;
        if persistent {
            self.save_snapshot(&snapshot)?;
        }
        Ok(snapshot)
    }

    async fn start_from_snapshot(
        &self,
        snapshot: &ManagedClashGroupSnapshot,
        persistent: bool,
    ) -> Result<()> {
        let expected: Vec<String> = snapshot.nodes.iter().map(|n| n.node_name.clone()).collect();
        if Self::check_controller_ready(snapshot.api_port, &snapshot.secret, &expected).await {
            return Ok(());
        }
        #[cfg(windows)]
        let job = self.job.as_ref().map_err(|e| {
            ProxyError::InvalidConfig(format!(
                "failed to initialize Windows ChildJobObject for Mihomo pool: {e}"
            ))
        })?;
        let runtime_dir = if persistent {
            self.clash_dir().join(format!("{}-runtime", snapshot.group_id))
        } else {
            self.clash_dir()
                .join(format!("probe-tmp-{}", snapshot.group_id))
        };
        fs::create_dir_all(&runtime_dir).map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to create Mihomo runtime dir: {e}"))
        })?;
        let cfg_path = runtime_dir.join(format!("config-{}.yaml", uuid::Uuid::new_v4()));
        // Create RAII cleanup guard BEFORE writing plaintext config so any partial write or cancellation cleans up.
        let mut startup_guard = StartupCleanupGuard::new(
            cfg_path.clone(),
            (!persistent).then(|| runtime_dir.clone()),
        );
        let bypass_iface = Self::detect_windows_tun_bypass_interface_async().await;
        let cfg_json =
            serde_json::to_vec_pretty(&Self::build_mihomo_config(snapshot, bypass_iface.as_deref()))
                .map_err(|e| ProxyError::InvalidConfig(format!("failed to encode Mihomo config: {e}")))?;
        fs::write(&cfg_path, &cfg_json).map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to write Mihomo config: {e}"))
        })?;

        // Step 1: validate config with `mihomo -t` using async process + 10s timeout
        let mut test_cmd = tokio::process::Command::new(&snapshot.executable);
        test_cmd
            .args([
                "-t",
                "-d",
                &runtime_dir.to_string_lossy(),
                "-f",
                &cfg_path.to_string_lossy(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            test_cmd.creation_flags(CREATE_NO_WINDOW);
        }
        let test_out = tokio::time::timeout(Duration::from_secs(10), test_cmd.output())
            .await
            .map_err(|_| {
                ProxyError::InvalidConfig(
                    "Mihomo config validation (-t) timed out after 10s".into(),
                )
            })?;
        match test_out {
            Ok(out) if out.status.success() => {}
            Ok(out) => {
                let msg = String::from_utf8_lossy(&out.stderr);
                return Err(ProxyError::InvalidConfig(format!(
                    "Mihomo config validation (-t) failed: {}",
                    msg.trim()
                )));
            }
            Err(e) => {
                return Err(ProxyError::InvalidConfig(format!(
                    "failed to invoke Mihomo executable {}: {e}",
                    snapshot.executable
                )));
            }
        }

        // Step 2: launch Mihomo detached without console window and bind to Win32 Job Object (fail-closed)
        let mut cmd = Command::new(&snapshot.executable);
        cmd.args([
            "-d",
            &runtime_dir.to_string_lossy(),
            "-f",
            &cfg_path.to_string_lossy(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        let child = cmd
            .spawn()
            .map_err(|e| ProxyError::InvalidConfig(format!("failed to spawn Mihomo: {e}")))?;
        startup_guard.child = Some(child);
        #[cfg(windows)]
        if let Err(e) = job.assign_child(startup_guard.child.as_ref().expect("child present")) {
            return Err(ProxyError::InvalidConfig(format!(
                "failed to assign Mihomo child to Windows Job Object: {e}"
            )));
        }

        // Step 3: poll GET /proxies up to 10s (40 x 250ms)
        let mut ready = false;
        for _ in 0..40 {
            if let Some(child_ref) = startup_guard.child.as_mut() {
                if let Ok(Some(_)) = child_ref.try_wait() {
                    break;
                }
            }
            if Self::check_controller_ready(snapshot.api_port, &snapshot.secret, &expected).await {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        // Always unlink plaintext config file once Mihomo has loaded it into memory.
        startup_guard.remove_cfg_now();

        if !ready {
            return Err(ProxyError::InvalidConfig(
                "Mihomo core did not become ready within 10s".into(),
            ));
        }

        {
            // Keep lock order consistent with `stop_group` (`retired_groups -> snapshots -> children`)
            // so a concurrent `stop_group` can never race between retirement check and registration.
            let retired = self
                .retired_groups
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if retired.contains(&snapshot.group_id) {
                return Err(ProxyError::InvalidConfig(
                    "Mihomo group was retired during startup".into(),
                ));
            }
            if let Some(child) = startup_guard.disarm_into_child() {
                self.snapshots
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(snapshot.group_id.clone(), (snapshot.clone(), persistent));
                self.children
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(snapshot.group_id.clone(), child);
            }
        }
        Ok(())
    }

    /// Returns `true` if `group_id` still has a live (non-exited) Mihomo child process,
    /// without issuing a controller HTTP probe (safe for deciding whether a serving group
    /// has actually exited vs merely experiencing brief controller API latency).
    pub fn is_group_process_running(&self, group_id: &str) -> bool {
        let mut guard = self.children.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get_mut(group_id) {
            Some(child) => matches!(child.try_wait(), Ok(None)),
            None => false,
        }
    }

    /// Returns `true` if `group_id` has a live child process and responding controller API.
    pub async fn is_group_alive(&self, group_id: &str) -> bool {
        let exited = {
            let mut guard = self.children.lock().unwrap_or_else(|e| e.into_inner());
            match guard.get_mut(group_id) {
                Some(child) => matches!(child.try_wait(), Ok(Some(_)) | Err(_)),
                None => return false,
            }
        };
        if exited {
            return false;
        }
        let meta = {
            let guard = self.snapshots.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .get(group_id)
                .map(|(s, _)| (s.api_port, s.secret.clone(), s.nodes.iter().map(|n| n.node_name.clone()).collect::<Vec<_>>()))
        };
        match meta {
            Some((port, secret, names)) => Self::check_controller_ready(port, &secret, &names).await,
            None => true,
        }
    }

    /// Runtime watchdog check: inspects every managed Mihomo child with `try_wait()` and
    /// restarts any crashed core (bounded to 3 restarts / 5 minutes per group).
    /// Attempts same-port restart first so existing proxy URLs stay valid; if the original
    /// ports cannot be rebound, allocates fresh loopback ports and returns the updated
    /// `fingerprint -> ProxySpec` map so callers can hot-refresh active routers.
    pub async fn check_and_recover_dead_groups(&self) -> HashMap<String, crate::ProxySpec> {
        const MAX_RESTARTS_PER_WINDOW: usize = 3;
        const RESTART_WINDOW: Duration = Duration::from_secs(300);

        let _recover_guard = self.recover_lock.lock().await;

        let active_groups: Vec<(String, ManagedClashGroupSnapshot, bool)> = {
            self.snapshots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(gid, (snap, persistent))| (gid.clone(), snap.clone(), *persistent))
                .collect()
        };

        let dead_groups: Vec<(String, ManagedClashGroupSnapshot, bool)> = {
            let mut guard = self.children.lock().unwrap_or_else(|e| e.into_inner());
            let mut dead = Vec::new();
            for (gid, snap, persistent) in active_groups {
                let is_dead = match guard.get_mut(&gid) {
                    Some(child) => matches!(child.try_wait(), Ok(Some(_)) | Err(_)),
                    None => true,
                };
                if is_dead {
                    guard.remove(&gid);
                    dead.push((gid, snap, persistent));
                }
            }
            dead
        };

        let mut updated_specs: HashMap<String, crate::ProxySpec> = HashMap::new();
        for (gid, orig_snap, persistent) in dead_groups {
            // Re-check snapshot membership in case `stop_group` retired this group concurrently.
            let still_active = self
                .snapshots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&gid);
            if !still_active {
                continue;
            }
            let allowed = {
                let mut hist = self.restart_history.lock().unwrap_or_else(|e| e.into_inner());
                let now = std::time::Instant::now();
                let list = hist.entry(gid.clone()).or_default();
                list.retain(|ts| now.saturating_duration_since(*ts) <= RESTART_WINDOW);
                if list.len() >= MAX_RESTARTS_PER_WINDOW {
                    false
                } else {
                    list.push(now);
                    true
                }
            };
            if !allowed {
                eprintln!("[mihomo-watchdog] group {gid} exceeded restart budget (3/5m); skipping restart");
                continue;
            }
            eprintln!("[mihomo-watchdog] detected exited Mihomo core for group {gid}; attempting in-place restart");
            if self.start_from_snapshot(&orig_snap, persistent).await.is_ok() {
                if !self
                    .snapshots
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains_key(&gid)
                {
                    self.stop_group(&gid);
                    continue;
                }
                eprintln!("[mihomo-watchdog] group {gid} recovered in-place on original ports");
                continue;
            }
            // Fallback: rebind on fresh loopback ports if original ports were claimed.
            let Ok(ports) = reserve_free_loopback_ports(1 + orig_snap.nodes.len()) else {
                continue;
            };
            let mut new_snap = orig_snap.clone();
            new_snap.api_port = ports[0];
            for (idx, binding) in new_snap.nodes.iter_mut().enumerate() {
                binding.port = ports[1 + idx];
            }
            if self.start_from_snapshot(&new_snap, persistent).await.is_ok() {
                if !self
                    .snapshots
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains_key(&gid)
                {
                    self.stop_group(&gid);
                    continue;
                }
                if persistent {
                    if let Err(err) = self.save_snapshot(&new_snap) {
                        eprintln!(
                            "[mihomo-watchdog] group {gid} recovered on fresh ports but failed to persist snapshot: {err}"
                        );
                    }
                }
                eprintln!("[mihomo-watchdog] group {gid} recovered on fresh loopback ports");
                for binding in &new_snap.nodes {
                    let url = format!(
                        "http://{}:{}@127.0.0.1:{}/",
                        binding.username, binding.password, binding.port
                    );
                    if let Ok(spec) = crate::ProxySpec::parse(Some(&url)) {
                        updated_specs.insert(binding.fingerprint.clone(), spec);
                    }
                }
            }
        }
        updated_specs
    }

    pub fn stop_group(&self, group_id: &str) {
        self.retired_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(group_id.to_string());
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(group_id);
        self.restart_history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(group_id);
        if let Some(mut child) = self
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(group_id)
        {
            let _ = child.kill();
            let _ = child.wait();
        }
        let probe_dir = self.clash_dir().join(format!("probe-tmp-{group_id}"));
        if probe_dir.exists() {
            let _ = fs::remove_dir_all(probe_dir);
        }
    }

    pub fn stop_all(&self) {
        let mut retired = self
            .retired_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut snaps = self.snapshots.lock().unwrap_or_else(|e| e.into_inner());
        retired.extend(snaps.keys().cloned());
        snaps.clear();
        drop(snaps);
        drop(retired);
        self.restart_history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let keys: Vec<String> = {
            let mut guard = self.children.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::with_capacity(guard.len());
            for (k, mut child) in guard.drain() {
                let _ = child.kill();
                let _ = child.wait();
                out.push(k);
            }
            out
        };
        for group_id in keys {
            let probe_dir = self.clash_dir().join(format!("probe-tmp-{group_id}"));
            if probe_dir.exists() {
                let _ = fs::remove_dir_all(probe_dir);
            }
        }
    }

    fn save_snapshot(&self, snapshot: &ManagedClashGroupSnapshot) -> Result<()> {
        let dir = self.clash_dir();
        fs::create_dir_all(&dir).map_err(|e| {
            ProxyError::InvalidConfig(format!("failed to create clash-proxies dir: {e}"))
        })?;
        let bytes = serde_json::to_vec(snapshot)
            .map_err(|e| ProxyError::InvalidConfig(format!("serialize clash snapshot: {e}")))?;
        let enc = a3_win::dpapi::dpapi_protect_bytes(&bytes)
            .map_err(|e| ProxyError::InvalidConfig(format!("dpapi protect clash group: {e}")))?;
        use base64::Engine as _;
        let env = serde_json::to_vec(&json!({
            "schema": "tbh-dpapi-envelope-v1",
            "dpapi": base64::engine::general_purpose::STANDARD.encode(enc),
        }))
        .map_err(|e| ProxyError::InvalidConfig(format!("encode clash envelope: {e}")))?;
        let path = dir.join(format!("{}.dpapi.json", snapshot.group_id));
        fs::write(&path, env)
            .map_err(|e| ProxyError::InvalidConfig(format!("write clash snapshot: {e}")))?;
        Ok(())
    }

    /// Merges multiple persisted `ManagedClashGroupSnapshot`s sharing the same executable into
    /// consolidated snapshots (up to `MAX_PERSISTENT_GROUP_NODES` listeners per core), preserving
    /// every node's original `(port, username, password, raw_config)`, guaranteeing unique
    /// `node_name`s, and optionally omitting nodes whose ports are no longer active.
    pub fn consolidate_saved_snapshots(
        snapshots: &[ManagedClashGroupSnapshot],
        active_ports: Option<&HashSet<u16>>,
    ) -> Vec<ManagedClashGroupSnapshot> {
        let mut by_exe: std::collections::BTreeMap<String, Vec<ManagedClashNodeBinding>> =
            std::collections::BTreeMap::new();
        let mut seen_ports: HashSet<u16> = HashSet::new();
        for snap in snapshots {
            if snap.schema != "tbh-clash-group-v1" {
                continue;
            }
            for node in &snap.nodes {
                if let Some(allowed) = active_ports {
                    if !allowed.contains(&node.port) {
                        continue;
                    }
                }
                if !seen_ports.insert(node.port) {
                    continue;
                }
                by_exe
                    .entry(snap.executable.clone())
                    .or_default()
                    .push(node.clone());
            }
        }

        let mut out = Vec::new();
        for (exe, nodes) in by_exe {
            for (chunk_idx, chunk) in nodes.chunks(Self::MAX_PERSISTENT_GROUP_NODES).enumerate() {
                let mut normalized = Vec::with_capacity(chunk.len());
                for (i, n) in chunk.iter().enumerate() {
                    let mut cloned = n.clone();
                    let fp_prefix: String = cloned.fingerprint.chars().take(8).collect();
                    cloned.node_name = format!("tbh-c{chunk_idx}-n{i}-{fp_prefix}");
                    normalized.push(cloned);
                }
                let api_port = reserve_free_loopback_ports(1)
                    .ok()
                    .and_then(|v| v.first().copied())
                    .unwrap_or(0);
                out.push(ManagedClashGroupSnapshot {
                    schema: "tbh-clash-group-v1".to_string(),
                    group_id: format!("clash-consolidated-{chunk_idx}-{}", uuid::Uuid::new_v4()),
                    executable: exe.clone(),
                    api_port,
                    secret: random_hex_32(),
                    nodes: normalized,
                    created_at: chrono::Utc::now().timestamp_millis(),
                });
            }
        }
        out
    }

    fn load_saved_snapshots(&self) -> Vec<ManagedClashGroupSnapshot> {
        let mut snapshots = Vec::new();
        let dir = self.clash_dir();
        let Ok(entries) = fs::read_dir(&dir) else {
            return snapshots;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !name.starts_with("clash-proxy-import-") || !name.ends_with(".dpapi.json") {
                continue;
            }
            let Ok(raw) = fs::read(&path) else { continue };
            let Ok(val) = serde_json::from_slice::<Value>(&raw) else { continue };
            let Some(b64) = val.get("dpapi").and_then(Value::as_str) else { continue };
            use base64::Engine as _;
            let Ok(enc) = base64::engine::general_purpose::STANDARD.decode(b64.trim()) else {
                continue;
            };
            let Ok(dec) = a3_win::dpapi::dpapi_unprotect_bytes(&enc) else {
                continue;
            };
            let Ok(snapshot) = serde_json::from_slice::<ManagedClashGroupSnapshot>(&dec) else {
                continue;
            };
            if snapshot.schema == "tbh-clash-group-v1" {
                snapshots.push(snapshot);
            }
        }
        snapshots.sort_by_key(|s| (s.created_at, s.group_id.clone()));
        snapshots
    }

    /// Restores persisted `clash-proxy-import-*.dpapi.json` groups consolidated into as few
    /// Mihomo cores as possible (up to 128 listeners per core), automatically falling back to
    /// per-snapshot restoration if a consolidated config fails validation/startup.
    /// Returns `(cores_started, nodes_served)`.
    pub async fn restore_saved_groups_filtered(
        &self,
        active_ports: Option<&HashSet<u16>>,
    ) -> (usize, usize) {
        let saved = self.load_saved_snapshots();
        if saved.is_empty() {
            return (0, 0);
        }
        let consolidated = Self::consolidate_saved_snapshots(&saved, active_ports);
        if consolidated.is_empty() {
            return (0, 0);
        }

        let mut cores_started = 0usize;
        let mut nodes_served = 0usize;
        let mut consolidated_failed = false;
        for merged in &consolidated {
            if merged.api_port == 0 {
                consolidated_failed = true;
                break;
            }
            if self.start_from_snapshot(merged, true).await.is_ok() {
                cores_started += 1;
                nodes_served += merged.nodes.len();
            } else {
                consolidated_failed = true;
                break;
            }
        }
        if !consolidated_failed {
            return (cores_started, nodes_served);
        }

        // Fallback: stop any partial consolidated cores and start each saved snapshot individually
        // so one bad legacy node never blocks the remaining healthy groups.
        self.stop_all();
        let mut fb_cores = 0usize;
        let mut fb_nodes = 0usize;
        for snap in saved {
            let mut filtered_snap = snap;
            if let Some(allowed) = active_ports {
                filtered_snap.nodes.retain(|n| allowed.contains(&n.port));
            }
            if filtered_snap.nodes.is_empty() {
                continue;
            }
            if self.start_from_snapshot(&filtered_snap, true).await.is_ok() {
                fb_cores += 1;
                fb_nodes += filtered_snap.nodes.len();
            }
        }
        (fb_cores, fb_nodes)
    }

    /// Restores persisted `clash-proxy-import-*.dpapi.json` groups on startup.
    pub async fn restore_saved_groups(&self) -> Vec<String> {
        let (cores, _) = self.restore_saved_groups_filtered(None).await;
        if cores == 0 {
            return Vec::new();
        }
        self.children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }
}

impl Drop for ManagedMihomoPool {
    fn drop(&mut self) {
        self.stop_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_block_and_flow_clash_yaml_with_hosts_and_security_guards() {
        let yaml = r#"
hosts:
  my-edge.example: 203.0.113.42

proxies:
  - name: "剩余流量：120 GB"
    type: ss
    server: 1.1.1.1
    port: 443
    cipher: aes-256-gcm
    password: x
  - name: "JP-01"
    type: vmess
    server: my-edge.example
    port: 443
    uuid: 11111111-1111-1111-1111-111111111111
    tls: true
    ws-opts:
      path: /ws
  - { name: "SG-02", type: trojan, server: 198.51.100.7, port: 443, password: "abc", skip-cert-verify: true }
  - { name: "Chained", type: socks5, server: 198.51.100.8, port: 1080, dialer-proxy: "JP-01" }
"#;
        let strict = parse_clash_config(yaml, false).unwrap();
        assert_eq!(strict.skipped_info_rows, 1);
        assert_eq!(strict.nodes.len(), 3);

        let jp = strict.nodes.iter().find(|n| n.label == "JP-01").unwrap();
        assert!(jp.supported);
        assert_eq!(jp.raw_config["server"], "203.0.113.42");
        assert_eq!(jp.raw_config["sni"], "my-edge.example");
        assert_eq!(jp.raw_config["ws-opts"]["path"], "/ws");

        let sg = strict.nodes.iter().find(|n| n.label == "SG-02").unwrap();
        assert!(!sg.supported);
        assert!(sg.requires_insecure_tls);

        let chained = strict.nodes.iter().find(|n| n.label == "Chained").unwrap();
        assert!(!chained.supported);

        // When user explicitly approves allow_insecure_tls = true, SG-02 is accepted while dialer-proxy stays rejected.
        let relaxed = parse_clash_config(yaml, true).unwrap();
        let sg2 = relaxed.nodes.iter().find(|n| n.label == "SG-02").unwrap();
        assert!(sg2.supported);
        let chained2 = relaxed.nodes.iter().find(|n| n.label == "Chained").unwrap();
        assert!(!chained2.supported);
    }

    #[test]
    fn validates_subscription_url_ssrf_guard() {
        assert!(validate_subscription_url("https://sub.example.com/clash.yaml").is_ok());
        assert!(validate_subscription_url("http://sub.example.com/clash.yaml").is_err());
        assert!(validate_subscription_url("https://127.0.0.1/clash.yaml").is_err());
        assert!(validate_subscription_url("https://198.18.0.5/clash.yaml").is_err());
        assert!(validate_subscription_url("https://user:pass@sub.example.com/clash.yaml").is_err());
        assert!(validate_subscription_url("https://sub.example.com:8443/clash.yaml").is_err());
    }

    #[test]
    fn consolidates_multiple_clash_snapshots_into_single_core_and_filters_removed_ports() {
        let mk_node = |label: &str, fp: &str, port: u16, pw: &str| ManagedClashNodeBinding {
            label: label.into(),
            node_name: format!("tbh-n0-{}", &fp[..8]),
            fingerprint: fp.into(),
            port,
            username: "wog".into(),
            password: pw.into(),
            raw_config: json!({"name": label, "type": "ss", "server": "1.1.1.1", "port": 443}),
        };
        let mk_snap = |gid: &str, nodes: Vec<ManagedClashNodeBinding>| ManagedClashGroupSnapshot {
            schema: "tbh-clash-group-v1".into(),
            group_id: gid.into(),
            executable: r"C:\Program Files\Clash Verge\verge-mihomo.exe".into(),
            api_port: 40000,
            secret: "sec".into(),
            nodes,
            created_at: 1000,
        };

        let snaps = vec![
            mk_snap(
                "clash-proxy-import-1",
                vec![
                    mk_node("HK-01", "aaaaaaaa11111111", 51001, "pw1"),
                    mk_node("HK-02", "bbbbbbbb22222222", 51002, "pw2"),
                ],
            ),
            mk_snap(
                "clash-proxy-import-2",
                vec![
                    mk_node("JP-01", "aaaaaaaa99999999", 51003, "pw3"), // collides on node_name prefix!
                    mk_node("DE-01", "dddddddd44444444", 51004, "pw4"), // removed proxy
                ],
            ),
            mk_snap(
                "clash-proxy-import-3",
                vec![mk_node("SG-01", "eeeeeeee55555555", 51005, "pw5")],
            ),
        ];

        // Filter out removed port 51004 (DE-01): 3 saved groups merge into 1 single core serving 4 ports!
        let active_ports: HashSet<u16> = [51001, 51002, 51003, 51005].into_iter().collect();
        let merged = ManagedMihomoPool::consolidate_saved_snapshots(&snaps, Some(&active_ports));
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].nodes.len(), 4);
        assert!(merged[0].api_port > 0);
        let ports: Vec<u16> = merged[0].nodes.iter().map(|n| n.port).collect();
        assert_eq!(ports, vec![51001, 51002, 51003, 51005]);
        let pws: Vec<&str> = merged[0].nodes.iter().map(|n| n.password.as_str()).collect();
        assert_eq!(pws, vec!["pw1", "pw2", "pw3", "pw5"]);
        let names: HashSet<&str> = merged[0].nodes.iter().map(|n| n.node_name.as_str()).collect();
        assert_eq!(names.len(), 4, "all consolidated node_names must be unique");
    }

    #[test]
    fn startup_cleanup_guard_removes_plaintext_config_and_probe_dir_on_drop() {
        let base = std::env::temp_dir().join(format!("a3-clash-guard-{}", uuid::Uuid::new_v4()));
        let probe_dir = base.join("probe-tmp-test");
        fs::create_dir_all(&probe_dir).unwrap();
        let cfg = probe_dir.join("config-secret.yaml");
        fs::write(&cfg, b"secret: top-secret").unwrap();

        {
            let _guard = StartupCleanupGuard::new(cfg.clone(), Some(probe_dir.clone()));
            assert!(cfg.exists());
        }
        assert!(!cfg.exists(), "plaintext config must be deleted on drop");
        assert!(!probe_dir.exists(), "probe-tmp dir must be deleted on drop");

        // Disarming keeps runtime dir (for persistent/active groups) while deleting plaintext config.
        let keep_dir = base.join("persistent-runtime");
        fs::create_dir_all(&keep_dir).unwrap();
        let cfg2 = keep_dir.join("config-secret-2.yaml");
        fs::write(&cfg2, b"secret: top-secret-2").unwrap();
        let guard2 = StartupCleanupGuard::new(cfg2.clone(), Some(keep_dir.clone()));
        assert!(guard2.disarm_into_child().is_none());
        assert!(!cfg2.exists());
        assert!(keep_dir.exists());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn build_mihomo_config_applies_tun_bypass_interface_and_dns_only_when_present() {
        let snap = ManagedClashGroupSnapshot {
            schema: "tbh-clash-group-v1".into(),
            group_id: "g-tun".into(),
            executable: "verge-mihomo.exe".into(),
            api_port: 41000,
            secret: "sec".into(),
            nodes: vec![ManagedClashNodeBinding {
                label: "US-01".into(),
                node_name: "tbh-n0-11111111".into(),
                fingerprint: "1111111122222222".into(),
                port: 41001,
                username: "wog".into(),
                password: "pw".into(),
                raw_config: json!({ "type": "vless", "server": "us1.example.com", "port": 443 }),
            }],
            created_at: 1000,
        };

        let plain = ManagedMihomoPool::build_mihomo_config(&snap, None);
        assert!(plain.get("interface-name").is_none());
        assert_eq!(plain["dns"]["enable"], json!(false));

        let bypass = ManagedMihomoPool::build_mihomo_config(&snap, Some("以太网 2"));
        assert_eq!(bypass["interface-name"], json!("以太网 2"));
        assert_eq!(bypass["dns"]["enable"], json!(true));
        assert!(bypass["dns"]["nameserver"]
            .as_array()
            .is_some_and(|a| !a.is_empty()));
    }

    #[test]
    fn discover_clash_verge_remote_profiles_reads_all_remote_yamls_and_ignores_non_remote() {
        let base = std::env::temp_dir().join(format!("a3-cv-multi-{}", uuid::Uuid::new_v4()));
        let profiles = base.join("profiles");
        fs::create_dir_all(&profiles).unwrap();
        let runtime = base.join("clash-verge.yaml");
        fs::write(&runtime, "proxies: []\n").unwrap();
        fs::write(profiles.join("A_remote.yaml"), "proxies: []\n").unwrap();
        fs::write(profiles.join("B_remote.yaml"), "proxies: []\n").unwrap();
        fs::write(profiles.join("Merge.yaml"), "proxies: []\n").unwrap();
        fs::write(profiles.join("Script.js"), "function main(c){return c;}\n").unwrap();
        fs::write(
            base.join("profiles.yaml"),
            r#"
current: A_remote
items:
- uid: Merge
  type: merge
  file: Merge.yaml
- uid: Script
  type: script
  file: Script.js
- uid: B_remote
  type: remote
  name: Airport B
  file: B_remote.yaml
- uid: A_remote
  type: remote
  name: Airport A
  file: A_remote.yaml
- uid: BadTraversal
  type: remote
  file: ../evil.yaml
"#,
        )
        .unwrap();

        let found = discover_clash_verge_remote_profile_paths(&runtime);
        let names: Vec<String> = found
            .iter()
            .filter_map(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_string))
            .collect();
        assert_eq!(names, vec!["A_remote.yaml", "B_remote.yaml"]);

        // Non-clash-verge.yaml explicit file must never pull sibling profiles.
        let explicit = base.join("custom.yaml");
        fs::write(&explicit, "proxies: []\n").unwrap();
        assert!(discover_clash_verge_remote_profile_paths(&explicit).is_empty());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn parses_two_level_nested_ws_opts_headers_host_without_flattening() {
        let yaml = r#"
proxies:
  - name: HK-WS-01
    type: vmess
    server: hk1.example.com
    port: 443
    uuid: 11111111-1111-1111-1111-111111111111
    alterId: 0
    cipher: auto
    network: ws
    ws-opts:
      path: /ws-tunnel
      headers:
        Host: cdn.example.com
        X-Custom: ok
"#;
        let doc = parse_clash_config(yaml, false).expect("nested YAML parses");
        assert_eq!(doc.nodes.len(), 1);
        let raw = &doc.nodes[0].raw_config;
        assert_eq!(raw["ws-opts"]["path"], json!("/ws-tunnel"));
        assert_eq!(raw["ws-opts"]["headers"]["Host"], json!("cdn.example.com"));
        assert_eq!(raw["ws-opts"]["headers"]["X-Custom"], json!("ok"));
        assert!(raw["ws-opts"].get("Host").is_none());
    }

    #[test]
    fn parses_same_indent_yaml_sequence_under_nested_key() {
        let yaml = r#"
proxies:
  - name: SG-HY2-01
    type: vmess
    server: sg1.example.com
    port: 443
    uuid: 22222222-2222-2222-2222-222222222222
    alterId: 0
    cipher: auto
    alpn:
    - h2
    - http/1.1
    ws-opts:
      path: /ws
"#;
        let doc = parse_clash_config(yaml, false).expect("same-indent sequence parses");
        assert_eq!(doc.nodes.len(), 1);
        let raw = &doc.nodes[0].raw_config;
        assert_eq!(raw["alpn"], json!(["h2", "http/1.1"]));
        assert_eq!(raw["ws-opts"]["path"], json!("/ws"));
    }
}
