use std::net::IpAddr;
use std::time::{Duration, Instant};

use reqwest::header::HeaderMap;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{AccountHttpClient, ProxySpec};

#[derive(Debug, Clone)]
pub struct ProbeEndpoints {
    pub exit_url: String,
    pub steam_url: String,
    pub backend_url: String,
    pub allow_loopback: bool,
    pub verify_steam_cm_ws: bool,
    pub verify_community: bool,
}

impl Default for ProbeEndpoints {
    fn default() -> Self {
        Self {
            exit_url: "https://api.ipify.org?format=json".to_string(),
            steam_url: "https://api.steampowered.com/ISteamDirectory/GetCMListForConnect/v1/?cellid=0&cmtype=websockets".to_string(),
            backend_url: "https://api.dungekon.com/health".to_string(),
            allow_loopback: false,
            verify_steam_cm_ws: true,
            verify_community: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyProbeReport {
    pub ok: bool,
    pub exit: Option<String>,
    pub steam_ok: bool,
    pub backend_ok: bool,
    pub latency_ms: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DoubleProbeReport {
    pub ok: bool,
    pub fixed_exit: bool,
    pub exit: Option<String>,
    pub first_exit: Option<String>,
    pub second_exit: Option<String>,
    pub steam_ok: bool,
    pub backend_ok: bool,
    pub latency_ms: u64,
    pub error: Option<String>,
}

fn parse_exit_ip(body: &str) -> Option<String> {
    if let Ok(val) = serde_json::from_str::<Value>(body) {
        if let Some(ip) = val.get("ip").and_then(Value::as_str).map(str::trim) {
            if ip.parse::<IpAddr>().is_ok() {
                return Some(ip.to_string());
            }
        }
    }
    let trimmed = body.trim();
    if trimmed.parse::<IpAddr>().is_ok() {
        return Some(trimmed.to_string());
    }
    None
}

fn extract_cm_websocket_urls(body: &str, allow_loopback: bool) -> Vec<String> {
    let Ok(val) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let Some(list) = val.pointer("/response/serverlist").and_then(Value::as_array) else {
        return Vec::new();
    };

    #[derive(Clone)]
    struct Candidate {
        url: String,
        dc: String,
        wtd_load: f64,
        load: f64,
        orig_idx: usize,
    }

    let mut seen_urls = std::collections::HashSet::new();
    let mut candidates: Vec<Candidate> = Vec::new();
    for (orig_idx, item) in list.iter().enumerate() {
        if let Some(kind) = item.get("type").and_then(Value::as_str) {
            if !kind.eq_ignore_ascii_case("websockets") {
                continue;
            }
        }
        let Some(ep) = item.get("endpoint").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        if ep.is_empty()
            || ep.contains('/')
            || ep.contains('@')
            || ep.bytes().any(|b| b.is_ascii_whitespace())
        {
            continue;
        }
        let Some((host, port_str)) = ep.rsplit_once(':') else {
            continue;
        };
        let Ok(port) = port_str.parse::<u16>() else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let lower_host = host.to_ascii_lowercase();
        let url = if allow_loopback && (lower_host == "127.0.0.1" || lower_host == "localhost") {
            format!("http://{host}:{port}/cmsocket/")
        } else if port == 443 && crate::allowed_account_target(&lower_host, 443) {
            format!("https://{lower_host}/cmsocket/")
        } else {
            continue;
        };
        if !seen_urls.insert(url.clone()) {
            continue;
        }
        let dc = item
            .get("dc")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                lower_host
                    .strip_suffix(".steamserver.net")
                    .and_then(|p| p.split_once('-').map(|(_, region)| region.to_string()))
                    .unwrap_or_else(|| lower_host.clone())
            });
        let wtd_load = item
            .get("wtd_load")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(10_000.0);
        let load = item
            .get("load")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(10_000.0);
        candidates.push(Candidate {
            url,
            dc,
            wtd_load,
            load,
            orig_idx,
        });
    }

    candidates.sort_by(|a, b| {
        a.wtd_load
            .total_cmp(&b.wtd_load)
            .then_with(|| a.load.total_cmp(&b.load))
            .then_with(|| a.orig_idx.cmp(&b.orig_idx))
    });

    // Deduplicate across up to 4 distinct datacenters so one cross-ocean degraded DC never kills a healthy proxy.
    const MAX_CM_PROBE_URLS: usize = 4;
    let mut urls = Vec::with_capacity(MAX_CM_PROBE_URLS);
    let mut used_dcs = std::collections::HashSet::new();
    let mut picked = std::collections::HashSet::new();
    for c in &candidates {
        if urls.len() >= MAX_CM_PROBE_URLS {
            break;
        }
        if used_dcs.insert(c.dc.clone()) {
            picked.insert(c.url.clone());
            urls.push(c.url.clone());
        }
    }
    if urls.len() < MAX_CM_PROBE_URLS {
        for c in &candidates {
            if urls.len() >= MAX_CM_PROBE_URLS {
                break;
            }
            if picked.insert(c.url.clone()) {
                urls.push(c.url.clone());
            }
        }
    }
    urls
}

async fn probe_steam_cm_websocket(
    spec: &ProxySpec,
    cm_urls: &[String],
    timeout: Duration,
    loopback_only: bool,
) -> std::result::Result<(), String> {
    if cm_urls.is_empty() {
        return Err("Steam CM 列表未包含可用 WebSocket 端点".to_string());
    }
    let headers = vec![
        ("Upgrade".to_string(), "websocket".to_string()),
        ("Connection".to_string(), "Upgrade".to_string()),
        (
            "Sec-WebSocket-Key".to_string(),
            "dGhlIHNhbXBsZSBub25jZQ==".to_string(),
        ),
        ("Sec-WebSocket-Version".to_string(), "13".to_string()),
    ];
    let per_try_timeout = timeout.min(Duration::from_secs(10));
    let mut last_err = String::new();
    for url in cm_urls {
        match crate::raw_http1::request_raw(
            spec,
            "GET",
            url,
            &headers,
            None,
            per_try_timeout,
            loopback_only,
        )
        .await
        {
            Ok(resp) if resp.status == 101 => return Ok(()),
            Ok(resp) => {
                last_err = format!("{url} 返回 HTTP {}", resp.status);
            }
            Err(err) => {
                last_err = format!("{url} 失败: {err}");
            }
        }
    }
    Err(format!("Steam CM WebSocket 握手失败: {last_err}"))
}

async fn run_get(client: &AccountHttpClient, url: &str) -> std::result::Result<(u16, String), String> {
    let resp = client
        .request(Method::GET, url, HeaderMap::new(), &[])
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
    let limited = if bytes.len() > 256 * 1024 {
        &bytes[..256 * 1024]
    } else {
        &bytes[..]
    };
    let text = String::from_utf8_lossy(limited).to_string();
    Ok((status, text))
}

/// Probes a proxy end-to-end against exit-IP echo, Steam CM directory, and TBH BACKND time endpoint.
/// Never falls back to direct when `spec` is `ProxySpec::ProxyUrl`.
pub async fn probe_proxy_with_endpoints(
    spec: &ProxySpec,
    timeout: Duration,
    require_exit: bool,
    endpoints: &ProbeEndpoints,
) -> ProxyProbeReport {
    let start = Instant::now();
    let loopback_only = endpoints.allow_loopback && matches!(spec, ProxySpec::Direct);
    let client = match AccountHttpClient::new_formal(spec.clone(), timeout, loopback_only) {
        Ok(c) => c,
        Err(err) => {
            return ProxyProbeReport {
                ok: false,
                exit: None,
                steam_ok: false,
                backend_ok: false,
                latency_ms: start.elapsed().as_millis() as u64,
                error: Some(err.to_string()),
            };
        }
    };

    let check_community = endpoints.verify_community && !endpoints.allow_loopback;
    let (exit_res, steam_res, backend_res, community_res) = tokio::join!(
        async {
            if require_exit {
                Some(run_get(&client, &endpoints.exit_url).await)
            } else {
                None
            }
        },
        run_get(&client, &endpoints.steam_url),
        run_get(&client, &endpoints.backend_url),
        async {
            if check_community {
                Some(run_get(&client, "https://steamcommunity.com/market/").await)
            } else {
                None
            }
        },
    );

    let latency_ms = start.elapsed().as_millis() as u64;
    let mut errors = Vec::new();

    let exit = match exit_res {
        None => None,
        Some(Ok((status, body))) if (200..300).contains(&status) => match parse_exit_ip(&body) {
            Some(ip) => Some(ip),
            None => {
                errors.push("出口 IP 回显格式无效".to_string());
                None
            }
        },
        Some(Ok((status, _))) => {
            errors.push(format!("出口 IP 检测返回 HTTP {status}"));
            None
        }
        Some(Err(e)) => {
            errors.push(format!("出口 IP 检测失败: {e}"));
            None
        }
    };

    let mut steam_cm_urls = Vec::new();
    let mut steam_ok = match steam_res {
        Ok((status, body)) if (200..300).contains(&status) => {
            steam_cm_urls = extract_cm_websocket_urls(&body, endpoints.allow_loopback);
            let valid_list = serde_json::from_str::<Value>(&body)
                .ok()
                .and_then(|v| {
                    v.pointer("/response/serverlist")
                        .and_then(Value::as_array)
                        .map(|a| !a.is_empty())
                })
                .unwrap_or(false);
            if !valid_list {
                errors.push("Steam 目录响应格式无效（可能被劫持或拦截）".to_string());
            }
            valid_list
        }
        Ok((status, _)) => {
            errors.push(format!("Steam 连通检测返回 HTTP {status}"));
            false
        }
        Err(e) => {
            errors.push(format!("Steam 连通检测失败: {e}"));
            false
        }
    };

    if let Some(comm_out) = community_res {
        match comm_out {
            Ok((status, _)) if (200..400).contains(&status) => {}
            Ok((status, _)) if status == 403 || status == 429 => {
                errors.push(format!("Steam 社区 WAF/限流拦截（HTTP {status}）"));
                steam_ok = false;
            }
            Ok((status, _)) => {
                errors.push(format!("Steam 社区检测返回 HTTP {status}"));
                steam_ok = false;
            }
            Err(e) => {
                errors.push(format!("Steam 社区连通检测失败: {e}"));
                steam_ok = false;
            }
        }
    }

    if steam_ok && endpoints.verify_steam_cm_ws {
        if let Err(cm_err) =
            probe_steam_cm_websocket(spec, &steam_cm_urls, timeout, loopback_only).await
        {
            errors.push(cm_err);
            steam_ok = false;
        }
    }

    let backend_ok = match backend_res {
        Ok((status, _)) if (200..300).contains(&status) => true,
        Ok((status, _)) => {
            errors.push(format!("Traymon 后端检测返回 HTTP {status}"));
            false
        }
        Err(e) => {
            errors.push(format!("Traymon 后端检测失败: {e}"));
            false
        }
    };

    let ok = steam_ok && backend_ok && (!require_exit || exit.is_some());
    ProxyProbeReport {
        ok,
        exit,
        steam_ok,
        backend_ok,
        latency_ms,
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("；"))
        },
    }
}

pub async fn probe_proxy(spec: &ProxySpec, timeout: Duration, require_exit: bool) -> ProxyProbeReport {
    probe_proxy_with_endpoints(spec, timeout, require_exit, &ProbeEndpoints::default()).await
}

/// Cyber-aligned double-probe stability check: runs two consecutive probes and requires
/// both to pass with identical public exit IP before marking a node as `fixedExit`.
pub async fn double_probe_proxy_with_endpoints(
    spec: &ProxySpec,
    timeout: Duration,
    endpoints: &ProbeEndpoints,
) -> DoubleProbeReport {
    let mut first = probe_proxy_with_endpoints(spec, timeout, true, endpoints).await;
    // One short retry on live transient failure prevents single-packet jitter from falsely killing healthy nodes.
    if !first.ok && !endpoints.allow_loopback {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        first = probe_proxy_with_endpoints(spec, timeout, true, endpoints).await;
    }
    if !first.ok {
        return DoubleProbeReport {
            ok: false,
            fixed_exit: false,
            exit: first.exit.clone(),
            first_exit: first.exit,
            second_exit: None,
            steam_ok: first.steam_ok,
            backend_ok: first.backend_ok,
            latency_ms: first.latency_ms,
            error: first.error,
        };
    }
    // Second probe verifies fixed exit IP & HTTP stability (Steam CM WebSocket + Community already verified on first probe).
    let mut second_endpoints = endpoints.clone();
    second_endpoints.verify_steam_cm_ws = false;
    second_endpoints.verify_community = false;
    let second = probe_proxy_with_endpoints(spec, timeout, true, &second_endpoints).await;
    if !second.ok {
        return DoubleProbeReport {
            ok: false,
            fixed_exit: false,
            exit: None,
            first_exit: first.exit,
            second_exit: second.exit,
            steam_ok: second.steam_ok,
            backend_ok: second.backend_ok,
            latency_ms: first.latency_ms.max(second.latency_ms),
            error: second.error.or_else(|| Some("第二次出口复检未通过".into())),
        };
    }
    let fixed_exit = first.exit.is_some() && first.exit == second.exit;
    DoubleProbeReport {
        ok: fixed_exit,
        fixed_exit,
        exit: if fixed_exit { first.exit.clone() } else { None },
        first_exit: first.exit.clone(),
        second_exit: second.exit.clone(),
        steam_ok: first.steam_ok && second.steam_ok,
        backend_ok: first.backend_ok && second.backend_ok,
        latency_ms: (first.latency_ms + second.latency_ms) / 2,
        error: if fixed_exit {
            None
        } else {
            Some(format!(
                "两次探测出口 IP 不一致（{} vs {}），非固定出口",
                first.exit.as_deref().unwrap_or("?"),
                second.exit.as_deref().unwrap_or("?")
            ))
        },
    }
}

pub async fn double_probe_proxy(spec: &ProxySpec, timeout: Duration) -> DoubleProbeReport {
    double_probe_proxy_with_endpoints(spec, timeout, &ProbeEndpoints::default()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_mock_probe_server(exit_ips: Vec<&'static str>, cm_ws_ok: bool) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else { break };
                let ips = exit_ips.clone();
                let counter = counter.clone();
                let host_port = addr.to_string();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/");
                    if path.starts_with("/cmsocket/") {
                        let resp = if cm_ws_ok {
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
                        } else {
                            "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        };
                        let _ = stream.write_all(resp.as_bytes()).await;
                        return;
                    }
                    let body = if path.starts_with("/ip") {
                        let idx = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let ip = ips.get(idx).or_else(|| ips.last()).copied().unwrap_or("1.2.3.4");
                        format!("{{\"ip\":\"{ip}\"}}")
                    } else if path.starts_with("/steam") {
                        format!(
                            "{{\"response\":{{\"serverlist\":[{{\"endpoint\":\"{host_port}\",\"type\":\"websockets\"}}]}}}}"
                        )
                    } else {
                        "{\"utcTime\":\"2026-11-22T00:00:00Z\"}".to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn double_probe_detects_fixed_vs_rotating_exit() {
        let base_fixed = spawn_mock_probe_server(vec!["203.0.113.10", "203.0.113.10"], true).await;
        let ep_fixed = ProbeEndpoints {
            exit_url: format!("{base_fixed}/ip"),
            steam_url: format!("{base_fixed}/steam"),
            backend_url: format!("{base_fixed}/time"),
            allow_loopback: true,
            verify_steam_cm_ws: true,
            verify_community: false,
        };
        let r1 = double_probe_proxy_with_endpoints(&ProxySpec::Direct, Duration::from_secs(5), &ep_fixed).await;
        assert!(r1.ok && r1.fixed_exit, "unexpected error: {:?}", r1.error);
        assert_eq!(r1.exit.as_deref(), Some("203.0.113.10"));
        assert!(r1.steam_ok && r1.backend_ok);

        let base_rot = spawn_mock_probe_server(vec!["203.0.113.10", "203.0.113.11"], true).await;
        let ep_rot = ProbeEndpoints {
            exit_url: format!("{base_rot}/ip"),
            steam_url: format!("{base_rot}/steam"),
            backend_url: format!("{base_rot}/time"),
            allow_loopback: true,
            verify_steam_cm_ws: true,
            verify_community: false,
        };
        let r2 = double_probe_proxy_with_endpoints(&ProxySpec::Direct, Duration::from_secs(5), &ep_rot).await;
        assert!(!r2.ok && !r2.fixed_exit);
        assert_eq!(r2.first_exit.as_deref(), Some("203.0.113.10"));
        assert_eq!(r2.second_exit.as_deref(), Some("203.0.113.11"));

        // Proxy passes HTTPS directory/exit/backend probes but blocks Steam CM WebSocket 101 -> MUST fail closed!
        let base_no_cm = spawn_mock_probe_server(vec!["203.0.113.10", "203.0.113.10"], false).await;
        let ep_no_cm = ProbeEndpoints {
            exit_url: format!("{base_no_cm}/ip"),
            steam_url: format!("{base_no_cm}/steam"),
            backend_url: format!("{base_no_cm}/time"),
            allow_loopback: true,
            verify_steam_cm_ws: true,
            verify_community: false,
        };
        let r3 = double_probe_proxy_with_endpoints(&ProxySpec::Direct, Duration::from_secs(5), &ep_no_cm).await;
        assert!(!r3.ok && !r3.steam_ok);
        assert!(r3.error.as_deref().unwrap_or("").contains("Steam CM WebSocket"));

        // Formal CM endpoint extractor MUST skip non-443 ports, sort by wtd_load, and deduplicate by datacenter (`dc`).
        let cm_list = r#"{"response":{"serverlist":[
            {"endpoint":"cmp2-tyo3.steamserver.net:27019","type":"websockets","dc":"tyo3","wtd_load":10.0},
            {"endpoint":"ext1-scl1.steamserver.net:443","type":"websockets","dc":"scl1","wtd_load":30.0},
            {"endpoint":"ext2-scl1.steamserver.net:443","type":"websockets","dc":"scl1","wtd_load":31.0},
            {"endpoint":"ext1-hkg1.steamserver.net:443","type":"websockets","dc":"hkg1","wtd_load":35.0},
            {"endpoint":"cmp1-sgp1.steamserver.net:443","type":"websockets","dc":"sgp1","wtd_load":40.0}
        ]}}"#;
        let extracted = extract_cm_websocket_urls(cm_list, false);
        assert_eq!(
            extracted,
            vec![
                "https://ext1-scl1.steamserver.net/cmsocket/",
                "https://ext1-hkg1.steamserver.net/cmsocket/",
                "https://cmp1-sgp1.steamserver.net/cmsocket/",
                "https://ext2-scl1.steamserver.net/cmsocket/",
            ]
        );
    }
}
