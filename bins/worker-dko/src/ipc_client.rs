//! Typed client for `steam-core` internal `hub-ipc-v1` endpoints for Dungekon Online
//! (`AppID 5639130`, WebApi identity `"dungekon"`).
//!
//! Strictly communicates over loopback with `no_proxy()` and attaches the per-instance
//! `x-hub-worker-token` header on every request.

use base64::Engine as _;
use platform_ipc::{
    DkoSimStepRequest, DkoSimStepResponse, DkoTradeOrder, DkoTradeOrderStatus,
    DkoTradePollRequest, DkoTradePollResponse, DkoTradeReportRequest, DkoTradeReportResponse,
    MarketEnqueueRequest, MarketEnqueueResponse,
    PresenceLeaseRequest, PresenceLeaseResponse, PriceSnapshotRequest, PriceSnapshotResponse,
    ProxyLeaseRequest, ProxyLeaseResponse, ProxyReportTransportErrorRequest,
    ProxyReportTransportErrorResponse, ReleaseClientRequest, ReleaseClientResponse,
    ReleaseTicketRequest, SteamInventoryRequest, SteamInventoryResponse, TicketLeaseRequest,
    TicketLeaseResponse, WorkerAccountReport, WorkerHeartbeatRequest, WorkerIpcErrorKind,
    WorkerPingRequest, WorkerPingResponse, WorkerRegisterRequest, WorkerRegisterResponse,
    IDENTITY_DKO, PROTOCOL_VERSION,
};
use std::time::Duration;

pub(crate) const IPC_PING_TIMEOUT_SECS: u64 = 5;
pub(crate) const IPC_HEARTBEAT_TIMEOUT_SECS: u64 = 10;
pub(crate) const IPC_FAST_TIMEOUT_SECS: u64 = 15;
pub(crate) const IPC_CM_TICKET_TIMEOUT_SECS: u64 = 55;
const MAX_DRAIN_ERROR_BODY_BYTES: u64 = 65_536;

pub(crate) fn classify_reqwest_error(err: &reqwest::Error) -> WorkerIpcErrorKind {
    if err.is_timeout() {
        WorkerIpcErrorKind::Timeout
    } else if err.is_connect() {
        WorkerIpcErrorKind::Connect
    } else if err.is_decode() {
        WorkerIpcErrorKind::Parse
    } else {
        WorkerIpcErrorKind::Other
    }
}

pub(crate) fn classify_http_status(code: u16) -> WorkerIpcErrorKind {
    match code {
        400..=499 => WorkerIpcErrorKind::Http4xx,
        500..=599 => WorkerIpcErrorKind::Http5xx,
        _ => WorkerIpcErrorKind::Other,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct IpcCallFailure {
    pub(crate) kind: WorkerIpcErrorKind,
    pub(crate) status: Option<u16>,
}

async fn drain_small_body(resp: reqwest::Response) {
    if resp
        .content_length()
        .is_none_or(|len| len <= MAX_DRAIN_ERROR_BODY_BYTES)
    {
        let _ = resp.bytes().await;
    }
}

pub(crate) fn sanitize_error_text(raw: &str) -> String {
    let mut s: String = raw.chars().filter(|c| !c.is_control()).collect();
    let mut search_from = 0usize;
    while let Some(rel_pos) = s[search_from..].find("://") {
        let after_scheme = search_from + rel_pos + 3;
        let rest = &s[after_scheme..];
        let delim = rest
            .find(|c: char| c.is_whitespace() || c == '/' || c == '?' || c == '"' || c == '\'')
            .unwrap_or(rest.len());
        if let Some(at_pos) = rest[..delim].rfind('@') {
            s.replace_range(after_scheme..after_scheme + at_pos + 1, "<redacted>@");
            search_from = after_scheme + "<redacted>@".len();
        } else {
            search_from = after_scheme + delim;
        }
    }
    let lower = s.to_ascii_lowercase();
    if lower.contains("eyjhbgci")
        || lower.contains("refreshtoken")
        || lower.contains("identitysecret")
        || lower.contains("steamloginsecure")
        || lower.contains("bearer ")
        || lower.contains("token=")
        || lower.contains("auth=")
        || lower.contains("\"token\"")
        || lower.contains("\"ticket\"")
        || lower.contains("\"password\"")
    {
        return "ipc_error_redacted".to_string();
    }
    s.chars().take(180).collect()
}

fn extract_ipc_error_detail(body: &str) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_str(body).ok()?;
    let raw = parsed
        .get("error")
        .and_then(|v| v.as_str().or_else(|| v.get("message").and_then(|m| m.as_str())))
        .or_else(|| parsed.get("message").and_then(|v| v.as_str()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let clean = sanitize_error_text(trimmed);
    (!clean.is_empty()).then_some(clean)
}

#[derive(Clone)]
pub struct CoreIpcClient {
    http: reqwest::Client,
    base_url: String,
    worker_id: String,
    worker_token: String,
    game_code: String,
    app_id: u32,
    ping_timeout: Duration,
    heartbeat_timeout: Duration,
    fast_timeout: Duration,
    cm_ticket_timeout: Duration,
}

impl CoreIpcClient {
    pub fn new(
        core_url: &str,
        worker_id: impl Into<String>,
        worker_token: impl Into<String>,
        game_code: impl Into<String>,
        app_id: u32,
    ) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .build()
            .map_err(|e| format!("ipc_client_init: {e}"))?;
        Ok(Self {
            http,
            base_url: core_url.trim_end_matches('/').to_string(),
            worker_id: worker_id.into(),
            worker_token: worker_token.into(),
            game_code: game_code.into(),
            app_id,
            ping_timeout: Duration::from_secs(IPC_PING_TIMEOUT_SECS),
            heartbeat_timeout: Duration::from_secs(IPC_HEARTBEAT_TIMEOUT_SECS),
            fast_timeout: Duration::from_secs(IPC_FAST_TIMEOUT_SECS),
            cm_ticket_timeout: Duration::from_secs(IPC_CM_TICKET_TIMEOUT_SECS),
        })
    }

    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    pub async fn register(
        &self,
        pid: u32,
        display_name: &str,
        readonly_probe: bool,
    ) -> Result<WorkerRegisterResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/workers/register", self.base_url))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&WorkerRegisterRequest {
                worker_id: self.worker_id.clone(),
                game_code: self.game_code.clone(),
                display_name: display_name.to_string(),
                app_id: self.app_id,
                identity: IDENTITY_DKO.into(),
                pid,
                protocol_version: PROTOCOL_VERSION.into(),
                readonly_probe,
            })
            .send()
            .await
            .map_err(|e| format!("register_err: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("register_http_{}", resp.status().as_u16()));
        }
        resp.json::<WorkerRegisterResponse>()
            .await
            .map_err(|e| format!("register_parse: {e}"))
    }

    pub(crate) async fn ping(
        &self,
        req: &WorkerPingRequest,
    ) -> Result<WorkerPingResponse, IpcCallFailure> {
        let resp = self
            .http
            .post(format!("{}/internal/workers/ping", self.base_url))
            .timeout(self.ping_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(req)
            .send()
            .await
            .map_err(|e| IpcCallFailure {
                kind: classify_reqwest_error(&e),
                status: None,
            })?;
        let status = resp.status();
        let code = status.as_u16();
        if !status.is_success() {
            drain_small_body(resp).await;
            return Err(IpcCallFailure {
                kind: classify_http_status(code),
                status: Some(code),
            });
        }
        resp.json::<WorkerPingResponse>()
            .await
            .map_err(|_| IpcCallFailure {
                kind: WorkerIpcErrorKind::Parse,
                status: Some(code),
            })
    }

    pub(crate) async fn heartbeat_with_diag(
        &self,
        pid: u32,
        accounts: Vec<WorkerAccountReport>,
    ) -> Result<u16, IpcCallFailure> {
        let resp = self
            .http
            .post(format!("{}/internal/workers/heartbeat", self.base_url))
            .timeout(self.heartbeat_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&WorkerHeartbeatRequest {
                worker_id: self.worker_id.clone(),
                pid,
                accounts,
            })
            .send()
            .await
            .map_err(|e| IpcCallFailure {
                kind: classify_reqwest_error(&e),
                status: None,
            })?;
        let status = resp.status();
        let code = status.as_u16();
        drain_small_body(resp).await;
        if !status.is_success() {
            return Err(IpcCallFailure {
                kind: classify_http_status(code),
                status: Some(code),
            });
        }
        Ok(code)
    }

    pub async fn acquire_presence(&self, steam_id: &str) -> Result<PresenceLeaseResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/steam/acquire-presence", self.base_url))
            .timeout(self.cm_ticket_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&PresenceLeaseRequest {
                worker_id: self.worker_id.clone(),
                steam_id: steam_id.to_string(),
                app_id: self.app_id,
                identity: IDENTITY_DKO.into(),
            })
            .send()
            .await
            .map_err(|e| format!("presence_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let detail = extract_ipc_error_detail(&body);
            return Err(match detail {
                Some(d) => format!("presence_http_{}: {d}", status.as_u16()),
                None => format!("presence_http_{}", status.as_u16()),
            });
        }
        resp.json::<PresenceLeaseResponse>()
            .await
            .map_err(|e| format!("presence_parse: {e}"))
    }

    /// Acquires a Steam WebAPI ticket (`identity = "dungekon"`) and decodes its base64 bytes.
    /// In live mode, strictly fails closed on invalid base64 and returns any un-released lease
    /// so the caller can enqueue it into `PendingTicketReleases`.
    pub async fn acquire_ticket_bytes(
        &self,
        steam_id: &str,
        ensure_free_license: bool,
        strict_base64: bool,
    ) -> Result<(TicketLeaseResponse, Vec<u8>), (String, Option<String>)> {
        let resp = self
            .http
            .post(format!("{}/internal/steam/ticket", self.base_url))
            .timeout(self.cm_ticket_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&TicketLeaseRequest {
                worker_id: self.worker_id.clone(),
                steam_id: steam_id.to_string(),
                app_id: self.app_id,
                identity: IDENTITY_DKO.into(),
                ensure_free_license,
            })
            .send()
            .await
            .map_err(|e| (format!("ticket_err: {e}"), None))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            if ensure_free_license
                && status.as_u16() == 403
                && body.contains("FREE_LICENSE_CLAIM_DISABLED")
            {
                return Box::pin(self.acquire_ticket_bytes(steam_id, false, strict_base64)).await;
            }
            let detail = extract_ipc_error_detail(&body);
            let msg = match detail {
                Some(d) => format!("ticket_http_{}: {d}", status.as_u16()),
                None => format!("ticket_http_{}", status.as_u16()),
            };
            return Err((msg, None));
        }
        let parsed = resp
            .json::<TicketLeaseResponse>()
            .await
            .map_err(|e| (format!("ticket_parse: {e}"), None))?;
        let trimmed_bytes = parsed.ticket_b64.trim().as_bytes().to_vec();
        match base64::engine::general_purpose::STANDARD.decode(&trimmed_bytes) {
            Ok(bytes) if !bytes.is_empty() => Ok((parsed, bytes)),
            _ if !strict_base64 && !trimmed_bytes.is_empty() => Ok((parsed, trimmed_bytes)),
            _ => {
                let released = self.release_ticket_with_retry(steam_id, &parsed.lease).await;
                Err((
                    "invalid_steam_ticket_b64".into(),
                    (!released).then_some(parsed.lease),
                ))
            }
        }
    }

    pub async fn release_ticket_with_retry(&self, steam_id: &str, lease: &str) -> bool {
        for attempt in 0..2 {
            let res = self
                .http
                .post(format!("{}/internal/steam/release-ticket", self.base_url))
                .timeout(self.fast_timeout)
                .header("x-hub-worker-token", &self.worker_token)
                .json(&ReleaseTicketRequest {
                    worker_id: self.worker_id.clone(),
                    steam_id: steam_id.to_string(),
                    lease: lease.to_string(),
                })
                .send()
                .await;
            if let Ok(r) = res {
                let ok = r.status().is_success();
                drain_small_body(r).await;
                if ok {
                    return true;
                }
            }
            if attempt == 0 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        false
    }

    pub async fn release_client(&self) -> Result<ReleaseClientResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/steam/release-client", self.base_url))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&ReleaseClientRequest {
                worker_id: self.worker_id.clone(),
            })
            .send()
            .await
            .map_err(|e| format!("release_client_err: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("release_client_http_{}", resp.status().as_u16()));
        }
        resp.json::<ReleaseClientResponse>()
            .await
            .map_err(|e| format!("release_client_parse: {e}"))
    }

    pub async fn fetch_proxy_lease(&self, steam_id: &str) -> Result<ProxyLeaseResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/proxy/lease", self.base_url))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&ProxyLeaseRequest {
                worker_id: self.worker_id.clone(),
                steam_id: steam_id.to_string(),
            })
            .send()
            .await
            .map_err(|e| format!("proxy_lease_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let detail = extract_ipc_error_detail(&body);
            return Err(match detail {
                Some(d) => format!("proxy_lease_http_{}: {d}", status.as_u16()),
                None => format!("proxy_lease_http_{}", status.as_u16()),
            });
        }
        resp.json::<ProxyLeaseResponse>()
            .await
            .map_err(|e| format!("proxy_lease_parse: {e}"))
    }

    pub async fn report_proxy_transport_error(
        &self,
        steam_id: &str,
        error: &str,
        proxy_label: Option<&str>,
        exit_ip: Option<&str>,
    ) -> Result<ProxyReportTransportErrorResponse, String> {
        let resp = self
            .http
            .post(format!(
                "{}/internal/proxy/report-transport-error",
                self.base_url
            ))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&ProxyReportTransportErrorRequest {
                worker_id: self.worker_id.clone(),
                steam_id: steam_id.to_string(),
                error: sanitize_error_text(error),
                proxy_label: proxy_label
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                exit_ip: exit_ip
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
            })
            .send()
            .await
            .map_err(|e| format!("proxy_report_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            drain_small_body(resp).await;
            return Err(format!("proxy_report_http_{}", status.as_u16()));
        }
        resp.json::<ProxyReportTransportErrorResponse>()
            .await
            .map_err(|e| format!("proxy_report_parse: {e}"))
    }

    #[allow(dead_code)]
    pub async fn fetch_steam_inventory(
        &self,
        steam_id: &str,
        context_id: u32,
    ) -> Result<SteamInventoryResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/steam/inventory", self.base_url))
            .timeout(self.cm_ticket_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&SteamInventoryRequest {
                worker_id: self.worker_id.clone(),
                steam_id: steam_id.to_string(),
                app_id: self.app_id,
                context_id: Some(context_id),
            })
            .send()
            .await
            .map_err(|e| format!("steam_inventory_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let detail = extract_ipc_error_detail(&body);
            return Err(match detail {
                Some(d) => format!("steam_inventory_http_{}: {d}", status.as_u16()),
                None => format!("steam_inventory_http_{}", status.as_u16()),
            });
        }
        resp.json::<SteamInventoryResponse>()
            .await
            .map_err(|e| format!("steam_inventory_parse: {e}"))
    }

    pub async fn fetch_price_snapshot(&self) -> Result<PriceSnapshotResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/market/price-snapshot", self.base_url))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(&PriceSnapshotRequest {
                worker_id: self.worker_id.clone(),
                app_id: self.app_id,
            })
            .send()
            .await
            .map_err(|e| format!("price_snapshot_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            drain_small_body(resp).await;
            return Err(format!("price_snapshot_http_{}", status.as_u16()));
        }
        resp.json::<PriceSnapshotResponse>()
            .await
            .map_err(|e| format!("price_snapshot_parse: {e}"))
    }

    pub async fn enqueue_market_asset(
        &self,
        req: &MarketEnqueueRequest,
    ) -> Result<MarketEnqueueResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/market/enqueue", self.base_url))
            .timeout(self.fast_timeout)
            .header("x-hub-worker-token", &self.worker_token)
            .json(req)
            .send()
            .await
            .map_err(|e| format!("market_enqueue_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let detail = extract_ipc_error_detail(&body);
            return Err(match detail {
                Some(d) => format!("market_enqueue_http_{}: {d}", status.as_u16()),
                None => format!("market_enqueue_http_{}", status.as_u16()),
            });
        }
        resp.json::<MarketEnqueueResponse>()
            .await
            .map_err(|e| format!("market_enqueue_parse: {e}"))
    }

    /// Executes one bit-exact `Sim.step()` segment against the core-supervised official Godot 4.6.2
    /// `DungekonOnline.pck` engine (`POST /internal/dko/sim-step`).
    pub async fn dko_sim_step(&self, req: &DkoSimStepRequest) -> Result<DkoSimStepResponse, String> {
        let resp = self
            .http
            .post(format!("{}/internal/dko/sim-step", self.base_url))
            .timeout(Duration::from_secs(20))
            .header("x-hub-worker-token", &self.worker_token)
            .json(req)
            .send()
            .await
            .map_err(|e| format!("dko_sim_step_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let detail = extract_ipc_error_detail(&body);
            return Err(match detail {
                Some(d) => format!("dko_sim_step_http_{}: {d}", status.as_u16()),
                None => format!("dko_sim_step_http_{}", status.as_u16()),
            });
        }
        resp.json::<DkoSimStepResponse>()
            .await
            .map_err(|e| format!("dko_sim_step_parse: {e}"))
    }

    pub async fn dko_trade_poll(
        &self,
        steam_id: Option<String>,
        max_items: Option<usize>,
    ) -> Result<Vec<DkoTradeOrder>, String> {
        let req = DkoTradePollRequest {
            worker_id: self.worker_id.clone(),
            steam_id,
            max_items,
        };
        let resp = self
            .http
            .post(format!("{}/internal/dko/trade/poll", self.base_url))
            .timeout(Duration::from_secs(IPC_PING_TIMEOUT_SECS))
            .header("x-hub-worker-token", &self.worker_token)
            .json(&req)
            .send()
            .await
            .map_err(|e| format!("dko_trade_poll_err: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("dko_trade_poll_http_{}", status.as_u16()));
        }
        resp.json::<DkoTradePollResponse>()
            .await
            .map(|r| r.orders)
            .map_err(|e| format!("dko_trade_poll_parse: {e}"))
    }

    pub async fn dko_trade_report(
        &self,
        order_id: &str,
        status: DkoTradeOrderStatus,
        message: Option<String>,
        result: Option<serde_json::Value>,
    ) -> Result<(), String> {
        let req = DkoTradeReportRequest {
            worker_id: self.worker_id.clone(),
            order_id: order_id.to_string(),
            status,
            message,
            result,
        };
        let resp = self
            .http
            .post(format!("{}/internal/dko/trade/report", self.base_url))
            .timeout(Duration::from_secs(IPC_HEARTBEAT_TIMEOUT_SECS))
            .header("x-hub-worker-token", &self.worker_token)
            .json(&req)
            .send()
            .await
            .map_err(|e| format!("dko_trade_report_err: {e}"))?;
        let st = resp.status();
        if !st.is_success() {
            return Err(format!("dko_trade_report_http_{}", st.as_u16()));
        }
        let _ = resp.json::<DkoTradeReportResponse>().await;
        Ok(())
    }
}
