//! Async HTTPS JSON REST client for Dungekon Online (AppID 5639130).

use crate::types::{
    classify_op, ActOutcome, CharListResponse, OpCategory, OpOutcome, OpResponse, RowsResponse,
    TradePriceResponse, TradeResponse,
};
use crate::{DkoBackendConfig, DkoBackendError, Result};
use dko_protocol::constants::MAX_SYNC_BATCH;
use dko_protocol::wire::{
    format_backend_error, is_act_intent, json_as_i64, ActRequest, ActResponse, AuthSessionRequest,
    AuthSessionResponse, CharCreateRequest, CharSelectRequest, Segment, SelectResponse,
    SyncAckBody, SyncRequest, TermsAcceptRequest, TermsAcceptResponse,
};
use reqwest::header::RETRY_AFTER;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};
use std::time::Duration;

/// Stateful Bearer-authenticated REST client for one Dungekon Online account.
#[derive(Clone)]
pub struct DkoBackendClient {
    config: DkoBackendConfig,
    base_url: String,
    http: reqwest::Client,
    token: Option<String>,
}

impl std::fmt::Debug for DkoBackendClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DkoBackendClient")
            .field("base_url", &self.base_url)
            .field("has_token", &self.token.is_some())
            .field("allow_loopback", &self.config.allow_loopback)
            .field("allow_gameplay_writes", &self.config.allow_gameplay_writes)
            .field("allow_export_ops", &self.config.allow_export_ops)
            .finish()
    }
}

fn build_http_client(cfg: &DkoBackendConfig) -> Result<reqwest::Client> {
    let connect_timeout = cfg.request_timeout().min(Duration::from_secs(10));
    let mut builder = reqwest::Client::builder()
        .timeout(cfg.request_timeout())
        .connect_timeout(connect_timeout)
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(cfg.user_agent.clone());

    if let Some(proxy) = &cfg.proxy {
        let mut p = reqwest::Proxy::all(proxy.proxy_url())
            .map_err(|e| DkoBackendError::InvalidConfig(format!("invalid proxy url: {e}")))?;
        if let (Some(u), Some(pw)) = (&proxy.username, &proxy.password) {
            p = p.basic_auth(u, pw);
        }
        builder = builder.proxy(p);
    } else if cfg.allow_loopback {
        builder = builder.no_proxy();
    } else if cfg.allow_host_tun {
        // Explicit host-TUN opt-in (system TUN handles routing; never inherit random env proxies).
        builder = builder.no_proxy();
    } else {
        return Err(DkoBackendError::ProxyRequired);
    }

    builder
        .build()
        .map_err(|e| DkoBackendError::Transport {
            endpoint: "http_client_init",
            detail: e.to_string(),
        })
}

/// Extracts the exact verbatim JSON substring for top-level object field `key` without re-sorting
/// nested keys (preserves Godot `Dictionary` insertion order such as `hero.equip`).
fn extract_raw_json_field(body: &str, key: &str) -> Option<String> {
    let map: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
        serde_json::from_str(body).ok()?;
    map.get(key).map(|raw| raw.get().to_string())
}

fn parse_retry_after_secs(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn classify_http_error(
    endpoint: &'static str,
    status: u16,
    retry_after_s: Option<u64>,
    body_text: &str,
) -> DkoBackendError {
    let parsed = serde_json::from_str::<Value>(body_text).ok();
    let code = parsed
        .as_ref()
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let detail = format_backend_error(status, body_text);

    if code == "queue" {
        let pos = parsed
            .as_ref()
            .and_then(|v| v.get("pos"))
            .and_then(json_as_i64)
            .unwrap_or(1)
            .max(1);
        let eta_s = parsed
            .as_ref()
            .and_then(|v| v.get("eta_s"))
            .and_then(json_as_i64)
            .unwrap_or(0)
            .max(0);
        let retry_s = parsed
            .as_ref()
            .and_then(|v| v.get("retry_s"))
            .and_then(json_as_i64)
            .or_else(|| retry_after_s.map(|s| s as i64))
            .unwrap_or(5)
            .clamp(2, 30);
        return DkoBackendError::Queue {
            pos,
            eta_s,
            retry_s,
        };
    }

    if code == "banned" {
        let permanent = parsed
            .as_ref()
            .and_then(|v| v.get("permanent"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let remaining_s = parsed
            .as_ref()
            .and_then(|v| v.get("remaining"))
            .and_then(json_as_i64)
            .unwrap_or(0);
        let case_id: String = parsed
            .as_ref()
            .and_then(|v| v.get("case"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .chars()
            .take(40)
            .collect();
        return DkoBackendError::Banned {
            permanent,
            remaining_s,
            case_id,
        };
    }

    if status == 426 || code == "client_outdated" {
        return DkoBackendError::ClientOutdated { detail };
    }

    if code == "terms_version" {
        return DkoBackendError::TermsRequired { detail };
    }

    if status == 401 {
        if code == "session_replaced" {
            return DkoBackendError::SessionReplaced;
        }
        return DkoBackendError::SessionExpired { detail };
    }

    if status == 403 {
        return DkoBackendError::SessionExpired { detail };
    }

    if status == 409 && code == "no_char" {
        return DkoBackendError::NoChar;
    }

    if status == 429 {
        return DkoBackendError::RateLimited {
            retry_after_s: retry_after_s.unwrap_or(5).clamp(1, 120),
            detail,
        };
    }

    if matches!(status, 502 | 503 | 504) || status >= 500 {
        return DkoBackendError::ServerOverloaded {
            status,
            retry_after_s,
            detail,
        };
    }

    DkoBackendError::ServerRejected {
        endpoint,
        status,
        code,
        detail,
    }
}

impl DkoBackendClient {
    pub fn new(config: DkoBackendConfig) -> Result<Self> {
        let validated = config.validate()?;
        let http = build_http_client(&config)?;
        let base_url = validated.as_str().trim_end_matches('/').to_string();
        Ok(Self {
            config,
            base_url,
            http,
            token: None,
        })
    }

    pub fn config(&self) -> &DkoBackendConfig {
        &self.config
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn has_token(&self) -> bool {
        self.token.as_deref().is_some_and(|t| !t.is_empty())
    }

    pub fn set_token(&mut self, token: impl Into<String>) {
        let t = token.into();
        if t.trim().is_empty() {
            self.token = None;
        } else {
            self.token = Some(t);
        }
    }

    pub fn clear_token(&mut self) {
        self.token = None;
    }

    /// Rebuilds the underlying `reqwest::Client` connection pool while preserving the active
    /// Bearer token and config, immediately evicting half-open/stalled pooled sockets.
    pub fn reset_http_pool(&mut self) -> Result<()> {
        self.http = build_http_client(&self.config)?;
        Ok(())
    }

    fn require_token(&self) -> Result<&str> {
        self.token
            .as_deref()
            .filter(|t| !t.trim().is_empty())
            .ok_or(DkoBackendError::NotAuthenticated)
    }

    fn require_gameplay_writes(&self) -> Result<()> {
        if !self.config.allow_gameplay_writes {
            return Err(DkoBackendError::GameplayWritesDisabled);
        }
        Ok(())
    }

    fn require_export_ops(&self) -> Result<()> {
        self.require_gameplay_writes()?;
        if !self.config.allow_export_ops {
            return Err(DkoBackendError::ExportOpsDisabled);
        }
        Ok(())
    }

    fn require_trade_house_ops(&self) -> Result<()> {
        self.require_gameplay_writes()?;
        if !self.config.allow_trade_house_ops {
            return Err(DkoBackendError::TradeHouseOpsDisabled);
        }
        Ok(())
    }

    async fn post_raw<B: Serialize>(
        &self,
        endpoint: &'static str,
        auth_token: Option<&str>,
        body: &B,
        timeout: Duration,
    ) -> std::result::Result<(u16, Option<u64>, String), String> {
        let url = format!("{}{}", self.base_url, endpoint);
        let mut req = self
            .http
            .post(url)
            .timeout(timeout)
            .header("Accept", "application/json")
            .header("Content-Type", "application/json")
            .json(body);
        if let Some(tok) = auth_token {
            req = req.bearer_auth(tok);
        }
        let resp = req.send().await.map_err(|e| {
            let kind = if e.is_timeout() {
                "send_timeout"
            } else if e.is_connect() {
                "send_connect"
            } else {
                "send_error"
            };
            let mut cause = String::new();
            let mut cur = std::error::Error::source(&e);
            while let Some(src) = cur {
                if !cause.is_empty() {
                    cause.push_str(" -> ");
                }
                cause.push_str(&src.to_string());
                cur = src.source();
            }
            if cause.is_empty() {
                format!("{kind}: {e}")
            } else {
                format!("{kind}: {e} (cause: {cause})")
            }
        })?;
        let status = resp.status().as_u16();
        let retry_after = parse_retry_after_secs(resp.headers());
        let text = resp
            .text()
            .await
            .map_err(|e| format!("read_body_error(status={status}): {e}"))?;
        Ok((status, retry_after, text))
    }

    async fn post_json_with_raw<B: Serialize, T: DeserializeOwned>(
        &self,
        endpoint: &'static str,
        auth_required: bool,
        body: &B,
    ) -> Result<(T, String)> {
        let tok = if auth_required {
            Some(self.require_token()?)
        } else {
            None
        };
        let (status, retry_after, text) = self
            .post_raw(endpoint, tok, body, self.config.request_timeout())
            .await
            .map_err(|detail| DkoBackendError::Transport { endpoint, detail })?;

        if status != 200 {
            return Err(classify_http_error(endpoint, status, retry_after, &text));
        }

        let parsed = serde_json::from_str::<T>(&text).map_err(|e| {
            // Never echo `/auth/session` response bodies (which may contain a Bearer token).
            let detail = if endpoint == "/auth/session" {
                format!("{e} (auth response body redacted)")
            } else {
                format!("{e}; snippet={}", text.chars().take(160).collect::<String>())
            };
            DkoBackendError::Decode {
                endpoint,
                status,
                detail,
            }
        })?;
        Ok((parsed, text))
    }

    async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        endpoint: &'static str,
        auth_required: bool,
        body: &B,
    ) -> Result<T> {
        let (parsed, _) = self
            .post_json_with_raw(endpoint, auth_required, body)
            .await?;
        Ok(parsed)
    }

    // -------------------------------------------------------------------------
    // Authentication & Terms
    // -------------------------------------------------------------------------

    /// `POST /auth/session` using raw Steam WebAPI auth ticket bytes (`identity = "dungekon"`).
    /// Updates `self.token` on success.
    pub async fn auth_session(&mut self, ticket_bytes: &[u8]) -> Result<AuthSessionResponse> {
        if ticket_bytes.is_empty() {
            return Err(DkoBackendError::InvalidArgument(
                "steam ticket bytes must not be empty".into(),
            ));
        }
        let ticket_hex = hex::encode(ticket_bytes);
        self.auth_session_hex(&ticket_hex).await
    }

    /// `POST /auth/session` using lowercase hex Steam WebAPI ticket.
    /// Updates `self.token` on success.
    pub async fn auth_session_hex(&mut self, ticket_hex: &str) -> Result<AuthSessionResponse> {
        let trimmed = ticket_hex.trim();
        if trimmed.is_empty() || trimmed.len() % 2 != 0 || !trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(DkoBackendError::InvalidArgument(
                "ticket_hex must be non-empty even-length hex".into(),
            ));
        }
        let req = AuthSessionRequest {
            build: self.config.build.clone(),
            ck: self.config.client_hash.clone(),
            ticket: trimmed.to_ascii_lowercase(),
        };
        let resp: AuthSessionResponse = self.post_json("/auth/session", false, &req).await?;
        if resp.token.trim().is_empty() {
            return Err(DkoBackendError::Decode {
                endpoint: "/auth/session",
                status: 200,
                detail: "missing non-empty bearer token in 200 response".into(),
            });
        }
        self.token = Some(resp.token.clone());
        Ok(resp)
    }

    /// `POST /auth/terms` — accepts game terms version `v` (currently `3`).
    pub async fn accept_terms(&self, version: i64) -> Result<TermsAcceptResponse> {
        self.require_gameplay_writes()?;
        if version <= 0 {
            return Err(DkoBackendError::InvalidArgument(
                "terms version must be > 0".into(),
            ));
        }
        self.post_json("/auth/terms", true, &TermsAcceptRequest { v: version })
            .await
    }

    // -------------------------------------------------------------------------
    // Character Lifecycle
    // -------------------------------------------------------------------------

    /// `POST /char/create` — creates a character in `slot` and returns full adopted state.
    pub async fn char_create(&self, slot: i64, cls: &str, name: &str) -> Result<SelectResponse> {
        self.require_gameplay_writes()?;
        if slot < 0 {
            return Err(DkoBackendError::InvalidArgument("slot must be >= 0".into()));
        }
        let cls = cls.trim();
        let name = name.trim();
        if cls.is_empty() || name.is_empty() || name.chars().count() > 14 {
            return Err(DkoBackendError::InvalidArgument(
                "cls must be non-empty and name must be 1..=14 chars".into(),
            ));
        }
        let req = CharCreateRequest {
            slot,
            cls: cls.to_string(),
            name: name.to_string(),
        };
        let (mut sel, text): (SelectResponse, String) =
            self.post_json_with_raw("/char/create", true, &req).await?;
        sel.raw_state_json = extract_raw_json_field(&text, "state");
        Ok(sel)
    }

    /// `POST /char/select` — enters an existing character slot and returns full adopted state.
    pub async fn char_select(&self, slot: i64) -> Result<SelectResponse> {
        self.require_gameplay_writes()?;
        if slot < 0 {
            return Err(DkoBackendError::InvalidArgument("slot must be >= 0".into()));
        }
        let (mut sel, text): (SelectResponse, String) = self
            .post_json_with_raw("/char/select", true, &CharSelectRequest { slot })
            .await?;
        sel.raw_state_json = extract_raw_json_field(&text, "state");
        Ok(sel)
    }

    /// `POST /char/leave` — leaves the active character back to character selection.
    pub async fn char_leave(&self) -> Result<CharListResponse> {
        self.require_gameplay_writes()?;
        self.post_json("/char/leave", true, &serde_json::json!({}))
            .await
    }

    /// `POST /char/delete` — permanently deletes a character slot (explicit opt-in required).
    pub async fn char_delete(&self, slot: i64) -> Result<CharListResponse> {
        self.require_gameplay_writes()?;
        if !self.config.allow_char_delete {
            return Err(DkoBackendError::CharDeleteDisabled);
        }
        if slot < 0 {
            return Err(DkoBackendError::InvalidArgument("slot must be >= 0".into()));
        }
        self.post_json("/char/delete", true, &CharSelectRequest { slot })
            .await
    }

    // -------------------------------------------------------------------------
    // Segment Sync & Resync
    // -------------------------------------------------------------------------

    /// `POST /resync` — fetches authoritative server character state snapshot.
    pub async fn resync(&self) -> Result<SelectResponse> {
        let (mut sel, text): (SelectResponse, String) = self
            .post_json_with_raw("/resync", true, &serde_json::json!({}))
            .await?;
        sel.raw_state_json = extract_raw_json_field(&text, "state");
        Ok(sel)
    }

    /// `POST /sync` — uploads up to `MAX_SYNC_BATCH` (16) simulation segments.
    pub async fn sync(&self, segments: &[Segment]) -> Result<SyncAckBody> {
        self.require_gameplay_writes()?;
        if segments.is_empty() {
            return Err(DkoBackendError::InvalidArgument(
                "sync requires at least 1 segment".into(),
            ));
        }
        if segments.len() > MAX_SYNC_BATCH {
            return Err(DkoBackendError::InvalidArgument(format!(
                "sync batch size {} exceeds MAX_SYNC_BATCH ({MAX_SYNC_BATCH})",
                segments.len()
            )));
        }
        let req = SyncRequest {
            segments: segments.to_vec(),
        };
        let (mut ack, text): (SyncAckBody, String) =
            self.post_json_with_raw("/sync", true, &req).await?;
        if let Some(ref mut r) = ack.resync {
            if let Some(raw_resync) = extract_raw_json_field(&text, "resync") {
                r.raw_state_json = extract_raw_json_field(&raw_resync, "state");
            }
        }
        Ok(ack)
    }

    // -------------------------------------------------------------------------
    // Server-Rolled /act & Authoritative /op (Zero Silent Retry -> BlockedUnknown)
    // -------------------------------------------------------------------------

    /// `POST /act` — executes a server-rolled intent (`upgrade`, `reforge`, `research`, `forge`,
    /// `pet_pull`, `sigil_buy`, `tool_use`, `sigil_fuse`) with idempotency key `rid`.
    ///
    /// NEVER silently retries on timeout, disconnect, malformed body, or 5xx; returns
    /// `Ok(ActOutcome::BlockedUnknown { rid, reason })` instead.
    pub async fn act(&self, req: &ActRequest) -> Result<ActOutcome> {
        self.require_gameplay_writes()?;
        let tok = self.require_token()?;
        if req.rid.trim().is_empty() {
            return Err(DkoBackendError::EmptyRid);
        }
        if req.segments.len() > MAX_SYNC_BATCH {
            return Err(DkoBackendError::InvalidArgument(format!(
                "act segments {} exceeds MAX_SYNC_BATCH ({MAX_SYNC_BATCH})",
                req.segments.len()
            )));
        }
        let action = req
            .intent
            .get("a")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !is_act_intent(action) {
            return Err(DkoBackendError::InvalidArgument(format!(
                "intent action '{action}' is not a valid ACT_INTENTS member"
            )));
        }

        let (status, retry_after, text) = match self
            .post_raw("/act", Some(tok), req, self.config.request_timeout())
            .await
        {
            Ok(v) => v,
            Err(reason) => {
                return Ok(ActOutcome::BlockedUnknown {
                    rid: req.rid.clone(),
                    reason,
                });
            }
        };

        // Auth / ban / client-outdated are definite control errors before body inspection.
        if matches!(status, 401 | 403 | 426) {
            return Err(classify_http_error("/act", status, retry_after, &text));
        }

        // 5xx, 3xx redirects, 408/499 timeouts, or unexpected non-200 2xx after dispatch are ambiguous.
        if status >= 500
            || (300..400).contains(&status)
            || matches!(status, 408 | 499)
            || ((200..300).contains(&status) && status != 200)
        {
            return Ok(ActOutcome::BlockedUnknown {
                rid: req.rid.clone(),
                reason: format_backend_error(status, &text),
            });
        }

        let raw_val: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                return Ok(ActOutcome::BlockedUnknown {
                    rid: req.rid.clone(),
                    reason: format!("malformed json response (status={status}): {e}"),
                });
            }
        };

        // Mirrors Godot NetClient.act: `resync` may be returned on 200 or 409.
        if raw_val.get("resync").is_some_and(|v| v.is_object()) {
            let ack: SyncAckBody = match serde_json::from_value(raw_val.clone()) {
                Ok(a) => a,
                Err(e) => {
                    return Ok(ActOutcome::BlockedUnknown {
                        rid: req.rid.clone(),
                        reason: format!("invalid resync payload in /act (status={status}): {e}"),
                    });
                }
            };
            if let Some(resync) = ack.resync.clone() {
                let reason = ack
                    .rejected
                    .as_ref()
                    .map(|r| r.reason.clone())
                    .filter(|r| !r.is_empty())
                    .unwrap_or_else(|| "out_of_sync".to_string());
                return Ok(ActOutcome::Resync {
                    reason,
                    resync: Box::new(resync),
                    ack,
                });
            }
        }

        if status != 200 {
            let code = raw_val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let ack = serde_json::from_value::<SyncAckBody>(raw_val).ok();
            return Ok(ActOutcome::Rejected {
                status,
                code,
                detail: format_backend_error(status, &text),
                ack,
            });
        }

        let parsed: ActResponse = match serde_json::from_value(raw_val) {
            Ok(r) => r,
            Err(e) => {
                return Ok(ActOutcome::BlockedUnknown {
                    rid: req.rid.clone(),
                    reason: format!("failed to decode 200 ActResponse: {e}"),
                });
            }
        };

        if !parsed.error.is_empty() {
            return Ok(ActOutcome::Rejected {
                status: 200,
                code: parsed.error.clone(),
                detail: format!("dko_http_200: {}", parsed.error),
                ack: Some(parsed.ack),
            });
        }

        Ok(ActOutcome::Applied { response: parsed })
    }

    /// `POST /op` — executes an authoritative server op with idempotency key `rid` and 30s timeout.
    ///
    /// Enforces `OpCategory` policy gates (`ForbiddenOp`, `GameplayWritesDisabled`, `ExportOpsDisabled`),
    /// inserts `op`/`tick`/`t`/`rid` AFTER `args` so args can never spoof protocol fields, and NEVER
    /// silently retries on post-send uncertainty (`OpOutcome::BlockedUnknown`).
    pub async fn op(
        &self,
        op_name: &str,
        tick: u64,
        transient: &Value,
        rid: &str,
        args: Map<String, Value>,
    ) -> Result<OpOutcome> {
        let cat = classify_op(op_name);
        match cat {
            OpCategory::Forbidden => {
                return Err(DkoBackendError::ForbiddenOp {
                    op: op_name.to_string(),
                });
            }
            OpCategory::Unknown => {
                return Err(DkoBackendError::InvalidArgument(format!(
                    "unknown /op operation '{op_name}'"
                )));
            }
            OpCategory::ReadOnly => {}
            OpCategory::GameplayWrite => {
                self.require_gameplay_writes()?;
            }
            OpCategory::SteamExportWrite => {
                self.require_export_ops()?;
            }
            OpCategory::TradeHouseWrite => {
                self.require_trade_house_ops()?;
            }
        }

        let tok = self.require_token()?;
        if rid.trim().is_empty() {
            return Err(DkoBackendError::EmptyRid);
        }
        if !transient.is_object() {
            return Err(DkoBackendError::InvalidArgument(
                "op transient snapshot 't' must be a JSON object".into(),
            ));
        }

        let mut body = args;
        body.insert("op".to_string(), Value::String(op_name.to_string()));
        body.insert("tick".to_string(), Value::from(tick));
        body.insert("t".to_string(), transient.clone());
        body.insert("rid".to_string(), Value::String(rid.to_string()));

        let (status, retry_after, text) = match self
            .post_raw("/op", Some(tok), &Value::Object(body), self.config.op_timeout())
            .await
        {
            Ok(v) => v,
            Err(reason) => {
                return Ok(OpOutcome::BlockedUnknown {
                    op: op_name.to_string(),
                    rid: rid.to_string(),
                    reason,
                });
            }
        };

        if matches!(status, 401 | 403 | 426) {
            return Err(classify_http_error("/op", status, retry_after, &text));
        }

        if status >= 500
            || (300..400).contains(&status)
            || matches!(status, 408 | 499)
            || ((200..300).contains(&status) && status != 200)
        {
            return Ok(OpOutcome::BlockedUnknown {
                op: op_name.to_string(),
                rid: rid.to_string(),
                reason: format_backend_error(status, &text),
            });
        }

        let raw_val: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                return Ok(OpOutcome::BlockedUnknown {
                    op: op_name.to_string(),
                    rid: rid.to_string(),
                    reason: format!("malformed json response (status={status}): {e}"),
                });
            }
        };

        if raw_val.get("resync").is_some_and(|v| v.is_object()) {
            let resync: SelectResponse = match serde_json::from_value(raw_val["resync"].clone()) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(OpOutcome::BlockedUnknown {
                        op: op_name.to_string(),
                        rid: rid.to_string(),
                        reason: format!("invalid resync payload in /op (status={status}): {e}"),
                    });
                }
            };
            let mut resync = resync;
            if let Some(raw_resync) = extract_raw_json_field(&text, "resync") {
                resync.raw_state_json = extract_raw_json_field(&raw_resync, "state");
            }
            let reason = raw_val
                .get("rejected")
                .and_then(|r| r.get("reason"))
                .and_then(Value::as_str)
                .or_else(|| raw_val.get("error").and_then(Value::as_str))
                .filter(|s| !s.is_empty())
                .unwrap_or("out_of_sync")
                .to_string();
            return Ok(OpOutcome::Resync {
                reason,
                resync: Box::new(resync),
            });
        }

        if status != 200 {
            let code = raw_val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            return Ok(OpOutcome::Rejected {
                status,
                code,
                detail: format_backend_error(status, &text),
            });
        }

        if raw_val.get("state").is_some_and(|v| v.is_object()) {
            let mut parsed: OpResponse = match serde_json::from_value(raw_val) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(OpOutcome::BlockedUnknown {
                        op: op_name.to_string(),
                        rid: rid.to_string(),
                        reason: format!("failed to decode 200 OpResponse: {e}"),
                    });
                }
            };
            parsed.raw_state_json = extract_raw_json_field(&text, "state");
            return Ok(OpOutcome::Adopted {
                response: Box::new(parsed),
            });
        }

        if let Some(err) = raw_val
            .get("error")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return Ok(OpOutcome::Rejected {
                status: 200,
                code: err.to_string(),
                detail: format!("dko_http_200: {err}"),
            });
        }

        if cat == OpCategory::ReadOnly {
            let shop = raw_val.get("shop").cloned().unwrap_or(Value::Null);
            let order = raw_val.get("order").and_then(json_as_i64).unwrap_or(0);
            return Ok(OpOutcome::ShopOnly { shop, order });
        }

        // Write op returned HTTP 200 with neither `state` nor `resync` nor `error` -> ambiguous!
        Ok(OpOutcome::BlockedUnknown {
            op: op_name.to_string(),
            rid: rid.to_string(),
            reason: "ambiguous HTTP 200 /op response missing state/resync/error".to_string(),
        })
    }

    // -------------------------------------------------------------------------
    // Typed /op Convenience Wrappers
    // -------------------------------------------------------------------------

    pub async fn op_auction_upload(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        item_id: i64,
    ) -> Result<OpOutcome> {
        let mut args = Map::new();
        args.insert("id".to_string(), Value::from(item_id));
        self.op("auction_upload", tick, transient, rid, args).await
    }

    pub async fn op_auction_withdraw_listing(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        lid: i64,
    ) -> Result<OpOutcome> {
        let mut args = Map::new();
        args.insert("lid".to_string(), Value::from(lid));
        self.op("auction_withdraw", tick, transient, rid, args)
            .await
    }

    pub async fn op_auction_withdraw_received(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        iid: &str,
    ) -> Result<OpOutcome> {
        if iid.trim().is_empty() {
            return Err(DkoBackendError::InvalidArgument(
                "iid must not be empty".into(),
            ));
        }
        let mut args = Map::new();
        args.insert("iid".to_string(), Value::String(iid.to_string()));
        self.op("auction_withdraw", tick, transient, rid, args)
            .await
    }

    pub async fn op_steam_sync(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
    ) -> Result<OpOutcome> {
        self.op("steam_sync", tick, transient, rid, Map::new())
            .await
    }

    pub async fn op_mail_claim(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        mail_id: i64,
    ) -> Result<OpOutcome> {
        let mut args = Map::new();
        args.insert("id".to_string(), Value::from(mail_id));
        self.op("mail_claim", tick, transient, rid, args).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn op_th_list(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        item_id: i64,
        price: i64,
        cur: &str,
        list_type: &str,
        dur: i64,
        start: i64,
    ) -> Result<OpOutcome> {
        if !matches!(cur, "gold" | "stars") {
            return Err(DkoBackendError::InvalidArgument(format!(
                "invalid th_list currency '{cur}' (expected 'gold' or 'stars')"
            )));
        }
        if !matches!(list_type, "fix" | "auc") {
            return Err(DkoBackendError::InvalidArgument(format!(
                "invalid th_list type '{list_type}' (expected 'fix' or 'auc')"
            )));
        }
        if (list_type == "fix" && !matches!(dur, 0 | 1))
            || (list_type == "auc" && !matches!(dur, 0..=2))
        {
            return Err(DkoBackendError::InvalidArgument(format!(
                "invalid th_list dur index {dur} for type '{list_type}'"
            )));
        }
        let mut args = Map::new();
        args.insert("id".to_string(), Value::from(item_id));
        args.insert("price".to_string(), Value::from(price));
        args.insert("cur".to_string(), Value::String(cur.to_string()));
        args.insert("type".to_string(), Value::String(list_type.to_string()));
        args.insert("dur".to_string(), Value::from(dur));
        args.insert("start".to_string(), Value::from(start));
        self.op("th_list", tick, transient, rid, args).await
    }

    pub async fn op_th_cancel(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
        lid: i64,
    ) -> Result<OpOutcome> {
        let mut args = Map::new();
        args.insert("lid".to_string(), Value::from(lid));
        self.op("th_cancel", tick, transient, rid, args).await
    }

    pub async fn op_th_collect(
        &self,
        tick: u64,
        transient: &Value,
        rid: &str,
    ) -> Result<OpOutcome> {
        self.op("th_collect", tick, transient, rid, Map::new())
            .await
    }

    // -------------------------------------------------------------------------
    // Read-Only Market & Leaderboard Views
    // -------------------------------------------------------------------------

    /// `POST /trade` — read-only Trading House listings & inbox browse.
    pub async fn trade_view(&self, filter: &Value) -> Result<TradeResponse> {
        self.post_json("/trade", true, filter).await
    }

    /// `POST /trade_price` — read-only Trading House historical price points.
    pub async fn trade_price(&self, hist_key: &str, cur: &str) -> Result<TradePriceResponse> {
        self.post_json(
            "/trade_price",
            true,
            &serde_json::json!({ "hk": hist_key, "cur": cur }),
        )
        .await
    }

    /// `POST /rank` — read-only leaderboard query.
    pub async fn rank(&self, board: &str, cls: &str, page: i64) -> Result<RowsResponse> {
        self.post_json(
            "/rank",
            true,
            &serde_json::json!({ "board": board, "cls": cls, "page": page }),
        )
        .await
    }

    /// `POST /uber_first` — read-only uber boss first-kill board.
    pub async fn uber_first(&self, boss_id: &str) -> Result<RowsResponse> {
        self.post_json("/uber_first", true, &serde_json::json!({ "id": boss_id }))
            .await
    }
}
