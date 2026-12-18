//! Dynamic Steam CM endpoint discovery, multi-datacenter (`dc`) deduplication,
//! health/latency scoring, and pre-auth-only connection failover.
//!
//! Safety invariant:
//! - Automatic CM endpoint failover is STRICTLY restricted to `stage == "connect"`
//!   (before any credentials, refresh tokens, or ticket operations are sent).
//! - Failures at `authenticate`, `logon`, `ticket`, `RateLimitExceeded`, or opaque
//!   `Timeout` are NEVER replayed on another endpoint.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use a3_proxy::{raw_http1, ProxySpec};
use serde_json::Value;

use crate::{
    validate_cm_endpoint, Result, SteamConnectRequest, SteamConnectResult, SteamError,
    SteamSessionProvider,
};

pub const CM_DIRECTORY_URL: &str =
    "https://api.steampowered.com/ISteamDirectory/GetCMListForConnect/v1/?cellid=0&cmtype=websockets";

/// Cross-region static `:443` fallback endpoints used only if the Steam CM directory API
/// is unreachable or returns no valid `:443` endpoints.
pub const DEFAULT_FALLBACK_CM_ENDPOINTS: &[&str] = &[
    "cmp2-sgp1.steamserver.net:443",
    "cmp1-hkg1.steamserver.net:443",
    "cmp1-fra1.steamserver.net:443",
    "cmp1-iad1.steamserver.net:443",
];

const DIRECTORY_CACHE_TTL_MS: i64 = 10 * 60 * 1_000;
const DIRECTORY_FAIL_RETRY_MS: i64 = 60 * 1_000;
const DIRECTORY_FETCH_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_CACHE_SCOPES: usize = 128;
const ENDPOINT_COOLDOWN_BASE_MS: i64 = 3 * 60 * 1_000;
const ENDPOINT_COOLDOWN_MAX_MS: i64 = 10 * 60 * 1_000;
const DEFAULT_MAX_FAILOVER_ATTEMPTS: usize = 3;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Extracts the datacenter code from a validated Steam CM endpoint (`cmp2-sgp1.steamserver.net:443` -> `"sgp1"`).
pub fn extract_cm_dc_from_endpoint(endpoint: &str) -> String {
    let host = endpoint.split(':').next().unwrap_or(endpoint);
    let prefix = host.strip_suffix(".steamserver.net").unwrap_or(host);
    prefix
        .split_once('-')
        .map(|(_, dc)| dc.to_ascii_lowercase())
        .filter(|dc| !dc.is_empty())
        .unwrap_or_else(|| host.to_ascii_lowercase())
}

/// Parses Valve's `GetCMListForConnect` JSON response into validated `:443` WebSocket CM endpoints,
/// sorted by `(wtd_load, load)` ascending and deduplicated across datacenters (`dc`) so failover
/// spans distinct regions instead of retrying the same degraded datacenter.
pub fn parse_cm_directory_endpoints(body: &str, max_candidates: usize) -> Vec<String> {
    if max_candidates == 0 {
        return Vec::new();
    }
    let Ok(val) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let Some(list) = val.pointer("/response/serverlist").and_then(Value::as_array) else {
        return Vec::new();
    };

    #[derive(Clone)]
    struct Candidate {
        endpoint: String,
        dc: String,
        wtd_load: f64,
        load: f64,
        orig_idx: usize,
    }

    let mut seen_ep: HashSet<String> = HashSet::new();
    let mut candidates: Vec<Candidate> = Vec::new();

    for (orig_idx, item) in list.iter().enumerate() {
        if let Some(kind) = item.get("type").and_then(Value::as_str) {
            if !kind.eq_ignore_ascii_case("websockets") {
                continue;
            }
        }
        let Some(ep_raw) = item.get("endpoint").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        let ep = ep_raw.to_ascii_lowercase();
        if validate_cm_endpoint(&ep).is_err() || !seen_ep.insert(ep.clone()) {
            continue;
        }
        let dc = item
            .get("dc")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| extract_cm_dc_from_endpoint(&ep));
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
            endpoint: ep,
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

    // Pass 1: pick the lowest-load endpoint from each distinct datacenter (`dc`).
    let mut picked: Vec<String> = Vec::with_capacity(max_candidates);
    let mut used_dcs: HashSet<String> = HashSet::new();
    let mut picked_set: HashSet<String> = HashSet::new();

    for c in &candidates {
        if picked.len() >= max_candidates {
            break;
        }
        if used_dcs.insert(c.dc.clone()) {
            picked_set.insert(c.endpoint.clone());
            picked.push(c.endpoint.clone());
        }
    }

    // Pass 2: if fewer than `max_candidates` distinct DCs were available, top up with next lowest load.
    if picked.len() < max_candidates {
        for c in &candidates {
            if picked.len() >= max_candidates {
                break;
            }
            if picked_set.insert(c.endpoint.clone()) {
                picked.push(c.endpoint.clone());
            }
        }
    }

    picked
}

#[derive(Debug, Clone)]
struct CachedCmList {
    endpoints: Vec<String>,
    expires_at_ms: i64,
}

#[derive(Debug, Clone, Default)]
struct EndpointHealth {
    consecutive_failures: u32,
    cooldown_until_ms: i64,
    ewma_latency_ms: Option<u64>,
    successes: u64,
}

#[derive(Debug, Default)]
struct CmRouterState {
    cache_by_scope: HashMap<String, CachedCmList>,
    health_by_endpoint: HashMap<String, EndpointHealth>,
}

/// Process-wide dynamic Steam CM router with per-proxy directory caching and EWMA health scoring.
#[derive(Debug, Default)]
pub struct CmEndpointRouter {
    state: Mutex<CmRouterState>,
}

static GLOBAL_CM_ROUTER: OnceLock<CmEndpointRouter> = OnceLock::new();

pub fn global_cm_router() -> &'static CmEndpointRouter {
    GLOBAL_CM_ROUTER.get_or_init(CmEndpointRouter::default)
}

impl CmEndpointRouter {
    pub fn new() -> Self {
        Self::default()
    }

    fn scope_key(proxy: &ProxySpec) -> String {
        proxy.redacted_label()
    }

    pub fn record_success(&self, endpoint: &str, elapsed_ms: u64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = st
            .health_by_endpoint
            .entry(endpoint.to_ascii_lowercase())
            .or_default();
        entry.consecutive_failures = 0;
        entry.cooldown_until_ms = 0;
        entry.successes = entry.successes.saturating_add(1);
        entry.ewma_latency_ms = Some(match entry.ewma_latency_ms {
            Some(prev) => (prev * 7 + elapsed_ms * 3) / 10,
            None => elapsed_ms,
        });
    }

    pub fn record_connect_failure(&self, endpoint: &str, now_ts_ms: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = st
            .health_by_endpoint
            .entry(endpoint.to_ascii_lowercase())
            .or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        let multiplier = (1i64 << entry.consecutive_failures.saturating_sub(1).min(3)).min(4);
        let cooldown = (ENDPOINT_COOLDOWN_BASE_MS.saturating_mul(multiplier))
            .min(ENDPOINT_COOLDOWN_MAX_MS);
        entry.cooldown_until_ms = now_ts_ms.saturating_add(cooldown);
    }

    /// Ranks a deduplicated candidate list using live health/cooldown state and EWMA latency
    /// while preserving original directory preference when health is equal.
    pub fn rank_candidates(&self, raw_candidates: Vec<String>, now_ts_ms: i64) -> Vec<String> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut deduped: Vec<String> = Vec::with_capacity(raw_candidates.len());
        let mut seen: HashSet<String> = HashSet::new();
        for ep in raw_candidates {
            let norm = ep.trim().to_ascii_lowercase();
            if validate_cm_endpoint(&norm).is_ok() && seen.insert(norm.clone()) {
                deduped.push(norm);
            }
        }
        let mut indexed: Vec<(usize, String)> = deduped.into_iter().enumerate().collect();
        indexed.sort_by_key(|(orig_idx, ep)| {
            let health = st.health_by_endpoint.get(ep);
            let in_cooldown = health.is_some_and(|h| h.cooldown_until_ms > now_ts_ms);
            let fail_streak = health.map_or(0, |h| h.consecutive_failures);
            // Bucket latency into 500ms tiers so minor jitter doesn't break geo-order,
            // while notably faster verified endpoints win over sluggish ones.
            let latency_tier = health
                .and_then(|h| h.ewma_latency_ms)
                .map_or(3u64, |ms| (ms / 500).min(20));
            (in_cooldown as u8, fail_streak, latency_tier, *orig_idx)
        });
        indexed.into_iter().map(|(_, ep)| ep).collect()
    }

    fn get_cached_directory(&self, scope: &str, now_ts_ms: i64) -> Option<Vec<String>> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.cache_by_scope
            .get(scope)
            .filter(|c| c.expires_at_ms > now_ts_ms)
            .map(|c| c.endpoints.clone())
    }

    fn put_cached_directory(&self, scope: String, endpoints: Vec<String>, ttl_ms: i64, now_ts_ms: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.cache_by_scope.len() >= MAX_CACHE_SCOPES && !st.cache_by_scope.contains_key(&scope) {
            st.cache_by_scope.retain(|_, v| v.expires_at_ms > now_ts_ms);
            if st.cache_by_scope.len() >= MAX_CACHE_SCOPES {
                if let Some(oldest_key) = st
                    .cache_by_scope
                    .iter()
                    .min_by_key(|(_, v)| v.expires_at_ms)
                    .map(|(k, _)| k.clone())
                {
                    st.cache_by_scope.remove(&oldest_key);
                }
            }
        }
        st.cache_by_scope.insert(
            scope,
            CachedCmList {
                endpoints,
                expires_at_ms: now_ts_ms.saturating_add(ttl_ms),
            },
        );
    }

    /// Resolves up to `max_candidates` ranked Steam CM `:443` endpoints for `proxy`.
    /// Directory fetch failures are non-fatal and cleanly fall back to `preferred` + static cross-region defaults.
    pub async fn resolve_candidates(
        &self,
        proxy: &ProxySpec,
        preferred: Option<&str>,
        max_candidates: usize,
        allow_directory_fetch: bool,
    ) -> Vec<String> {
        let now_ts_ms = now_ms();
        let scope = Self::scope_key(proxy);
        let mut combined: Vec<String> = Vec::new();

        if allow_directory_fetch {
            let dir_endpoints = match self.get_cached_directory(&scope, now_ts_ms) {
                Some(cached) => cached,
                None => {
                    let fetched = fetch_cm_directory_endpoints(proxy, 4).await;
                    let ttl = if fetched.is_empty() {
                        DIRECTORY_FAIL_RETRY_MS
                    } else {
                        DIRECTORY_CACHE_TTL_MS
                    };
                    self.put_cached_directory(scope, fetched.clone(), ttl, now_ms());
                    fetched
                }
            };
            combined.extend(dir_endpoints);
        }

        if let Some(pref) = preferred.map(str::trim).filter(|s| !s.is_empty()) {
            if validate_cm_endpoint(pref).is_ok() {
                combined.push(pref.to_string());
            }
        }

        for &fallback in DEFAULT_FALLBACK_CM_ENDPOINTS {
            combined.push(fallback.to_string());
        }

        let mut ranked = self.rank_candidates(combined, now_ms());
        ranked.truncate(max_candidates.max(1));
        ranked
    }

    /// Connects to Steam CM with automatic multi-datacenter failover strictly on pre-auth
    /// `stage == "connect"` failures.
    ///
    /// When `pinned_endpoint` is `true` (explicit operator `--cm-endpoint` override), only
    /// `req.endpoint` is attempted without directory rotation.
    pub async fn connect_with_failover(
        &self,
        broker: &dyn SteamSessionProvider,
        req: &SteamConnectRequest,
        pinned_endpoint: bool,
        allow_directory_fetch: bool,
    ) -> Result<SteamConnectResult> {
        if pinned_endpoint {
            validate_cm_endpoint(&req.endpoint)?;
            let started = Instant::now();
            return match broker.connect(req).await {
                Ok(res) => {
                    self.record_success(&req.endpoint, started.elapsed().as_millis() as u64);
                    Ok(res)
                }
                Err(err) => Err(err),
            };
        }

        let proxy = req.proxy_spec.as_ref().unwrap_or(&ProxySpec::Direct);
        let preferred = (!req.endpoint.trim().is_empty()).then_some(req.endpoint.as_str());
        let candidates = self
            .resolve_candidates(
                proxy,
                preferred,
                DEFAULT_MAX_FAILOVER_ATTEMPTS,
                allow_directory_fetch,
            )
            .await;

        let mut last_err: Option<SteamError> = None;
        let mut failed_connect_endpoints: Vec<String> = Vec::new();
        for (idx, endpoint) in candidates.iter().enumerate() {
            let mut attempt_req = req.clone();
            attempt_req.endpoint = endpoint.clone();
            let started = Instant::now();
            match broker.connect(&attempt_req).await {
                Ok(res) => {
                    let ts = now_ms();
                    // Only penalize earlier failed CMs once this same proxy proves healthy on a peer CM,
                    // preventing a single dead proxy from globally cooling down healthy datacenters.
                    for bad_ep in &failed_connect_endpoints {
                        self.record_connect_failure(bad_ep, ts);
                    }
                    self.record_success(endpoint, started.elapsed().as_millis() as u64);
                    return Ok(res);
                }
                Err(err) => {
                    if err.is_pre_auth_connect_failure() {
                        failed_connect_endpoints.push(endpoint.clone());
                        last_err = Some(err);
                        if idx + 1 < candidates.len() {
                            continue;
                        }
                    } else {
                        // Never replay after connect stage (authenticate/logon/rate-limit/timeout).
                        return Err(err);
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            SteamError::BrokerUnavailable("no valid Steam CM endpoints available".into())
        }))
    }
}

async fn fetch_cm_directory_endpoints(proxy: &ProxySpec, max_candidates: usize) -> Vec<String> {
    let headers = [("Accept".to_string(), "application/json".to_string())];
    let resp = match raw_http1::request_raw(
        proxy,
        "GET",
        CM_DIRECTORY_URL,
        &headers,
        None,
        DIRECTORY_FETCH_TIMEOUT,
        false,
    )
    .await
    {
        Ok(r) if (200..300).contains(&r.status) => r,
        _ => return Vec::new(),
    };
    let text = String::from_utf8_lossy(&resp.body);
    parse_cm_directory_endpoints(&text, max_candidates)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BoxFuture, SteamSessionState, SteamStatusResult, SteamTicketResult, SteamWebCookies,
        SubmitGuardRequest,
    };

    #[test]
    fn parses_valid_443_cmp_and_ext_deduped_by_dc_sorted_by_load() {
        let payload = r#"{
            "response": {
                "serverlist": [
                    {"endpoint": "cmp2-fra1.steamserver.net:27018", "type": "websockets", "dc": "fra1", "load": 5, "wtd_load": 20.0},
                    {"endpoint": "ext1-hkg1.steamserver.net:443", "type": "websockets", "dc": "hkg1", "load": 12, "wtd_load": 35.5},
                    {"endpoint": "ext2-hkg1.steamserver.net:443", "type": "websockets", "dc": "hkg1", "load": 15, "wtd_load": 38.0},
                    {"endpoint": "cmp1-sgp1.steamserver.net:443", "type": "websockets", "dc": "sgp1", "load": 9, "wtd_load": 41.2},
                    {"endpoint": "cmp2-tyo1.steamserver.net:443", "type": "netfilter", "dc": "tyo1", "load": 2, "wtd_load": 10.0},
                    {"endpoint": "ext1-tyo1.steamserver.net:443", "type": "websockets", "dc": "tyo1", "load": 10, "wtd_load": 45.0},
                    {"endpoint": "bad-host.example.com:443", "type": "websockets", "dc": "evil", "load": 1, "wtd_load": 1.0}
                ]
            }
        }"#;
        let eps = parse_cm_directory_endpoints(payload, 3);
        assert_eq!(
            eps,
            vec![
                "ext1-hkg1.steamserver.net:443",
                "cmp1-sgp1.steamserver.net:443",
                "ext1-tyo1.steamserver.net:443",
            ]
        );
        // Pass 2 fills 4th slot with second hkg1 endpoint after exhausting distinct DCs.
        let eps4 = parse_cm_directory_endpoints(payload, 4);
        assert_eq!(eps4.len(), 4);
        assert_eq!(eps4[3], "ext2-hkg1.steamserver.net:443");
    }

    #[test]
    fn health_ranking_demotes_cooled_endpoints_and_prefers_fast_healthy() {
        let router = CmEndpointRouter::new();
        let t0 = 1_000_000;
        router.record_connect_failure("cmp2-sgp1.steamserver.net:443", t0);
        router.record_success("cmp1-hkg1.steamserver.net:443", 320);
        router.record_success("cmp1-fra1.steamserver.net:443", 1_650);

        let ranked = router.rank_candidates(
            vec![
                "cmp2-sgp1.steamserver.net:443".into(),
                "cmp1-fra1.steamserver.net:443".into(),
                "cmp1-hkg1.steamserver.net:443".into(),
            ],
            t0 + 5_000,
        );
        assert_eq!(
            ranked,
            vec![
                "cmp1-hkg1.steamserver.net:443",
                "cmp1-fra1.steamserver.net:443",
                "cmp2-sgp1.steamserver.net:443",
            ]
        );
    }

    struct ScriptedBroker {
        outcomes: Mutex<Vec<Result<SteamConnectResult>>>,
        attempted: Mutex<Vec<String>>,
    }

    impl ScriptedBroker {
        fn new(outcomes: Vec<Result<SteamConnectResult>>) -> Self {
            Self {
                outcomes: Mutex::new(outcomes),
                attempted: Mutex::new(Vec::new()),
            }
        }
    }

    impl SteamSessionProvider for ScriptedBroker {
        fn session_state(&self, _: &str) -> SteamSessionState {
            SteamSessionState::LoopbackDisconnected
        }
        fn validate_route(&self, _: &ProxySpec, _: bool) -> Result<()> {
            Ok(())
        }
        fn status<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<SteamStatusResult>> {
            Box::pin(async move {
                Ok(SteamStatusResult {
                    steam_id: sid.to_string(),
                    ok: true,
                    connected: true,
                })
            })
        }
        fn connect<'a>(&'a self, req: &'a SteamConnectRequest) -> BoxFuture<'a, Result<SteamConnectResult>> {
            let ep = req.endpoint.clone();
            Box::pin(async move {
                self.attempted.lock().unwrap().push(ep);
                self.outcomes.lock().unwrap().remove(0)
            })
        }
        fn auth_session_ticket<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<SteamTicketResult>> {
            Box::pin(async { Err(SteamError::Timeout) })
        }
        fn release_ticket<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn disconnect<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn submit_guard_code<'a>(&'a self, _: &'a SubmitGuardRequest) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn set_game_presence<'a>(&'a self, _: &'a str, _: bool) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn web_cookies<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<SteamWebCookies>> {
            Box::pin(async { Err(SteamError::Timeout) })
        }
        fn inventory_details<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Value>> {
            Box::pin(async { Err(SteamError::Timeout) })
        }
    }

    fn sample_req() -> SteamConnectRequest {
        SteamConnectRequest {
            steam_id: "76561190000000001".into(),
            account: "acct1".into(),
            password: None,
            refresh_token: Some("tok".into()),
            endpoint: "cmp2-sgp1.steamserver.net:443".into(),
            measure_startup: false,
            network: None,
            proxy_spec: Some(ProxySpec::Direct),
            ensure_free_license: false,
        }
    }

    #[tokio::test]
    async fn failover_rotates_on_pre_auth_connect_failure_only() {
        let router = CmEndpointRouter::new();
        let broker = ScriptedBroker::new(vec![
            Err(SteamError::OperationFailed {
                stage: "connect".into(),
                result_code: 0,
            }),
            Ok(SteamConnectResult {
                steam_id: "76561190000000001".into(),
                ok: true,
                session_generation: Some("g2".into()),
                new_credential: false,
                refresh_token: None,
            }),
        ]);
        let ok = router
            .connect_with_failover(&broker, &sample_req(), false, false)
            .await
            .expect("second CM endpoint should succeed");
        assert_eq!(ok.session_generation.as_deref(), Some("g2"));
        let tried = broker.attempted.lock().unwrap().clone();
        assert_eq!(tried.len(), 2);
        assert_ne!(tried[0], tried[1], "must rotate to a different CM endpoint");
    }

    #[tokio::test]
    async fn failover_never_replays_logon_or_rate_limit_failures() {
        let router = CmEndpointRouter::new();
        for fatal in [
            SteamError::OperationFailed {
                stage: "logon".into(),
                result_code: 15,
            },
            SteamError::RateLimitExceeded,
            SteamError::Timeout,
        ] {
            let broker = ScriptedBroker::new(vec![Err(fatal)]);
            assert!(router
                .connect_with_failover(&broker, &sample_req(), false, false)
                .await
                .is_err());
            assert_eq!(
                broker.attempted.lock().unwrap().len(),
                1,
                "post-connect / opaque errors MUST NOT replay on another CM"
            );
        }
    }
}
