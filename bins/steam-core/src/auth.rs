use crate::state::CoreState;
use a3_win::layout::{canonical_location, contains_location, reject_redirected_path};
use axum::{
    extract::{Path as AxumPath, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::Next,
    response::{Html, IntoResponse, Response},
    Json,
};
use platform_ipc::validate_safe_windows_filename;
use rand::RngCore;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use subtle::ConstantTimeEq;

pub(crate) fn random_hex_256() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

pub(crate) fn ct_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}

pub(crate) async fn admin_security_middleware(
    State(state): State<Arc<CoreState>>,
    req: Request,
    next: Next,
) -> Response {
    let expected_a = format!("127.0.0.1:{}", state.port);
    let expected_b = format!("localhost:{}", state.port);
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|h| h.eq_ignore_ascii_case(&expected_a) || h.eq_ignore_ascii_case(&expected_b));
    if !host_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "INVALID_HOST" })),
        )
            .into_response();
    }

    if let Some(sfs) = req
        .headers()
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
    {
        // Permit top-level document navigation to `GET /` (never sets a cookie) so direct
        // `http://127.0.0.1:<port>/` bookmarks/links work, while keeping every `/api/*`,
        // subresource, iframe, and POST locked to same-origin.
        let is_top_level_index_nav = *req.method() == Method::GET
            && req.uri().path() == "/"
            && matches!(sfs, "cross-site" | "same-site")
            && req
                .headers()
                .get("sec-fetch-mode")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|m| m.eq_ignore_ascii_case("navigate"))
            && req
                .headers()
                .get("sec-fetch-dest")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|d| d.eq_ignore_ascii_case("document"));
        if !matches!(sfs, "same-origin" | "none") && !is_top_level_index_nav {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "CROSS_SITE_FORBIDDEN" })),
            )
                .into_response();
        }
    }

    if !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS) {
        let origin_a = format!("http://127.0.0.1:{}", state.port);
        let origin_b = format!("http://localhost:{}", state.port);
        let origin_ok = req
            .headers()
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|o| {
                o.eq_ignore_ascii_case(&origin_a) || o.eq_ignore_ascii_case(&origin_b)
            });
        if !origin_ok {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "INVALID_ORIGIN" })),
            )
                .into_response();
        }
    }

    // Enforce constant-time x-control-token on EVERY /api/* route (including merged legacy TBH/A3 APIs).
    if req.uri().path().starts_with("/api/") {
        if let Err(err_resp) = state.verify_control(req.headers()) {
            return err_resp.into_response();
        }
    }

    let mut resp = next.run(req).await;
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp.headers_mut().insert(
        header::X_FRAME_OPTIONS,
        HeaderValue::from_static("DENY"),
    );
    resp.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

pub(crate) async fn ipc_host_middleware(
    State(state): State<Arc<CoreState>>,
    req: Request,
    next: Next,
) -> Response {
    let expected = format!("127.0.0.1:{}", state.ipc_port);
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|h| h.eq_ignore_ascii_case(&expected));
    if !host_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "INVALID_IPC_HOST" })),
        )
            .into_response();
    }
    next.run(req).await
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|s| s.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        _ => "application/octet-stream",
    }
}

/// Zero-cookie Admin UI entry: serves `index.html` directly on loopback `GET /` with
/// `<meta name="control-token">` injected (matching legacy TBH/A3 direct localhost UX),
/// while keeping Host / Sec-Fetch-Site / Origin / `x-control-token` guards on `/api/*`.
pub(crate) async fn serve_index(State(state): State<Arc<CoreState>>) -> Response {
    let idx = state.public_dir_canon.join("index.html");
    match tokio::fs::read_to_string(&idx).await {
        Ok(html) => {
            let mut resp = Html(html.replace("__TOKEN__", &state.control_token)).into_response();
            resp.headers_mut().insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static("frame-ancestors 'none'"),
            );
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-store"),
            );
            resp
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("missing index.html: {e}"),
        )
            .into_response(),
    }
}

pub(crate) async fn serve_static(
    State(state): State<Arc<CoreState>>,
    headers: HeaderMap,
    AxumPath(file): AxumPath<String>,
) -> Response {
    if file.eq_ignore_ascii_case("favicon.ico") {
        return StatusCode::NO_CONTENT.into_response();
    }
    if validate_safe_windows_filename(&file, "staticFile").is_err() {
        return (StatusCode::BAD_REQUEST, "invalid path").into_response();
    }
    let if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .map(String::from);
    let root = state.public_dir_canon.clone();
    let candidate = root.join(&file);
    let checked = tokio::task::spawn_blocking(move || {
        reject_redirected_path(&candidate).map_err(|_| ())?;
        let canon = canonical_location(&candidate).map_err(|_| ())?;
        if !contains_location(&root, &canon) {
            return Err(());
        }
        let meta = std::fs::metadata(&canon).map_err(|_| ())?;
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let etag = format!("\"{:x}-{:x}\"", meta.len(), mtime_ns);
        if if_none_match
            .as_deref()
            .is_some_and(|v| v == etag || v.split(',').any(|p| p.trim() == etag))
        {
            return Ok::<(PathBuf, String, Option<Vec<u8>>), ()>((canon, etag, None));
        }
        let bytes = std::fs::read(&canon).map_err(|_| ())?;
        Ok::<(PathBuf, String, Option<Vec<u8>>), ()>((canon, etag, Some(bytes)))
    })
    .await;

    match checked {
        Ok(Ok((_canon, etag, None))) => {
            let mut resp = StatusCode::NOT_MODIFIED.into_response();
            if let Ok(val) = HeaderValue::from_str(&etag) {
                resp.headers_mut().insert(header::ETAG, val);
            }
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache"),
            );
            resp
        }
        Ok(Ok((canon, etag, Some(bytes)))) => {
            let mut resp = Response::new(axum::body::Body::from(bytes));
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static(content_type_for(&canon)),
            );
            if let Ok(val) = HeaderValue::from_str(&etag) {
                resp.headers_mut().insert(header::ETAG, val);
            }
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache"),
            );
            resp
        }
        _ => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}
