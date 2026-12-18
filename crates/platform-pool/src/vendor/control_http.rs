use subtle::ConstantTimeEq;

pub const SECURITY_HEADERS: &[(&str, &str)] = &[
    ("Cache-Control", "no-store"),
    ("X-Frame-Options", "DENY"),
    ("X-Content-Type-Options", "nosniff"),
    ("Referrer-Policy", "no-referrer"),
    (
        "Content-Security-Policy",
        "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
    ),
];

pub const STATIC_ASSETS: &[(&str, &[u8], &str)] = &[
    (
        "/",
        include_bytes!("../../../../app/public/index.html"),
        "text/html; charset=utf-8",
    ),
    (
        "/index.html",
        include_bytes!("../../../../app/public/index.html"),
        "text/html; charset=utf-8",
    ),
    (
        "/tokens.css",
        include_bytes!("../../../../app/public/tokens.css"),
        "text/css; charset=utf-8",
    ),
    (
        "/layout.css",
        include_bytes!("../../../../app/public/layout.css"),
        "text/css; charset=utf-8",
    ),
    (
        "/views.css",
        include_bytes!("../../../../app/public/views.css"),
        "text/css; charset=utf-8",
    ),
    (
        "/platform-auth.js",
        include_bytes!("../../../../app/public/platform-auth.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/platform-hub.js",
        include_bytes!("../../../../app/public/platform-hub.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/app.js",
        include_bytes!("../../../../app/public/app.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/theme.js",
        include_bytes!("../../../../app/public/theme.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/accounts.js",
        include_bytes!("../../../../app/public/accounts.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/workspace.js",
        include_bytes!("../../../../app/public/workspace.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/tbh-cyber-adapter.js",
        include_bytes!("../../../../app/public/tbh-cyber-adapter.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/tbh-state-stream.js",
        include_bytes!("../../../../app/public/tbh-state-stream.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/diagnostic-export.js",
        include_bytes!("../../../../app/public/diagnostic-export.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-adapter.js",
        include_bytes!("../../../../app/public/market-adapter.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-currency.js",
        include_bytes!("../../../../app/public/market-currency.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-workspace.js",
        include_bytes!("../../../../app/public/market-workspace.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-auto.js",
        include_bytes!("../../../../app/public/market-auto.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-queue.js",
        include_bytes!("../../../../app/public/market-queue.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/steam-market.js",
        include_bytes!("../../../../app/public/steam-market.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/steam-reprice.js",
        include_bytes!("../../../../app/public/steam-reprice.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-records.js",
        include_bytes!("../../../../app/public/market-records.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/market-inventory.js",
        include_bytes!("../../../../app/public/market-inventory.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/account-network.js",
        include_bytes!("../../../../app/public/account-network.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/daily-income.js",
        include_bytes!("../../../../app/public/daily-income.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/price-history.js",
        include_bytes!("../../../../app/public/price-history.js"),
        "text/javascript; charset=utf-8",
    ),
    (
        "/steam-gift.js",
        include_bytes!("../../../../app/public/steam-gift.js"),
        "text/javascript; charset=utf-8",
    ),
];

pub fn is_valid_profile(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 19 && s.starts_with("m-7656119") && bytes[2..].iter().all(|b| b.is_ascii_digit())
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

pub fn allowed_request(
    port: u16,
    method: &str,
    headers: &[(String, String)],
    remote_is_loopback: bool,
) -> bool {
    if !remote_is_loopback {
        return false;
    }
    let expected_host = format!("127.0.0.1:{}", port);
    let expected_origin = format!("http://{expected_host}");
    let host_ok = header_value(headers, "host") == Some(expected_host.as_str());
    if !host_ok {
        return false;
    }
    for (k, _) in headers {
        let kl = k.to_ascii_lowercase();
        if kl == "forwarded" || kl.starts_with("x-forwarded-") {
            return false;
        }
    }
    if header_value(headers, "sec-fetch-site") == Some("cross-site") {
        return false;
    }
    match header_value(headers, "origin") {
        None => method != "POST",
        Some(orig) => orig == expected_origin,
    }
}

pub fn verify_token(token: &str, headers: &[(String, String)]) -> bool {
    let Some(candidate) = header_value(headers, "x-control-token") else {
        return false;
    };
    let a = candidate.as_bytes();
    let b = token.as_bytes();
    a.len() == b.len() && bool::from(a.ct_eq(b))
}
