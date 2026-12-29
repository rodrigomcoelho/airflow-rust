//! Glue for `POST /auth/token`: the FAB login and the JWT it returns.

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{AppendHeaders, IntoResponse, Response};

use airflow_auth::simple::{self, User};

use super::simple_auth;
use crate::base_path::root_path;
use crate::original::{self, Original};

pub(super) fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

pub(super) fn detail(message: &str) -> String {
    format!(
        r#"{{"detail":{}}}"#,
        serde_json::to_string(message).unwrap_or_default()
    )
}

/// The body of `POST /auth/token` and `/auth/token/cli`: `dict[str, Any] = Body(...)`.
fn token_body(
    is_json: bool,
    bytes: &[u8],
) -> Result<serde_json::Map<String, serde_json::Value>, Box<Response>> {
    let not_a_dict = |input: serde_json::Value| {
        ::airflow_dags::api_error::unprocessable(vec![serde_json::json!({
            "type": "dict_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary",
            "input": input,
        })])
    };
    let parsed = if !is_json && !bytes.is_empty() {
        Err(not_a_dict(String::from_utf8_lossy(bytes).into()))
    } else {
        match serde_json::from_slice(bytes) {
            Ok(serde_json::Value::Object(map)) => Ok(map),
            Ok(other) => Err(not_a_dict(other)),
            // The missing and invalid-JSON answers are those of every body.
            Err(_) => ::airflow_dags::api_error::parse_body(bytes),
        }
    };
    parsed.map_err(|err| Box::new(json(StatusCode::UNPROCESSABLE_ENTITY, err.body())))
}

/// `POST /auth/token` and `/auth/token/cli` under FAB; they differ in the lifetime of the token.
pub async fn handle_login(original: Original, req: Request, cli: bool) -> Response {
    // The token login's shared rate-limit state lives in the FAB config snapshot. A missing or
    // unsupported snapshot must fall back rather than run without the reference's limiter.
    let Some(cfg) = super::fab_login::token_config().await else {
        return original::proxy(State(original), req).await;
    };
    let client = super::fab_login::request_remote(&req);
    let is_json = super::airflow_conn::is_json_content_type(req.headers());
    let body = match axum::body::to_bytes(req.into_body(), crate::original::MAX_PROXY_BODY).await {
        Ok(body) => body,
        Err(_) => return json(StatusCode::BAD_REQUEST, detail("Invalid request body")),
    };
    // The body is validated before the route, and its limiter, runs.
    let map = match token_body(is_json, &body) {
        Ok(map) => map,
        Err(response) => return *response,
    };
    if super::fab_login::api_login_limited(&cfg, &client) {
        return json(
            StatusCode::TOO_MANY_REQUESTS,
            detail("Too many login attempts"),
        );
    }
    let (Some(serde_json::Value::String(username)), Some(serde_json::Value::String(password))) =
        (map.get("username"), map.get("password"))
    else {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Username and password must be provided"),
        );
    };
    if username.is_empty() || password.trim_matches('\0').is_empty() {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Username and password must be provided"),
        );
    }
    match airflow_fab::authenticate(username, password).await {
        Ok(Some((user_id, token_generation))) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs() as i64)
                .unwrap_or_default();
            let subject = user_id.to_string();
            match airflow_auth::login_token_with_ttl(
                &subject,
                token_generation,
                now,
                expiration(cli),
            ) {
                Ok(token) => json(
                    StatusCode::CREATED,
                    format!(
                        r#"{{"access_token":{}}}"#,
                        serde_json::to_string(&token).unwrap_or_default()
                    ),
                ),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, detail(&err.message())),
            }
        }
        Ok(None) => {
            super::fab_login::count_failed_api_login(&cfg, &client);
            json(StatusCode::UNAUTHORIZED, detail("Invalid credentials"))
        }
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn redirect(location: &str) -> Response {
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, location.to_string())],
    )
        .into_response()
}

pub(super) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

/// The host (with port) the request was addressed to. The `Host` header is what the browser used
/// and what `request.base_url` reflects in the reference; `[api] base_url` covers a proxy that
/// rewrites it.
pub(super) fn request_host(req: &Request) -> Option<String> {
    req.headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map(str::to_string)
        .or_else(|| {
            let url = reqwest::Url::parse(&airflow_config::get("api", "base_url")?).ok()?;
            let host = url.host_str()?;
            Some(match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_string(),
            })
        })
}

/// `is_safe_url`: the target is on this host and, with a non-root base URL, at or below its path.
pub(super) fn safe_next(next: &str, host: Option<&str>, root: &str) -> bool {
    // Browsers strip or reject control characters and a `Location` header cannot carry them.
    if next.chars().any(char::is_control) {
        return false;
    }
    let given = next.trim();
    let normalized = super::decode(next).trim().replace('\\', "/");
    if normalized.chars().any(char::is_control) {
        return false;
    }
    for url in [given, normalized.as_str()] {
        // A browser skips every slash after `http:`/`https:` and reads `\` as `/`, so `///host`
        // or `https:\host` reaches another authority while Python's parser resolves them onto
        // the base. A scheme without a netloc is refused on both forms for the same reason.
        if url.starts_with("//") || (scheme(url).is_some() && netloc(url).is_empty()) {
            return false;
        }
    }
    let given_netloc = netloc(given);
    let base = match host {
        Some(host) => {
            // The raw target's authority is what a caller redirects to; an encoded separator
            // (`host%5C@other`) makes a browser read another host than the decoded form does.
            if !valid_netloc(host) || (!given_netloc.is_empty() && given_netloc != host) {
                return false;
            }
            if let Some(target_scheme) = scheme(&normalized) {
                if !target_scheme.eq_ignore_ascii_case("http")
                    && !target_scheme.eq_ignore_ascii_case("https")
                {
                    return false;
                }
                if netloc(&normalized) != host {
                    return false;
                }
            }
            format!("http://{host}{root}")
        }
        None => {
            if !given_netloc.is_empty() || scheme(given).is_some() || scheme(&normalized).is_some()
            {
                return false;
            }
            format!("http://localhost{root}")
        }
    };
    let Ok(base) = reqwest::Url::parse(&base) else {
        return false;
    };
    let Ok(target) = base.join(&normalized) else {
        return false;
    };
    if !matches!(target.scheme(), "http" | "https") {
        return false;
    }
    if root == "/" {
        return true;
    }
    // Joining resolves dot segments the way the browser will; the unquoted target is joined so
    // encoded dots and slashes cannot hide an escape from the root.
    format!("{}/", target.path()).starts_with(root)
}

/// Python `urlparse(url).scheme`: ASCII scheme characters followed by `:`.
fn scheme(url: &str) -> Option<&str> {
    let bytes = url.as_bytes();
    if !bytes.first().is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    for (index, byte) in bytes.iter().enumerate().skip(1) {
        if *byte == b':' {
            return Some(&url[..index]);
        }
        if !(*byte).is_ascii_alphanumeric() && !matches!(*byte, b'+' | b'-' | b'.') {
            return None;
        }
    }
    None
}

/// Python `urlparse(url).netloc`: the raw authority after `scheme://` or a leading `//`.
fn netloc(url: &str) -> &str {
    let rest = match scheme(url) {
        Some(scheme) => &url[scheme.len() + 1..],
        None => url,
    };
    let Some(after) = rest.strip_prefix("//") else {
        return "";
    };
    after.split(['/', '?', '#']).next().unwrap_or("")
}

/// The host argument is a raw `Host` header (or configured base host) interpolated into a base
/// URL, so refuse anything that would change its authority or path.
fn valid_netloc(host: &str) -> bool {
    if host.is_empty()
        || host.chars().any(|character| {
            character.is_control()
                || character.is_whitespace()
                || matches!(character, '/' | '\\' | '@' | '?' | '#')
        })
    {
        return false;
    }
    reqwest::Url::parse(&format!("http://{host}/")).is_ok_and(|url| {
        url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

pub(super) fn query_value(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn encode_query(value: &str) -> String {
    form_urlencoded::Serializer::new(String::new())
        .append_pair("next", value)
        .finish()
}

/// The `[api_auth]` lifetime of a UI/API token, or of a CLI one.
pub(super) fn expiration(cli: bool) -> i64 {
    let (key, default) = if cli {
        ("jwt_cli_expiration_time", 3600)
    } else {
        ("jwt_expiration_time", 86_400)
    };
    airflow_config::get("api_auth", key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// `GET /api/v2/auth/login` (`routes/public/auth.py:41-62`): 307 to the auth manager's login page.
pub async fn handle_api_login(req: Request) -> Response {
    let next =
        query_value(req.uri().query().unwrap_or_default(), "next").filter(|next| !next.is_empty());
    let host = request_host(&req);
    let root = root_path();
    let login = if simple::enabled() {
        simple_auth::login_url(&root)
    } else {
        format!("{root}auth/login/")
    };
    match next {
        Some(next) if !safe_next(&next, host.as_deref(), &root) => json(
            StatusCode::BAD_REQUEST,
            detail("Invalid or unsafe next URL"),
        ),
        Some(next) => redirect(&format!("{login}?{}", encode_query(&next))),
        None => redirect(&login),
    }
}

/// One cookie at the root path and, below a prefix, one for a stale token at `/`.
fn clear_token_cookies(root: &str, secure: bool) -> Vec<(header::HeaderName, String)> {
    let expires = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT");
    let mut paths = vec![root];
    if root != "/" {
        paths.push("/");
    }
    let secure = if secure { "; Secure" } else { "" };
    paths
        .into_iter()
        .map(|path| {
            (
                header::SET_COOKIE,
                format!(
                    "_token=\"\"; expires={expires}; HttpOnly; Max-Age=0; Path={path}; SameSite=lax{secure}"
                ),
            )
        })
        .collect()
}

/// `request_cookie_is_secure` (`api_fastapi/app.py`): FastAPI sees the uvicorn scope scheme (not
/// the Flask `ProxyFix`), plus `[api] ssl_cert`.
fn request_cookie_secure(req: &Request) -> bool {
    crate::proxy::effective(req).scheme == "https"
        || airflow_config::get("api", "ssl_cert").is_some_and(|value| !value.is_empty())
}

/// `GET /api/v2/auth/logout` (`routes/public/auth.py:68-...`): revoke the presented credentials,
/// clear the token and let the FAB logout view finish the redirect. Simple has no logout view.
pub async fn handle_api_logout(req: Request) -> Response {
    crate::auth::revoke_tokens(crate::auth::tokens(&req)).await;
    let root = root_path();
    let secure = request_cookie_secure(&req);
    let location = if simple::enabled() {
        simple_auth::login_url(&root)
    } else {
        format!("{root}auth/logout")
    };
    (
        AppendHeaders(clear_token_cookies(&root, secure)),
        redirect(&location),
    )
        .into_response()
}

/// `GET /ui/auth/me` (`routes/ui/auth.py:56-72`): the authenticated user's identity.
pub async fn handle_me(req: Request) -> Response {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    if simple::enabled() {
        let Some(user) = User::from_claims(&claims) else {
            return crate::auth::invalid_token();
        };
        return match simple_auth::teams(&user).await {
            Ok(teams) => json(
                StatusCode::OK,
                format!(
                    r#"{{"id":{},"username":{},"display_name":{},"teams":{}}}"#,
                    serde_json::to_string(&user.username).unwrap_or_default(),
                    serde_json::to_string(&user.username).unwrap_or_default(),
                    serde_json::to_string(&user.username).unwrap_or_default(),
                    serde_json::to_string(&teams).unwrap_or_default()
                ),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }
    let Some(sub) = claims.sub else {
        return crate::auth::invalid_token();
    };
    match airflow_fab::profile(&sub).await {
        Ok(Some((username, display_name))) => json(
            StatusCode::OK,
            format!(
                r#"{{"id":{},"username":{},"display_name":{},"teams":null}}"#,
                serde_json::to_string(&sub).unwrap_or_default(),
                serde_json::to_string(&username).unwrap_or_default(),
                serde_json::to_string(&display_name).unwrap_or_default()
            ),
        ),
        Ok(None) => crate::auth::invalid_token(),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

/// `POST /ui/auth/token` (`routes/ui/auth.py:75-101`): mint an API/CLI token for the caller.
pub async fn handle_ui_token(req: Request) -> Response {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(sub) = claims.sub.clone() else {
        return crate::auth::invalid_token();
    };
    let simple_user = User::from_claims(&claims).filter(|_| simple::enabled());
    let fab_generation = if simple::enabled() {
        if simple_user.is_none() {
            return crate::auth::invalid_token();
        }
        None
    } else {
        match airflow_fab::token_generation(&sub).await {
            Ok(Some(generation)) => Some(generation),
            Ok(None) => return crate::auth::invalid_token(),
            Err(err) => return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        }
    };
    let body = match axum::body::to_bytes(req.into_body(), crate::original::MAX_PROXY_BODY).await {
        Ok(body) => body,
        Err(_) => return json(StatusCode::UNPROCESSABLE_ENTITY, detail("invalid body")),
    };
    let token_type = if body.is_empty() {
        "api".to_string()
    } else {
        let Ok(serde_json::Value::Object(map)) = serde_json::from_slice(&body) else {
            return json(StatusCode::UNPROCESSABLE_ENTITY, detail("invalid body"));
        };
        match map.get("token_type") {
            None => "api".to_string(),
            Some(serde_json::Value::String(value)) if matches!(value.as_str(), "api" | "cli") => {
                value.clone()
            }
            Some(other) => {
                let input = serde_json::to_string(other).unwrap_or_default();
                return json(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!(
                        r#"{{"detail":[{{"type":"enum","loc":["body","token_type"],"msg":"Input should be 'api' or 'cli'","input":{input},"ctx":{{"expected":"'api' or 'cli'"}}}}]}}"#
                    ),
                );
            }
        }
    };
    let ttl = expiration(token_type == "cli");
    let minted = match &simple_user {
        Some(user) => user.token(now(), ttl),
        None => {
            airflow_auth::login_token_with_ttl(&sub, fab_generation.unwrap_or_default(), now(), ttl)
        }
    };
    match minted {
        Ok(token) => json(
            StatusCode::OK,
            format!(
                r#"{{"access_token":{},"token_type":"{token_type}","expires_in_seconds":{ttl}}}"#,
                serde_json::to_string(&token).unwrap_or_default()
            ),
        ),
        Err(err) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(err.message()),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_is_read_the_way_a_browser_reads_it() {
        let host = Some("requesting_server_base_url.com");
        for allowed in [
            "https://requesting_server_base_url.com/prefix/some_page?with_param=3",
            "https://requesting_server_base_url.com/",
            "http://requesting_server_base_url.com/ui/dags?x=1",
            "HTTP://requesting_server_base_url.com/ui",
            "/ui/dags?x=1",
            "/some_page",
            "\\some_page",
            "prefix/some_other",
            "/x?next=//evil",
            "?next=//evil",
            "#//evil",
            "%252f%252fevil",
        ] {
            assert!(safe_next(allowed, host, "/"), "{allowed:?}");
        }
        for refused in [
            "//evil.example/",
            "///some_netlock.com/prefix",
            "\\\\some_netlock.com/prefix",
            "%5C%5C%5C%5Csome_netlock.com/prefix",
            "https:\\\\some_netlock.com",
            "https:/\\some_netlock.com",
            "https:\\/some_netlock.com",
            "https%3A%5C%5Csome_netlock.com",
            "https:///some_netlock.com",
            "https:/some_netlock.com",
            "https%3A%2F%2F%2Fsome_netlock.com",
            "https://requesting_server_base_url.com%5C@some_netlock.com",
            "https://requesting_server_base_url.com\\@some_netlock.com",
            "https://requesting_server_base_url.com%2F@some_netlock.com",
            "https://requesting_server_base_url.com%5C@requesting_server_base_url.com",
            "https://requesting_server_base_url.com:443/x",
            "http://requesting_server_base_url.com:80/x",
            "https://REQUESTING_SERVER_BASE_URL.com/x",
            "javascript://requesting_server_base_url.com/x",
            "https:requesting_server_base_url.com/x",
            "https://user@requesting_server_base_url.com/x",
            "https://requesting_server_base_url.com@evil.example/x",
            "/\\evil.example/",
            "/\t/evil.example/",
            "/\n/evil.example/",
            "/\r/evil.example/",
            "%2F%09%2Fevil.example",
            "/ui/\r\nX-Injected: 1",
            "/\u{7f}/ui",
            "\\\u{1b}[31m",
        ] {
            assert!(!safe_next(refused, host, "/"), "{refused:?}");
        }
        assert!(safe_next("/dags?x=1", None, "/"));
        assert!(!safe_next("https://evil.example/", None, "/"));
        assert!(!safe_next("//evil.example/", None, "/"));
        assert!(!safe_next("https://evil.example/", Some("bad@host"), "/"));
        assert!(!safe_next("https://evil.example/", Some("host/path"), "/"));
    }

    #[test]
    fn next_must_stay_under_the_root_path() {
        let host = Some("localhost:8080");
        assert!(safe_next("/airflow/dags?x=1", host, "/airflow/"));
        assert!(safe_next("/airflow", host, "/airflow/"));
        assert!(safe_next("/airflow/", host, "/airflow/"));
        assert!(safe_next("/airflow//dags", host, "/airflow/"));
        assert!(safe_next(
            "http://localhost:8080/airflow/",
            host,
            "/airflow/"
        ));
        assert!(safe_next(
            "https://localhost:8080/airflow/",
            host,
            "/airflow/"
        ));
        assert!(safe_next("dags", host, "/airflow/"));
        assert!(safe_next("\\airflow\\dags", host, "/airflow/"));
        assert!(!safe_next("/dags", host, "/airflow/"));
        assert!(!safe_next("/airflowish", host, "/airflow/"));
        assert!(!safe_next("/airflow/../other", host, "/airflow/"));
        assert!(!safe_next("/airflow/%2e%2e/other", host, "/airflow/"));
        assert!(!safe_next("/airflow/..%2fother", host, "/airflow/"));
        assert!(!safe_next("/airflow/%2e%2e%2fother", host, "/airflow/"));
        assert!(!safe_next("../other", host, "/airflow/"));
        assert!(!safe_next("\\airflow\\..\\other", host, "/airflow/"));
        assert!(!safe_next(
            "http://localhost:8081/airflow/",
            host,
            "/airflow/"
        ));
        assert!(!safe_next("http://localhost:8080/other", host, "/airflow/"));
        assert!(!safe_next(
            "https://localhost:8080%5C@evil.example/airflow/",
            host,
            "/airflow/"
        ));
        assert!(safe_next("/dags", host, "/"));
    }

    #[test]
    fn a_prefixed_logout_also_clears_the_cookie_at_the_root() {
        let paths = |root: &str| -> Vec<String> {
            clear_token_cookies(root, false)
                .into_iter()
                .filter_map(|(_, value)| {
                    let path = value.split("; ").find(|part| part.starts_with("Path="))?;
                    Some(path.to_string())
                })
                .collect()
        };
        assert_eq!(paths("/"), ["Path=/"]);
        assert_eq!(paths("/airflow/"), ["Path=/airflow/", "Path=/"]);
        let secure = clear_token_cookies("/", true);
        assert!(
            secure[0].1.ends_with("; SameSite=lax; Secure"),
            "{:?}",
            secure[0]
        );
    }
}
