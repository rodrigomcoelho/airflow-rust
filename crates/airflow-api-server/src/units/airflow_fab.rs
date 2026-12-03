//! Glue for `POST /auth/token`: the FAB login and the JWT it returns.

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn detail(message: &str) -> String {
    format!(
        r#"{{"detail":{}}}"#,
        serde_json::to_string(message).unwrap_or_default()
    )
}

pub async fn handle_login(req: Request) -> Response {
    let body = match axum::body::to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return json(StatusCode::BAD_REQUEST, detail("Invalid request body")),
    };
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice(&body) else {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Username and password must be provided"),
        );
    };
    let (Some(serde_json::Value::String(username)), Some(serde_json::Value::String(password))) =
        (map.get("username"), map.get("password"))
    else {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Username and password must be provided"),
        );
    };
    match airflow_fab::authenticate(username, password).await {
        Ok(Some(user_id)) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs() as i64)
                .unwrap_or_default();
            match airflow_auth::login_token(&user_id.to_string(), now) {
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
        Ok(None) => json(StatusCode::UNAUTHORIZED, detail("Invalid credentials")),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn html(status: StatusCode, body: String) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        body,
    )
        .into_response()
}

fn redirect(location: &str) -> Response {
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, location.to_string())],
    )
        .into_response()
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// The host (with port) the request was addressed to. The `Host` header is what the browser used
/// and what `request.base_url` reflects in the reference; `[api] base_url` covers a proxy that
/// rewrites it.
fn request_host(req: &Request) -> Option<String> {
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

/// `is_safe_url`: a relative path, or an `http`/`https` URL whose host:port is this request's.
/// Control characters and backslashes are rejected because URL parsers strip or translate them
/// before deciding `//host` is an authority.
fn safe_next(next: &str, host: Option<&str>) -> bool {
    if next.chars().any(char::is_control) || next.contains('\\') {
        return false;
    }
    if next.starts_with('/') {
        return !next.starts_with("//");
    }
    let Some(host) = host else {
        return false;
    };
    let Ok(target) = reqwest::Url::parse(next) else {
        return false;
    };
    if !matches!(target.scheme(), "http" | "https")
        || !target.username().is_empty()
        || target.password().is_some()
    {
        return false;
    }
    let Ok(base) = reqwest::Url::parse(&format!("http://{host}/")) else {
        return false;
    };
    target.host_str() == base.host_str()
        && target.port_or_known_default() == base.port_or_known_default()
}

fn secure_cookie(req: &Request) -> bool {
    let forwarded = req
        .headers()
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("https"));
    forwarded
        || airflow_config::get("api", "base_url")
            .is_some_and(|value| value.trim_start().starts_with("https://"))
}

fn query_value(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn encode_query(value: &str) -> String {
    form_urlencoded::Serializer::new(String::new())
        .append_pair("next", value)
        .finish()
}

/// `GET /api/v2/auth/login` (`routes/public/auth.py:41-62`): 307 to the FAB login page.
pub async fn handle_api_login(req: Request) -> Response {
    let next = query_value(req.uri().query().unwrap_or_default(), "next");
    let host = request_host(&req);
    match next {
        Some(next) if !safe_next(&next, host.as_deref()) => json(
            StatusCode::BAD_REQUEST,
            detail("Invalid or unsafe next URL"),
        ),
        Some(next) => redirect(&format!("/auth/login/?{}", encode_query(&next))),
        None => redirect("/auth/login/"),
    }
}

/// `GET /auth/login/`: the form our login POST answers. FAB's HTML is not reproduced.
pub async fn handle_login_page(req: Request) -> Response {
    render_login(
        StatusCode::OK,
        query_value(req.uri().query().unwrap_or_default(), "next").as_deref(),
        None,
    )
}

fn render_login(status: StatusCode, next: Option<&str>, error: Option<&str>) -> Response {
    let csrf = airflow_fab::csrf_token(now()).unwrap_or_default();
    let next = html_escape(next.unwrap_or("/"));
    let error = error
        .map(|message| format!(r#"<p class="error">{}</p>"#, html_escape(message)))
        .unwrap_or_default();
    html(
        status,
        format!(
            r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Sign In - Airflow</title></head>
<body>
<h1>Sign In</h1>
{error}
<form method="post" action="/auth/login/">
<input type="hidden" name="next" value="{next}">
<input type="hidden" name="csrf_token" value="{csrf}">
<label>Username <input name="username" autocomplete="username" autofocus></label>
<label>Password <input type="password" name="password" autocomplete="current-password"></label>
<button type="submit">Sign In</button>
</form>
</body></html>
"#
        ),
    )
}

/// `POST /auth/login/`: verify the form, then set the `_token` cookie the API reads
/// (`fab/www/views.py:136-152`).
pub async fn handle_login_submit(req: Request) -> Response {
    // FAB's form posts to the URL that carries `?next=`; ours carries it as a hidden field.
    let query_next = query_value(req.uri().query().unwrap_or_default(), "next");
    let secure = secure_cookie(&req);
    let host = request_host(&req);
    let body = match axum::body::to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return render_login(StatusCode::BAD_REQUEST, None, Some("Invalid request body")),
    };
    let mut username = None;
    let mut password = None;
    let mut next = None;
    let mut csrf = None;
    for (key, value) in form_urlencoded::parse(&body) {
        match key.as_ref() {
            "username" => username = Some(value.into_owned()),
            "password" => password = Some(value.into_owned()),
            "next" => next = Some(value.into_owned()),
            "csrf_token" => csrf = Some(value.into_owned()),
            _ => {}
        }
    }
    let next = next.or(query_next).unwrap_or_else(|| "/".to_string());
    if !safe_next(&next, host.as_deref()) {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Invalid or unsafe next URL"),
        );
    }
    if !csrf.is_some_and(|token| airflow_fab::verify_csrf(&token, now())) {
        return render_login(
            StatusCode::BAD_REQUEST,
            Some(&next),
            Some("CSRF token missing or invalid"),
        );
    }
    let (Some(username), Some(password)) = (username, password) else {
        return render_login(
            StatusCode::BAD_REQUEST,
            Some(&next),
            Some("Username and password must be provided"),
        );
    };
    match airflow_fab::authenticate(&username, &password).await {
        Ok(Some(user_id)) => match airflow_auth::login_token(&user_id.to_string(), now()) {
            Ok(token) => (
                StatusCode::TEMPORARY_REDIRECT,
                [
                    (header::LOCATION, next),
                    (
                        header::SET_COOKIE,
                        format!(
                            "_token={token}; Path=/; HttpOnly; SameSite=lax{}",
                            if secure { "; Secure" } else { "" }
                        ),
                    ),
                ],
            )
                .into_response(),
            Err(err) => render_login(
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(&next),
                Some(&err.message()),
            ),
        },
        Ok(None) => render_login(
            StatusCode::UNAUTHORIZED,
            Some(&next),
            Some("Invalid credentials"),
        ),
        Err(err) => {
            eprintln!("airflow: login failed: {err}");
            render_login(
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(&next),
                Some("Internal Server Error"),
            )
        }
    }
}

fn clear_token_cookie() -> (header::HeaderName, String) {
    let expires = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT");
    (
        header::SET_COOKIE,
        format!("_token=\"\"; expires={expires}; HttpOnly; Max-Age=0; Path=/; SameSite=lax"),
    )
}

/// `GET /api/v2/auth/logout` (`routes/public/auth.py:68-...`): revoke the presented credentials,
/// clear the token and let the FAB logout view finish the redirect.
pub async fn handle_api_logout(req: Request) -> Response {
    crate::auth::revoke_tokens(crate::auth::tokens(&req)).await;
    (
        StatusCode::TEMPORARY_REDIRECT,
        [
            (header::LOCATION, "/auth/logout".to_string()),
            clear_token_cookie(),
        ],
    )
        .into_response()
}

/// `GET /auth/logout`: the last leg of the reference's logout redirect chain.
pub async fn handle_fab_logout(req: Request) -> Response {
    crate::auth::revoke_tokens(crate::auth::tokens(&req)).await;
    (
        StatusCode::TEMPORARY_REDIRECT,
        [
            (header::LOCATION, "/auth/login/".to_string()),
            clear_token_cookie(),
        ],
    )
        .into_response()
}

/// `GET /ui/auth/me` (`routes/ui/auth.py:56-72`): the authenticated user's identity.
pub async fn handle_me(req: Request) -> Response {
    let Some(claims) = crate::auth::claims(crate::auth::token(&req)).await else {
        return json(StatusCode::UNAUTHORIZED, detail("Unauthorized"));
    };
    let Some(sub) = claims.sub else {
        return json(StatusCode::UNAUTHORIZED, detail("Unauthorized"));
    };
    match airflow_fab::username(&sub).await {
        Ok(Some(username)) => json(
            StatusCode::OK,
            format!(
                r#"{{"id":{},"username":{},"teams":null}}"#,
                serde_json::to_string(&sub).unwrap_or_default(),
                serde_json::to_string(&username).unwrap_or_default()
            ),
        ),
        Ok(None) => json(StatusCode::UNAUTHORIZED, detail("Unauthorized")),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

/// `POST /ui/auth/token` (`routes/ui/auth.py:75-101`): mint an API/CLI token for the caller.
pub async fn handle_ui_token(req: Request) -> Response {
    let Some(claims) = crate::auth::claims(crate::auth::token(&req)).await else {
        return json(StatusCode::UNAUTHORIZED, detail("Unauthorized"));
    };
    let Some(sub) = claims.sub else {
        return json(StatusCode::UNAUTHORIZED, detail("Unauthorized"));
    };
    match airflow_fab::username(&sub).await {
        Ok(Some(_)) => {}
        Ok(None) => return json(StatusCode::UNAUTHORIZED, detail("Unauthorized")),
        Err(err) => return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
    let body = match axum::body::to_bytes(req.into_body(), 1 << 20).await {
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
    let ttl = if token_type == "cli" {
        airflow_config::get("api_auth", "jwt_cli_expiration_time")
            .and_then(|value| value.trim().parse::<i64>().ok())
            .unwrap_or(3600)
    } else {
        airflow_config::get("api_auth", "jwt_expiration_time")
            .and_then(|value| value.trim().parse::<i64>().ok())
            .unwrap_or(86_400)
    };
    match airflow_auth::login_token_with_ttl(&sub, now(), ttl) {
        Ok(token) => json(
            StatusCode::OK,
            format!(
                r#"{{"access_token":{},"token_type":"{token_type}","expires_in_seconds":{ttl}}}"#,
                serde_json::to_string(&token).unwrap_or_default()
            ),
        ),
        Err(err) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(&err.message()),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;

    #[test]
    fn next_must_be_a_same_host_path() {
        assert!(safe_next("/ui/dags?x=1", None));
        assert!(safe_next("http://localhost:8080/", Some("localhost:8080")));
        assert!(safe_next("https://localhost:8080/ui", Some("localhost:8080")));
        assert!(!safe_next("http://localhost:8081/", Some("localhost:8080")));
        assert!(!safe_next("http://evil.example/", Some("localhost:8080")));
        assert!(!safe_next("javascript:alert(1)", Some("localhost:8080")));
        assert!(!safe_next("//evil.example/", Some("localhost:8080")));
        assert!(!safe_next("/\\evil.example/", None));
        assert!(!safe_next("/\t/evil.example/", None));
        assert!(!safe_next("/ui/\r\nX-Injected: 1", None));
    }

    #[test]
    fn secure_cookie_follows_the_forwarded_scheme() {
        let https = Request::builder()
            .header("x-forwarded-proto", "https")
            .body(Body::empty())
            .expect("request");
        assert!(secure_cookie(&https));
        let http = Request::builder().body(Body::empty()).expect("request");
        assert!(!secure_cookie(&http));
    }
}
