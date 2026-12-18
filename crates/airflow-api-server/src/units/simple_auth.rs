//! Glue for the `SimpleAuthManager` login routes (`auth/managers/simple/routes/login.py`).
//!
//! A body the reference rejects goes to the original, which answers it with pydantic's own text.

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_auth::Claims;
use airflow_auth::simple::{self, User};

use super::airflow_fab::{detail, expiration, json, now, query_value, request_host, safe_next};
use crate::base_path::root_path;
use crate::original::{self, Original};

/// The login page the API redirects to (`get_url_login`).
pub fn login_url(root: &str) -> String {
    let page = if simple::all_admins() {
        "token/login"
    } else {
        "login"
    };
    format!("{root}auth/{page}")
}

/// `parse_login_body` and `LoginBody`: JSON with exactly two strings, or a form with both fields.
/// The CLI route declares a JSON body, so it takes no form.
fn credentials(headers: &HeaderMap, body: &[u8], cli: bool) -> Option<(String, String)> {
    let content_type = match headers.get(header::CONTENT_TYPE) {
        Some(value) => value.to_str().ok()?,
        None if cli => return None,
        None => "application/json",
    };
    if content_type.starts_with("application/json") {
        let serde_json::Value::Object(map) = serde_json::from_slice(body).ok()? else {
            return None;
        };
        if map.len() != 2 {
            return None;
        }
        let field = |name: &str| map.get(name)?.as_str().map(str::to_string);
        return Some((field("username")?, field("password")?));
    }
    if cli || !content_type.starts_with("application/x-www-form-urlencoded") {
        return None;
    }
    let field = |name: &str| {
        form_urlencoded::parse(body)
            .filter(|(key, _)| key == name)
            .last()
            .map(|(_, value)| value.into_owned())
    };
    Some((field("username")?, field("password")?))
}

fn created(user: &User, cli: bool) -> Response {
    match user.token(now(), expiration(cli)) {
        Ok(token) => json(
            StatusCode::CREATED,
            serde_json::json!({ "access_token": token }).to_string(),
        ),
        Err(err) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(err.message()),
        ),
    }
}

/// `POST /auth/token` and `POST /auth/token/cli`.
pub async fn handle_token(original: Original, req: Request, cli: bool) -> Response {
    let (parts, body): (Parts, Body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, 1 << 20).await else {
        return json(
            StatusCode::BAD_REQUEST,
            detail("There was an error parsing the body"),
        );
    };
    let Some((username, password)) = credentials(&parts.headers, &body, cli) else {
        let req = Request::from_parts(parts, Body::from(body));
        return original::proxy(State(original), req).await;
    };
    if simple::all_admins() {
        return created(&User::anonymous_admin(), cli);
    }
    if username.is_empty() || password.is_empty() {
        return json(
            StatusCode::BAD_REQUEST,
            detail("Username and password must be provided"),
        );
    }
    match simple::authenticate(&username, &password) {
        Ok(Some(user)) => created(&user, cli),
        Ok(None) => json(StatusCode::UNAUTHORIZED, detail("Invalid credentials")),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn all_admins_only() -> Option<Response> {
    (!simple::all_admins()).then(|| {
        json(
            StatusCode::FORBIDDEN,
            detail(
                "This method is only allowed if ``[core] simple_auth_manager_all_admins`` is True",
            ),
        )
    })
}

/// `create_token_all_admins`: the token every request without one carries under `all_admins`.
pub fn anonymous_admin_token() -> Option<String> {
    User::anonymous_admin().token(now(), expiration(false)).ok()
}

/// `GET /auth/token`.
pub fn handle_all_admins_token() -> Response {
    all_admins_only().unwrap_or_else(|| created(&User::anonymous_admin(), false))
}

/// `GET /auth/token/login`: an unsafe `next` falls back to `[api] base_url`.
pub fn handle_all_admins_login(req: &Request) -> Response {
    if let Some(response) = all_admins_only() {
        return response;
    }
    let configured =
        |section, key| airflow_config::get(section, key).filter(|value| !value.is_empty());
    let root = root_path();
    let location = query_value(req.uri().query().unwrap_or_default(), "next")
        .filter(|next| !next.is_empty() && safe_next(next, request_host(req).as_deref(), &root))
        .or_else(|| configured("api", "base_url"))
        .unwrap_or_else(|| "/".to_string());
    let https = req
        .headers()
        .get("x-forwarded-proto")
        .is_some_and(|value| value == "https");
    let secure = if https || configured("api", "ssl_cert").is_some() {
        "; Secure"
    } else {
        ""
    };
    match User::anonymous_admin().token(now(), expiration(false)) {
        Ok(token) => (
            StatusCode::TEMPORARY_REDIRECT,
            [
                (header::LOCATION, location),
                (
                    header::SET_COOKIE,
                    format!("_token={token}; HttpOnly; Path={root}; SameSite=lax{secure}"),
                ),
            ],
        )
            .into_response(),
        Err(err) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(err.message()),
        ),
    }
}

/// The team filter of a SimpleAuthManager caller in a multi-team deployment: `None` means every
/// team (admin, FAB, or multi-team off), `Some(teams)` restricts rows to the caller's teams plus
/// the global (team-less) ones (`SimpleAuthManager._is_authorized` and `get_authorized_*`).
pub fn row_scope(claims: Option<&Claims>) -> Option<Vec<String>> {
    if !airflow_config::multi_team() || !airflow_auth::simple::enabled() {
        return None;
    }
    let user = User::from_claims(claims?)?;
    (!user.is_admin()).then_some(user.teams)
}

/// Whether a row of `team_name` is outside `scope` (`_is_authorized`'s team check).
pub fn team_forbidden(scope: &Option<Vec<String>>, team_name: Option<&str>) -> bool {
    match (scope, team_name) {
        (Some(teams), Some(team)) if !team.is_empty() => !teams.iter().any(|name| name == team),
        _ => false,
    }
}

/// Whether the native multi-team reads apply: `core.multi_team` with a SimpleAuthManager.
pub fn multi_team_enabled() -> bool {
    simple::enabled() && airflow_config::multi_team()
}

/// `get_authorized_teams`: an admin belongs to every team, anyone else to the ones in the token
/// that exist. `None` with `multi_team` off.
pub async fn teams(user: &User) -> Result<Option<Vec<String>>, String> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let existing: Vec<String> = sqlx::query_scalar("select name from team")
        .fetch_all(pool)
        .await
        .map_err(|err| err.to_string())?;
    Ok(Some(authorized(user, existing)))
}

fn authorized(user: &User, mut teams: Vec<String>) -> Vec<String> {
    teams.retain(|team| user.is_admin() || user.teams.contains(team));
    teams.sort();
    teams
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(content_type: Option<&str>, body: &str, cli: bool) -> Option<(String, String)> {
        let mut headers = HeaderMap::new();
        if let Some(value) = content_type {
            headers.insert(header::CONTENT_TYPE, value.parse().expect("header"));
        }
        credentials(&headers, body.as_bytes(), cli)
    }

    #[test]
    fn only_a_valid_login_body_is_answered_here() {
        let json = Some("application/json; charset=utf-8");
        let form = Some("application/x-www-form-urlencoded");
        let login = Some(("a".to_string(), "b c".to_string()));
        let body = r#"{"username":"a","password":"b c"}"#;
        assert_eq!(parse(json, body, false), login);
        assert_eq!(parse(json, body, true), login);
        assert_eq!(parse(None, body, false), login);
        assert_eq!(parse(form, "username=a&password=b+c&x=1", false), login);

        assert_eq!(parse(form, "username=a&password=b+c", true), None);
        assert_eq!(parse(form, "username=a", false), None);
        assert_eq!(parse(Some("text/plain"), body, false), None);
        for body in [
            r#"{"username":"a"}"#,
            r#"{"username":"a","password":"b","c":1}"#,
            r#"{"username":1,"password":"b"}"#,
            "[]",
            "{x",
            "",
        ] {
            assert_eq!(parse(json, body, false), None, "{body}");
        }
    }

    #[test]
    fn a_team_scope_hides_other_teams_and_keeps_global_rows() {
        let scope = Some(vec!["team_a".to_string()]);
        assert!(!team_forbidden(&scope, None));
        assert!(!team_forbidden(&scope, Some("")));
        assert!(!team_forbidden(&scope, Some("team_a")));
        assert!(team_forbidden(&scope, Some("team_b")));
        assert!(!team_forbidden(&None, Some("team_b")));
        let empty = Some(Vec::new());
        assert!(!team_forbidden(&empty, None));
        assert!(team_forbidden(&empty, Some("team_a")));
    }

    #[test]
    fn teams_are_the_callers_own_unless_admin() {
        let user = |role: &str, teams: &[&str]| User {
            username: "u".into(),
            role: role.into(),
            teams: teams.iter().map(|team| team.to_string()).collect(),
        };
        let existing = || vec!["team_b".to_string(), "team_a".to_string()];
        assert_eq!(
            authorized(&user("admin", &[]), existing()),
            ["team_a", "team_b"]
        );
        assert_eq!(
            authorized(&user("op", &["team_b", "ghost"]), existing()),
            ["team_b"]
        );
        assert!(authorized(&user("viewer", &[]), existing()).is_empty());
    }
}
