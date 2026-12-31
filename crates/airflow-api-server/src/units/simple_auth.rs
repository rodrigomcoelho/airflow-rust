//! Glue for the `SimpleAuthManager` sub-application: the login routes
//! (`auth/managers/simple/routes/login.py`), the login page and its static files
//! (`simple_auth_manager.py`, `get_fastapi_app`).
//!
//! A body the reference rejects goes to the original, which answers it with pydantic's own text.
//! The original also keeps what is not answered here: other methods, other paths under `/auth/`,
//! other files under `/auth/static/`, `Range` requests, `DEV_MODE` and `core.multi_team`.

use std::collections::{HashMap, HashSet};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::Value;

use airflow_auth::Claims;
use airflow_auth::simple::{self, User};

use super::airflow_fab::{detail, expiration, json, now, query_value, request_host, safe_next};
use super::fab_login::{accepts_gzip, gzip_bytes, http_date, parse_http_date};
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

/// `ui/dist` of the 3.4.1 image, unchanged.
const PAGE: &str = include_str!("../../assets/simple-auth/index.html");

/// `(path, bytes, content type, ETag)` as `StaticFiles` answers them in the 3.4.1 image.
type Asset = (&'static str, &'static [u8], &'static str, &'static str);
const ASSETS: [Asset; 3] = [
    (
        "assets/index-Cuh_ZP3x.js",
        include_bytes!("../../assets/simple-auth/index-Cuh_ZP3x.js"),
        "text/javascript; charset=utf-8",
        if AMD64 {
            "\"6bcd1bdb98e92f8f8e6f6fd372432feb\""
        } else {
            "\"1fdca36ec3ba25c5c311d1b8ed567004\""
        },
    ),
    (
        "pin_32.png",
        include_bytes!("../../assets/simple-auth/pin_32.png"),
        "image/png",
        if AMD64 {
            "\"b609561e4166baf4991f79c1a7643775\""
        } else {
            "\"f3d55549ab2299062bfc3325776ce0b5\""
        },
    ),
    (
        "pin_100.png",
        include_bytes!("../../assets/simple-auth/pin_100.png"),
        "image/png",
        if AMD64 {
            "\"bce5d19588b854a18b0061591bb68f71\""
        } else {
            "\"0476e0a7711d31fc80f06f5d821496c3\""
        },
    ),
];
/// The amd64 and arm64 images were built apart, so the files' times and `ETag`s differ.
const AMD64: bool = cfg!(target_arch = "x86_64");
/// Modification time of those files in the image.
const MTIME: i64 = if AMD64 { 1_796_989_623 } else { 1_796_989_682 };
/// `GZipMiddleware`'s `minimum_size`; images are never compressed.
const GZIP_MINIMUM: usize = 1024;

/// Jinja's rendering of `index.html`: one variable, and the last newline dropped. `None` when the
/// root needs Jinja's escaping.
fn render_page(root: &str) -> Option<String> {
    (!root.contains(['&', '<', '>', '"', '\''])).then(|| {
        PAGE.trim_end_matches('\n')
            .replace("{{ backend_server_base_url }}", root)
    })
}

fn dev_mode() -> bool {
    std::env::var("DEV_MODE").is_ok_and(|value| value == "true")
}

/// `GET /auth/`, `/auth/login` and `/auth/login/`: the sub-application's catch-all page.
pub async fn handle_page(original: Original, req: Request) -> Response {
    match render_page(&root_path()) {
        Some(page) if req.method() == Method::GET && !dev_mode() => {
            page_response(page, simple::all_admins(), req.headers())
        }
        _ => original::proxy(State(original), req).await,
    }
}

/// Under `all_admins` the reference's middleware makes every answer a stream, so
/// `GZipMiddleware` compresses even this short page.
fn page_response(page: String, streamed: bool, headers: &HeaderMap) -> Response {
    let html = (header::CONTENT_TYPE, "text/html; charset=utf-8");
    if !streamed {
        return ([html], page).into_response();
    }
    let vary = (header::VARY, "Accept-Encoding");
    match accepts_gzip(headers)
        .then(|| gzip_bytes(page.as_bytes()))
        .flatten()
    {
        Some(body) => ([html, vary, (header::CONTENT_ENCODING, "gzip")], body).into_response(),
        None => ([html, vary], page).into_response(),
    }
}

/// `GET` and `HEAD /auth/static/{path}` for the files the page loads.
pub async fn handle_static(original: Original, req: Request) -> Response {
    let path = req.uri().path().strip_prefix("/auth/static/");
    match path.and_then(|path| ASSETS.iter().find(|asset| asset.0 == path)) {
        Some(asset)
            if matches!(*req.method(), Method::GET | Method::HEAD)
                && !req.headers().contains_key(header::RANGE)
                && !dev_mode() =>
        {
            static_file(asset, req.method(), req.headers())
        }
        _ => original::proxy(State(original), req).await,
    }
}

/// `StaticFiles.is_not_modified`: `If-None-Match` alone decides when it is sent.
fn not_modified(etag: &str, headers: &HeaderMap) -> bool {
    let value = |name| {
        headers
            .get(name)
            .and_then(|v: &HeaderValue| v.to_str().ok())
    };
    if let Some(tags) = value(header::IF_NONE_MATCH) {
        return tags
            .split(',')
            .any(|tag| tag.trim_matches([' ', 'W', '/']) == etag);
    }
    value(header::IF_MODIFIED_SINCE)
        .and_then(parse_http_date)
        .is_some_and(|since| since >= MTIME)
}

fn static_file(asset: &Asset, method: &Method, headers: &HeaderMap) -> Response {
    let &(_, bytes, content_type, etag) = asset;
    if not_modified(etag, headers) {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response();
    }
    let head = method == Method::HEAD;
    let compressible = !head && bytes.len() >= GZIP_MINIMUM && !content_type.starts_with("image/");
    let gzipped = (compressible && accepts_gzip(headers))
        .then(|| gzip_bytes(bytes))
        .flatten();
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::LAST_MODIFIED, http_date(MTIME))
        .header(header::ETAG, etag);
    if compressible {
        response = response.header(header::VARY, "Accept-Encoding");
    }
    if gzipped.is_some() {
        response = response.header(header::CONTENT_ENCODING, "gzip");
    }
    let length = gzipped.as_ref().map_or(bytes.len(), Vec::len);
    let body = match gzipped {
        _ if head => Body::empty(),
        Some(compressed) => Body::from(compressed),
        None => Body::from(bytes),
    };
    response
        .header(header::CONTENT_LENGTH, length)
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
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
    let https = crate::proxy::effective(req).scheme == "https";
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
    airflow_api_core::teams::team_scope(claims)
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

/// The team-owned resources whose writes validate the existing row/body team like 3.4.1
/// (`core_api/security.py:_collect_teams_to_check`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TeamResource {
    Pool,
    Variable,
    Connection,
}

impl TeamResource {
    fn table_columns(self) -> (&'static str, &'static str) {
        match self {
            TeamResource::Pool => ("slot_pool", "pool"),
            TeamResource::Variable => ("variable", "key"),
            TeamResource::Connection => ("connection", "conn_id"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum TeamWriteError {
    BadRequest(String),
    Forbidden,
    Internal(String),
}

/// The raw `team_name` of a JSON body: `None` when absent/null or a non-object body, `Some("")`
/// when explicitly empty (`security.py:1427-1457`).
fn parse_team_body(body: &[u8]) -> Result<Option<String>, TeamWriteError> {
    if body.is_empty() {
        return Ok(None);
    }
    let parsed: Value = serde_json::from_slice(body)
        .map_err(|_| TeamWriteError::BadRequest("Request body is not valid JSON".to_string()))?;
    let Some(map) = parsed.as_object() else {
        return Ok(None);
    };
    match map.get("team_name") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(TeamWriteError::BadRequest(
            "'team_name' must be a string".to_string(),
        )),
    }
}

/// The existing `team_name` of each id of a team-owned resource: the batched lookup the bulk
/// `requires_access_*_bulk` dependencies do (`security.py:900-1120`).
pub async fn existing_team_names(
    resource: TeamResource,
    ids: &[String],
) -> Result<HashMap<String, Option<String>>, TeamWriteError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| TeamWriteError::Internal("database unavailable".to_string()))?;
    let (table, id_column) = resource.table_columns();
    let sql = format!("select {id_column}, team_name from {table} where {id_column} = any($1)");
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(pool)
        .await
        .map_err(|err| TeamWriteError::Internal(err.to_string()))?;
    let mut out = HashMap::new();
    for row in rows {
        use sqlx::Row;
        let id: String = row
            .try_get(0)
            .map_err(|err: sqlx::Error| TeamWriteError::Internal(err.to_string()))?;
        let team: Option<String> = row
            .try_get(1)
            .map_err(|err: sqlx::Error| TeamWriteError::Internal(err.to_string()))?;
        out.insert(id, team);
    }
    Ok(out)
}

/// `batch_is_authorized_{variable,connection,pool}` for a SimpleAuthManager multi-team caller:
/// every request's resource team must be one of the caller's teams (an empty team is no team)
/// and the role must be OP or ADMIN; an admin is always allowed (`simple_auth_manager.py:493-524`).
pub fn authorize_bulk_team(
    user: &User,
    requirements: &[(String, Option<String>)],
) -> Result<(), TeamWriteError> {
    // `batch_is_authorized_*` is `all(...)`: an action with no entities produces no request.
    if requirements.is_empty() {
        return Ok(());
    }
    if user.is_admin() {
        return Ok(());
    }
    if !airflow_fab::authorize::can_write_team_resource(&user.role) {
        return Err(TeamWriteError::Forbidden);
    }
    for (_, team) in requirements {
        if let Some(team) = team.as_deref().filter(|name| !name.is_empty())
            && !user.teams.iter().any(|name| name == team)
        {
            return Err(TeamWriteError::Forbidden);
        }
    }
    Ok(())
}

/// `requires_access_{pool,variable,connection}` for a SimpleAuthManager multi-team caller:
/// validate the existing row's team and the body's `team_name` (400s first), then the OP role
/// and team membership/admin (403). `method` is the reference resource method (`PATCH` is `PUT`).
pub async fn authorize_team_write(
    user: &User,
    method: &str,
    resource: TeamResource,
    path_id: Option<&str>,
    body: &[u8],
) -> Result<(), TeamWriteError> {
    let mut teams: HashSet<Option<String>> = HashSet::new();
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| TeamWriteError::Internal("database unavailable".to_string()))?;
    let db = |err: sqlx::Error| TeamWriteError::Internal(err.to_string());
    if method != "POST" {
        let existing = match path_id.filter(|id| !id.is_empty()) {
            Some(id) => {
                let (table, id_column) = resource.table_columns();
                let sql = format!("select team_name from {table} where {id_column} = $1 limit 1");
                sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
                    .bind(id)
                    .fetch_optional(pool)
                    .await
                    .map_err(db)?
                    .flatten()
            }
            None => None,
        };
        teams.insert(existing);
    }
    if method == "POST" || method == "PUT" {
        let raw = parse_team_body(body)?;
        if let Some(name) = raw.as_deref().filter(|name| !name.is_empty()) {
            let exists: bool =
                sqlx::query_scalar("select exists(select 1 from team where name = $1)")
                    .bind(name)
                    .fetch_one(pool)
                    .await
                    .map_err(db)?;
            if !exists {
                let rendered =
                    airflow_dags::stringify::python_repr(&Value::String(name.to_string()));
                return Err(TeamWriteError::BadRequest(format!(
                    "Team {rendered} does not exist"
                )));
            }
        }
        teams.insert(raw);
    }
    if !airflow_fab::authorize::can_write_team_resource(&user.role) {
        return Err(TeamWriteError::Forbidden);
    }
    if !user.is_admin() {
        for team in teams.iter().flatten() {
            if !team.is_empty() && !user.teams.iter().any(|name| name == team) {
                return Err(TeamWriteError::Forbidden);
            }
        }
    }
    Ok(())
}

/// `get_authorized_teams`: an admin belongs to every team, anyone else to the ones in the token
/// that exist. `None` with `multi_team` off.
pub async fn teams(user: &User) -> Result<Option<Vec<String>>, String> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    airflow_api_core::teams::authorized_teams(user)
        .await
        .map(Some)
        .map_err(|err| err.to_string())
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
    fn the_login_page_renders_like_jinja() {
        let page = render_page("/sub/").expect("plain root");
        assert!(page.contains(r#"<base href="/sub/" />"#));
        assert!(page.ends_with("</html>"));
        // The reference's `content-length` under the default root.
        assert_eq!(render_page("/").expect("plain root").len(), 488);
        assert_eq!(render_page("/a'b/"), None);
    }

    #[test]
    fn the_page_is_compressed_only_under_all_admins() {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "gzip".parse().expect("header"));
        let plain = page_response("x".to_string(), false, &headers);
        assert!(!plain.headers().contains_key(header::VARY));
        let streamed = page_response("x".to_string(), true, &headers);
        assert_eq!(streamed.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(streamed.headers()[header::VARY], "Accept-Encoding");
    }

    #[test]
    fn static_files_answer_like_starlette() {
        let get = |asset: &Asset, sent: Option<(header::HeaderName, &str)>, method: Method| {
            let mut headers = HeaderMap::new();
            if let Some((name, value)) = sent {
                headers.insert(name, value.parse().expect("header"));
            }
            static_file(asset, &method, &headers)
        };
        let (script, pin) = (&ASSETS[0], &ASSETS[1]);
        let gzip = Some((header::ACCEPT_ENCODING, "gzip"));
        let response = get(script, gzip.clone(), Method::GET);
        assert_eq!(response.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(response.headers()[header::VARY], "Accept-Encoding");
        let response = get(script, gzip.clone(), Method::HEAD);
        assert!(!response.headers().contains_key(header::VARY));
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "745914");
        let response = get(pin, gzip, Method::GET);
        assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(
            response.headers()[header::LAST_MODIFIED],
            if AMD64 {
                "Fri, 11 Dec 2026 11:47:03 GMT"
            } else {
                "Fri, 11 Dec 2026 11:48:02 GMT"
            }
        );
        let (tags, since) = (format!("\"x\", W/{}", pin.3), http_date(MTIME));
        for sent in [
            (header::IF_NONE_MATCH, tags.as_str()),
            (header::IF_MODIFIED_SINCE, since.as_str()),
        ] {
            let response = get(pin, Some(sent), Method::GET);
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        }
        let stale = Some((header::IF_NONE_MATCH, "\"x\""));
        assert_eq!(get(pin, stale, Method::GET).status(), StatusCode::OK);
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
    fn team_write_body_validation_matches_the_reference() {
        assert_eq!(parse_team_body(b""), Ok(None));
        assert_eq!(parse_team_body(br#"{"pool":"p"}"#), Ok(None));
        assert_eq!(parse_team_body(br#"{"team_name":null}"#), Ok(None));
        assert_eq!(
            parse_team_body(br#"{"team_name":""}"#),
            Ok(Some(String::new()))
        );
        assert_eq!(
            parse_team_body(br#"{"team_name":"team_a"}"#),
            Ok(Some("team_a".to_string()))
        );
        assert_eq!(parse_team_body(b"[]"), Ok(None));
        assert_eq!(
            parse_team_body(br#"{"team_name":1}"#),
            Err(TeamWriteError::BadRequest(
                "'team_name' must be a string".to_string()
            ))
        );
        assert_eq!(
            parse_team_body(b"{bad"),
            Err(TeamWriteError::BadRequest(
                "Request body is not valid JSON".to_string()
            ))
        );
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
    fn empty_bulk_requirements_pass_like_all() {
        let viewer = User {
            username: "v".into(),
            role: "viewer".into(),
            teams: vec![],
        };
        assert_eq!(authorize_bulk_team(&viewer, &[]), Ok(()));
        assert_eq!(
            authorize_bulk_team(&viewer, &[("PUT".into(), None)]),
            Err(TeamWriteError::Forbidden)
        );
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
            airflow_api_core::teams::authorized_from(&user("admin", &[]), existing()),
            ["team_a", "team_b"]
        );
        assert_eq!(
            airflow_api_core::teams::authorized_from(&user("op", &["team_b", "ghost"]), existing()),
            ["team_b"]
        );
        assert!(
            airflow_api_core::teams::authorized_from(&user("viewer", &[]), existing()).is_empty()
        );
    }
}
