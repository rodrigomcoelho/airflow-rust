//! The path of `[api] base_url`: the deployment root the front door answers under.
//!
//! Sources: `api_fastapi/app.py:49-64` (`API_ROOT_PATH`, `get_cookie_path`) and Starlette's
//! `_utils.get_route_path`, which drops the root path before routing.

use axum::Router;
use axum::extract::Request;
use axum::http::Uri;
use axum::http::uri::PathAndQuery;
use tower::util::MapRequest;

/// `API_ROOT_PATH`: always starts and ends with `/`, so it is also the cookie path.
pub fn root_path() -> String {
    from_base_url(&airflow_config::get("api", "base_url").unwrap_or_default())
}

fn from_base_url(base_url: &str) -> String {
    let after_authority = match base_url.split_once("//") {
        Some((_, rest)) => rest.find('/').map_or("", |slash| &rest[slash..]),
        None if base_url.starts_with('/') => base_url,
        None => "",
    };
    let path = after_authority.split(['?', '#']).next().unwrap_or_default();
    // Doubled slashes are collapsed: a root of `//` would turn our redirects into `//auth/...`.
    path.split('/')
        .filter(|segment| !segment.is_empty())
        .fold("/".to_string(), |root, segment| format!("{root}{segment}/"))
}

/// `get_route_path`: the path below `prefix` (`/airflow`), or `None` when it is outside it.
fn strip(uri: &Uri, prefix: &str) -> Option<Uri> {
    let rest = uri.path_and_query()?.as_str().strip_prefix(prefix)?;
    let stripped = match rest.chars().next() {
        Some('/') => rest.to_string(),
        None | Some('?') => format!("/{rest}"),
        _ => return None,
    };
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(PathAndQuery::try_from(stripped).ok()?);
    Uri::from_parts(parts).ok()
}

/// Answer `router` under `root` as well as at `/`, like the reference. With the default root the
/// router is returned unchanged.
pub fn mount(router: Router, root: &str) -> Router {
    let prefix = root.trim_end_matches('/').to_string();
    if prefix.is_empty() {
        return router;
    }
    // The prefix must go before routing, so this wraps the router instead of being a layer on it.
    Router::new().fallback_service(MapRequest::new(router, move |mut req: Request| {
        if let Some(uri) = strip(req.uri(), &prefix) {
            *req.uri_mut() = uri;
        }
        req
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::StatusCode;
    use tower::ServiceExt;

    #[test]
    fn the_root_path_follows_the_reference() {
        for (base_url, root) in [
            ("", "/"),
            ("http://localhost:8080", "/"),
            ("http://localhost:8080/", "/"),
            ("http://localhost:8080/airflow", "/airflow/"),
            ("http://localhost:8080/airflow/", "/airflow/"),
            ("https://host/team/airflow?x=1", "/team/airflow/"),
            ("/airflow", "/airflow/"),
            ("http://localhost:8080//", "/"),
            ("http://localhost:8080//airflow//", "/airflow/"),
        ] {
            assert_eq!(from_base_url(base_url), root, "{base_url}");
        }
    }

    #[test]
    fn only_a_whole_segment_is_stripped() {
        for (uri, expected) in [
            ("/airflow/dags?x=%2Fa", Some("/dags?x=%2Fa")),
            ("/airflow/dags/a%2Fb", Some("/dags/a%2Fb")),
            ("/airflow", Some("/")),
            ("/airflow?x=1", Some("/?x=1")),
            ("/airflow/", Some("/")),
            ("/airflowish/dags", None),
            ("/dags", None),
        ] {
            let stripped = strip(&uri.parse().expect("uri"), "/airflow");
            assert_eq!(
                stripped.map(|uri| uri.to_string()).as_deref(),
                expected,
                "{uri}"
            );
        }
    }

    async fn get(app: &Router, uri: &str) -> (StatusCode, String) {
        let request = Request::builder()
            .uri(uri)
            .body(Body::empty())
            .expect("request");
        let response = app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.expect("body");
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// The original is a server that echoes the request target it receives.
    #[tokio::test]
    async fn a_prefixed_call_is_native_and_the_proxy_keeps_the_prefix() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        let echo = Router::new().fallback(|uri: Uri| async move { format!("original {uri}") });
        tokio::spawn(async move { axum::serve(listener, echo).await });

        let original = crate::original::Original::stub(port, "/airflow/");
        let app = mount(crate::units::router().with_state(original), "/airflow/");

        let (status, native) = get(&app, "/airflow/api/v2/version").await;
        assert_eq!(status, StatusCode::OK);
        assert!(native.contains("3.4.1"), "{native}");
        assert_eq!(get(&app, "/api/v2/version").await.1, native);

        let (_, proxied) = get(&app, "/airflow/auth/login/?next=%2Fairflow%2Fdags").await;
        assert_eq!(
            proxied,
            "original /airflow/auth/login/?next=%2Fairflow%2Fdags"
        );
    }
}
