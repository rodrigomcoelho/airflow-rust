//! URL safety and internal-route detection for plugin link actions.
//!
//! Sources: `airflow-core/src/airflow/ui/src/utils/links.ts`
//! (`getSafeExternalUrl`, `getLinkTarget`, `getInternalRouteTo`) and
//! `components/PluginActions/PluginLinkAction.tsx` (Airflow 3.4.0).
//!
//! A plugin link's href is not purely the plugin's: `{DAG_ID}` and friends interpolate
//! Dag-author-controlled identifiers into it, so it is run through the same scheme allowlist as
//! upstream before rendering. `javascript:`, `data:`, `file:` and `vbscript:` are rejected; a
//! rejected href renders nothing rather than a dead button.
//!
//! "Internal" means *an Airflow UI route*, not merely same-origin: `/api/v2/...` and a plugin's
//! own FastAPI pages share the origin but leave the SPA, so they open in a new tab. The frozen
//! [`Route`] table is the route inventory; the catch-all (`ErrorPage`) is not a route.

use std::str::FromStr;

use url::Url;

use crate::Route;

/// The URL schemes a plugin href may use when it is not same-origin (`links.ts:118-161`).
const SAFE_SCHEMES: &[&str] = &["http", "https", "mailto"];

/// Pass-through filter for hrefs from outside the application.
///
/// The original string (trimmed) is returned, not a normalized URL: the browser resolves
/// relative links itself, and upstream also passes the trimmed input through.
pub fn safe_external_url(url: &str) -> Option<String> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Ok(parsed) = Url::parse(trimmed) {
        return SAFE_SCHEMES
            .contains(&parsed.scheme())
            .then(|| trimmed.to_string());
    }

    // `Url` has no base here, so a relative URL fails to parse. A protocol-relative URL is an
    // absolute http(s) URL in the browser and is allowed; anything that looks absolute but does
    // not parse is rejected (upstream `new URL` throws and returns undefined).
    if trimmed.starts_with("//") {
        return Url::parse(&format!("https:{trimmed}"))
            .ok()
            .filter(|parsed| SAFE_SCHEMES.contains(&parsed.scheme()))
            .map(|_| trimmed.to_string());
    }
    if looks_absolute(trimmed) {
        return None;
    }

    Some(trimmed.to_string())
}

/// Whether `value` starts with a URL scheme (`scheme:`), including a malformed absolute URL.
///
/// Only called after `Url::parse` failed: a valid absolute URL was already classified above, so
/// any scheme left here is either unsupported or unparsable and must be rejected.
fn looks_absolute(value: &str) -> bool {
    let mut characters = value.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() {
        return false;
    }
    characters
        .take_while(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
        })
        .last()
        .is_some_and(|_| value.contains(':'))
}

/// A current page for query-string merging.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CurrentLocation<'a> {
    pub pathname: &'a str,
    pub search: &'a str,
}

/// Resolve `url` to a path this UI owns, or `None` when it must open as a document request.
///
/// `origin` is the deployment origin when the caller knows it (a server render can take it from
/// the request); without it a relative href is still internal, while every absolute URL is
/// treated as external. `base_path` is the deployment root (`[api] base_url` path, `"/"` by
/// default); the returned path includes it, because it is handed to a plain `<a href>` rather
/// than a router link that would add the basename itself.
pub fn internal_route_to(
    url: &str,
    origin: Option<&str>,
    base_path: &str,
    current: Option<CurrentLocation<'_>>,
) -> Option<String> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return None;
    }

    let base_path = normalize_base_path(base_path);
    let (pathname, search, hash) = split_url(trimmed, origin, current)?;

    // A root-absolute path is written without knowing the deployment's base path. Match the
    // path as written (the root deployment), or with the base path stripped/added.
    let candidates = if base_path.is_empty() {
        vec![pathname.clone()]
    } else if pathname == base_path {
        vec!["/".to_string()]
    } else if let Some(rest) = pathname.strip_prefix(&format!("{base_path}/")) {
        vec![format!("/{rest}")]
    } else {
        vec![pathname.clone(), format!("{base_path}{pathname}")]
    };

    let matched = candidates
        .into_iter()
        .find(|candidate| is_ui_route(candidate))?;
    let relative = strip_base(&matched, &base_path);
    let merged_search = merge_search(relative, &search, current);
    let hash = hash.map(|hash| format!("#{hash}")).unwrap_or_default();

    Some(format!(
        "{}{}{}{}",
        base_path, relative, merged_search, hash
    ))
}

fn normalize_base_path(base_path: &str) -> String {
    let trimmed = base_path.trim_end_matches('/');
    if trimmed.is_empty() || trimmed == "/" {
        String::new()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn strip_base<'a>(path: &'a str, base_path: &str) -> &'a str {
    if base_path.is_empty() {
        return path;
    }
    let rest = path.strip_prefix(base_path).unwrap_or(path);
    if rest.is_empty() {
        "/"
    } else if rest.starts_with('/') {
        rest
    } else {
        path
    }
}

fn is_ui_route(path: &str) -> bool {
    !path.is_empty()
        && Route::from_str(path).is_ok_and(|route| !matches!(route, Route::ErrorPage { .. }))
}

/// `new URL(url, base)`: returns `(pathname, search, hash)` with the leading `?`/`#` removed.
fn split_url(
    url: &str,
    origin: Option<&str>,
    current: Option<CurrentLocation<'_>>,
) -> Option<(String, String, Option<String>)> {
    let pathless = url.starts_with('?') || url.starts_with('#');
    if pathless && current.is_none() {
        return None;
    }

    if let Ok(parsed) = Url::parse(url) {
        if let Some(origin) = origin
            && parsed.origin().ascii_serialization() != origin.trim_end_matches('/')
        {
            return None;
        }
        return Some((
            parsed.path().to_string(),
            parsed.query().unwrap_or_default().to_string(),
            parsed.fragment().map(str::to_string),
        ));
    }

    let base = match origin.and_then(|origin| Url::parse(origin).ok()) {
        Some(origin) => origin,
        None => Url::parse("http://localhost").expect("static base URL"),
    };

    let resolved = if pathless {
        let current = current?;
        let current_path = if current.pathname.starts_with('/') {
            current.pathname.to_string()
        } else {
            format!("/{}", current.pathname)
        };
        base.join(&current_path).ok()?.join(url).ok()?
    } else {
        base.join(url).ok()?
    };

    if let Some(origin) = origin
        && resolved.origin().ascii_serialization() != origin.trim_end_matches('/')
    {
        return None;
    }
    if origin.is_none() && resolved.host_str() != Some("localhost") {
        // A protocol-relative or otherwise off-origin URL without a known origin must not be
        // treated as internal.
        return None;
    }

    Some((
        resolved.path().to_string(),
        resolved.query().unwrap_or_default().to_string(),
        resolved.fragment().map(str::to_string),
    ))
}

/// `mergeSearch`: keep the current query only when the path does not change; a key the link
/// names replaces every value the page had for it.
fn merge_search(pathname: &str, link_search: &str, current: Option<CurrentLocation<'_>>) -> String {
    let Some(current) = current else {
        return query_string(link_search);
    };
    if !is_same_path(current.pathname, pathname) {
        return query_string(link_search);
    }

    let mut merged: Vec<(String, String)> =
        form_urlencoded::parse(current.search.trim_start_matches('?').as_bytes())
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
    let link: Vec<(String, String)> =
        form_urlencoded::parse(link_search.trim_start_matches('?').as_bytes())
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
    let replaced: Vec<&str> = link.iter().map(|(key, _)| key.as_str()).collect();
    merged.retain(|(key, _)| !replaced.contains(&key.as_str()));
    merged.extend(link);

    query_string_pairs(&merged)
}

fn query_string(search: &str) -> String {
    if search.is_empty() {
        String::new()
    } else {
        format!("?{search}")
    }
}

fn query_string_pairs(pairs: &[(String, String)]) -> String {
    let encoded = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    if encoded.is_empty() {
        String::new()
    } else {
        format!("?{encoded}")
    }
}

fn is_same_path(left: &str, right: &str) -> bool {
    let left = decode_segments(left);
    let right = decode_segments(right);
    left == right
}

fn decode_segments(path: &str) -> Vec<String> {
    path.split('/')
        .map(|segment| {
            percent_encoding::percent_decode_str(segment)
                .decode_utf8()
                .map(|decoded| decoded.into_owned())
                .unwrap_or_else(|_| segment.to_string())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: &str = "https://airflow.example.com";

    #[test]
    fn safe_urls_pass_through_trimmed() {
        for url in [
            "http://example.com/path",
            "https://example.com/path?q=1#anchor",
            "mailto:ops@example.com",
            "/dags/my_dag",
            "#section",
            "?owner=me",
            "https://airflow.example.com/dags",
            "  https://example.com/x  ",
        ] {
            assert_eq!(safe_external_url(url).as_deref(), Some(url.trim()), "{url}");
        }
    }

    #[test]
    fn unsafe_schemes_are_rejected() {
        for url in [
            "javascript:alert(1)",
            "JavaScript:alert(1)",
            " javascript:alert(1)",
            "data:text/html,<script>alert(1)</script>",
            "file:///etc/passwd",
            "vbscript:msgbox(1)",
            "ftp://example.com/file",
            "",
            "   ",
            "http://[",
        ] {
            assert_eq!(safe_external_url(url), None, "{url}");
        }
    }

    #[test]
    fn protocol_relative_urls_are_external_http() {
        assert_eq!(
            safe_external_url("//example.com/x").as_deref(),
            Some("//example.com/x")
        );
    }

    #[test]
    fn internal_routes_are_recognised() {
        for path in [
            "/dags",
            "/dags/etl_sales",
            "/dags/etl_sales/runs/manual__1",
            "/dags/etl_sales/runs/manual__1/tasks/load",
            "/dags/etl_sales/plugin/my-view",
        ] {
            assert_eq!(
                internal_route_to(path, Some(ORIGIN), "/", None).as_deref(),
                Some(path),
                "{path}"
            );
        }
    }

    #[test]
    fn absolute_same_origin_urls_are_internal() {
        assert_eq!(
            internal_route_to(
                "https://airflow.example.com/dags/etl_sales",
                Some(ORIGIN),
                "/",
                None
            )
            .as_deref(),
            Some("/dags/etl_sales")
        );
    }

    #[test]
    fn non_ui_same_origin_paths_are_external() {
        for path in [
            "/api/v2/plugins",
            "/plugin-api/catalog/report",
            "/pluginsv2/",
        ] {
            assert_eq!(
                internal_route_to(path, Some(ORIGIN), "/", None),
                None,
                "{path}"
            );
        }
    }

    #[test]
    fn cross_origin_and_unparsable_urls_are_external() {
        assert_eq!(
            internal_route_to(
                "https://example.com/dags/etl_sales",
                Some(ORIGIN),
                "/",
                None
            ),
            None
        );
        assert_eq!(internal_route_to("http://[", Some(ORIGIN), "/", None), None);
    }

    #[test]
    fn the_base_path_is_tried_and_kept() {
        assert_eq!(
            internal_route_to("/dags", Some(ORIGIN), "/airflow", None).as_deref(),
            Some("/airflow/dags")
        );
        assert_eq!(
            internal_route_to("/airflow/dags", Some(ORIGIN), "/airflow", None).as_deref(),
            Some("/airflow/dags")
        );
    }

    #[test]
    fn the_current_query_is_kept_only_on_the_same_path() {
        let current = CurrentLocation {
            pathname: "/dags",
            search: "?tags=ml&paused=false",
        };
        assert_eq!(
            internal_route_to("/dags?details=etl", Some(ORIGIN), "/", Some(current)).as_deref(),
            Some("/dags?tags=ml&paused=false&details=etl")
        );
        assert_eq!(
            internal_route_to("/dags", Some(ORIGIN), "/", Some(current)).as_deref(),
            Some("/dags?tags=ml&paused=false")
        );
        assert_eq!(
            internal_route_to("/dags", Some(ORIGIN), "/", {
                Some(CurrentLocation {
                    pathname: "/dags",
                    search: "",
                })
            })
            .as_deref(),
            Some("/dags")
        );
        assert_eq!(
            internal_route_to(
                "/dags/etl_sales?details=1",
                Some(ORIGIN),
                "/",
                Some(current)
            )
            .as_deref(),
            Some("/dags/etl_sales?details=1")
        );
    }

    #[test]
    fn a_named_key_replaces_every_current_value() {
        let current = CurrentLocation {
            pathname: "/dags",
            search: "?tags=ml&tags=ops&paused=false",
        };
        assert_eq!(
            internal_route_to("/dags?tags=sales", Some(ORIGIN), "/", Some(current)).as_deref(),
            Some("/dags?paused=false&tags=sales")
        );
        assert_eq!(
            internal_route_to(
                "/dags?tags=sales&tags=ops",
                Some(ORIGIN),
                "/",
                Some(current)
            )
            .as_deref(),
            Some("/dags?paused=false&tags=sales&tags=ops")
        );
    }

    #[test]
    fn encoded_segments_compare_decoded() {
        let run_id = "manual__2026-10-20T12:00:00+00:00";
        let encoded = "manual__2026-10-20T12%3A00%3A00%2B00%3A00";
        let current = CurrentLocation {
            pathname: "/dags/etl_sales/runs/manual__2026-10-20T12:00:00+00:00",
            search: "?state=failed",
        };
        let expected = format!("/dags/etl_sales/runs/{encoded}?state=failed&details=1");
        assert_eq!(
            internal_route_to(
                &format!("/dags/etl_sales/runs/{encoded}?details=1"),
                Some(ORIGIN),
                "/",
                Some(current)
            )
            .as_deref(),
            Some(expected.as_str())
        );
        assert_eq!(run_id, "manual__2026-10-20T12:00:00+00:00");
    }

    #[test]
    fn query_and_hash_only_hrefs_keep_the_current_page() {
        let current = CurrentLocation {
            pathname: "/dags",
            search: "?tags=ml",
        };
        assert_eq!(
            internal_route_to("?details=1", Some(ORIGIN), "/", Some(current)).as_deref(),
            Some("/dags?tags=ml&details=1")
        );
        assert_eq!(
            internal_route_to("#notes", Some(ORIGIN), "/", Some(current)).as_deref(),
            Some("/dags?tags=ml#notes")
        );
    }

    #[test]
    fn a_pathless_href_without_a_location_is_external() {
        assert_eq!(
            internal_route_to("?details=1", Some(ORIGIN), "/", None),
            None
        );
    }
}
