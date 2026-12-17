//! The path of `[api] base_url`: the prefix every link outside the router needs.
//!
//! React resolves its links against `<base href>` and the router `basename`. The Dioxus router adds
//! the prefix to `Link` and navigator targets itself, so use [`with_base`] only for raw
//! `href`/`src`/`fetch`/`location`/`history` URLs, and only where they reach the page: comparisons
//! with the current route use the path without it.

use std::sync::OnceLock;

static BASE_PATH: OnceLock<String> = OnceLock::new();

/// Set the deployment's base path (`/airflow/`) once, before the first render. Later calls are
/// ignored.
pub fn set_base_path(path: &str) {
    let _ = BASE_PATH.set(path.trim_end_matches('/').to_string());
}

/// `/airflow`, or an empty string for a root deployment.
pub fn base_path() -> &'static str {
    BASE_PATH.get().map_or("", String::as_str)
}

/// Prefix a root-absolute path. Full URLs, `//host`, `?query` and `#hash` are returned as they are.
pub fn with_base(path: impl AsRef<str>) -> String {
    join(base_path(), path.as_ref())
}

fn join(base: &str, path: &str) -> String {
    if path.starts_with('/') && !path.starts_with("//") {
        format!("{base}{path}")
    } else {
        path.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_root_absolute_paths_get_the_prefix() {
        assert_eq!(join("/airflow", "/dags?x=1#a"), "/airflow/dags?x=1#a");
        assert_eq!(join("/airflow", "/"), "/airflow/");
        for other in ["https://host/dags", "//host/dags", "?x=1", "#12", ""] {
            assert_eq!(join("/airflow", other), other);
        }
        assert_eq!(join("", "/dags"), "/dags");
    }
}
