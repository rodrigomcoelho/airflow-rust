//! Dag bundles (RT-28): `/dag_bundles` and `/dag_bundles/:bundleName`.
//!
//! Ports `pages/DagBundles/*` and `pages/DagBundle/*` of Apache Airflow 3.4.0: the list with its
//! version, last-refreshed, import-error and active columns, the bundle header card and the parsed
//! file table with the import-error dialog.
//!
//! Data comes from `/ui/api/dag_bundles*` server functions backed by `airflow-api-core` in process
//! (ADR-118). The pages read and write the same URL keys as the reference, so bookmarks and shared
//! links keep working.

pub(crate) mod detail;
mod list;
mod version;

use dioxus::prelude::*;

use crate::Route;

pub(crate) const BUNDLES_CSS: &str = include_str!("bundles.css");

/// The whole family: the list and every bundle detail.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/dag_bundles"];
/// No exact route is owned separately: both routes are the prefix.
pub(crate) const OWNED_ROUTES: &[&str] = &[];

/// The route variants this unit renders; every other variant stays with the placeholder.
pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::DagBundles {} => Some(rsx! { list::BundlesPage {} }),
        Route::DagBundle { bundle_name } => Some(rsx! {
            detail::BundleDetailPage { bundle_name: bundle_name.clone() }
        }),
        _ => None,
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_list_and_detail_pages() {
        let (status, content_type, body) = get("/dag_bundles").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"), "{content_type}");
        assert!(body.contains("<title>Dag Bundles - Airflow</title>"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        // Without a token the data server function answers 401; the page still renders.
        assert!(body.contains("401"), "{body}");

        let (status, _, body) = get("/dag_bundles/ui_parity").await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.contains("<title>ui_parity - Airflow</title>"),
            "{body}"
        );
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_bundle_endpoints_are_registered() {
        for path in [
            "/ui/api/dag_bundles",
            "/ui/api/dag_bundles/ui_parity",
            "/ui/api/dag_bundles/ui_parity/files",
        ] {
            assert!(is_server_fn(&Method::GET, path), "{path} is not registered");
        }
        assert!(!is_server_fn(&Method::POST, "/ui/api/dag_bundles"));
    }
}
