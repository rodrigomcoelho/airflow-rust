//! Read-only admin pages (RT-27): `/configs`, `/plugins`, `/providers` and `/jobs`.
//!
//! Ports `pages/Configs/Configs.tsx`, `pages/Plugins.tsx`, `pages/Providers.tsx` and
//! `pages/Jobs.tsx` of Apache Airflow 3.4.0. The pages share the DataTable configuration and the
//! URL-backed pagination helpers in [`query`]; plugin/provider/config metadata is Python-defined
//! and comes from the metadata child, while jobs are native SQL (`airflow_api_core::jobs`).

pub(crate) const ADMIN_CSS: &str = include_str!("admin_readonly.css");

mod configs;
mod jobs;
mod plugins;
mod providers;
mod query;
mod server;

pub(crate) use configs::ConfigsPage;
pub(crate) use jobs::JobsPage;
pub(crate) use plugins::PluginsPage;
pub(crate) use providers::ProvidersPage;

use dioxus::prelude::*;

use crate::Route;

pub(crate) const OWNED_PREFIXES: &[&str] = &["/configs", "/jobs", "/plugins", "/providers"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Configs {} => Some(rsx! { ConfigsPage {} }),
        Route::Plugins {} => Some(rsx! { PluginsPage {} }),
        Route::Providers {} => Some(rsx! { ProvidersPage {} }),
        Route::Jobs {} => Some(rsx! { JobsPage {} }),
        _ => None,
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::test_ssr::get;
    use dioxus::server::axum::http::StatusCode;

    #[tokio::test]
    async fn ssr_renders_the_read_only_admin_pages_with_their_titles() {
        for (path, title, heading) in [
            ("/configs", "Config", "0 Configs"),
            ("/plugins", "Plugins", "Plugins"),
            ("/providers", "Providers", "Providers"),
            ("/jobs", "Jobs", "Jobs"),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(&format!("<title>{title} - Airflow</title>")),
                "{path} title: {body}"
            );
            assert!(
                body.contains(r#"data-testid="data-table-header""#),
                "{path} table header: {body}"
            );
            assert!(
                body.contains(&format!(">{heading}<")),
                "{path} heading {heading}: {body}"
            );
            // Without a token every data server function answers 401; the page still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }
}
