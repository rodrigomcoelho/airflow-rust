//! Settings and security pages (RT-32): `/settings` and `/security/:page/*`.
//!
//! Ports `pages/Settings/Settings.tsx`, `pages/Security.tsx` and the security iframe URL sync of
//! `hooks/useIframeUrlSync.ts` of Apache Airflow 3.4.0. `/settings` edits browser-local
//! preferences only (the 11 keys of `airflow-ui-api::storage`, never a server profile); the
//! security pages frame the auth manager's `/auth/*` pages listed by `/ui/auth/menus`, and the
//! shell already renders those menu items under Security (`shell::security_items`).
//!
//! The settings controls reproduce the Chakra recipes Airflow pins: `Select` and `Switch` default
//! to `sm`, and the segmented control is the reference `system-components/SegmentedControl`
//! (ghost `md` buttons in a muted group). The values are the 3.4.0 tokens in `airflow-ui-kit`.

mod security;
mod settings_page;
mod storage;

use dioxus::prelude::*;

use crate::Route;

/// `/security/:page/*` is a whole prefix; `/settings` has no children.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/security"];
pub(crate) const OWNED_ROUTES: &[&str] = &["/settings"];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Settings {} => Some(rsx! { settings_page::SettingsPage {} }),
        Route::Security { page, rest } => Some(rsx! {
            security::SecurityPage { page: page.clone(), rest: rest.clone() }
        }),
        _ => None,
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::test_ssr::get;
    use dioxus::server::axum::http::StatusCode;

    #[tokio::test]
    async fn ssr_renders_the_settings_page_with_its_controls() {
        let (status, content_type, body) = get("/settings").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("<title>Settings - Airflow</title>"), "{body}");
        assert!(body.contains(r#"class="settings-page""#), "{body}");
        // The title is an h2 in the reference (`Heading` renders h2).
        assert!(
            body.contains(r#"<h2 class="settings-title">"#),
            "{body}"
        );
        for testid in [
            "default-landing-page",
            "default-graph-direction",
            "default-task-instance-tab",
            "clear-prevent-running-task",
            "clear-keep-task-state",
            "default-task-groups-expanded",
            "default-match-anywhere",
            "dags-list-show-recent-tasks",
        ] {
            assert!(
                body.contains(&format!(r#"data-testid="{testid}""#)),
                "{testid}: {body}"
            );
        }
        // The page has no server function of its own: the controls render from the defaults
        // even when the config query answers 401.
    }

    #[tokio::test]
    async fn an_unauthenticated_security_page_renders_the_not_found_page() {
        // Without a token the shell has no `/ui/auth/menus` items, so the framed page is absent
        // exactly like `Security.tsx` when the menu has no matching entry.
        let (status, _, body) = get("/security/users").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("<title>Security - Airflow</title>"), "{body}");
        assert!(body.contains("404"), "{body}");
        assert!(body.contains(r#"class="airflow-error-page""#), "{body}");
        assert!(!body.contains(r#"class="settings-security-frame""#), "{body}");
    }
}
