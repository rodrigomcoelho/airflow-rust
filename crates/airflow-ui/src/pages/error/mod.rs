//! RT-34 `*`: the catch-all error page.
//!
//! Ports `pages/Error.tsx` and the `path: "*"` branch of `router.tsx:307-310`. The page is the
//! last route of the Dioxus router and renders the shell's [`ErrorPage`] inside `BaseLayout`, like
//! the reference `errorElement`.
//!
//! The unit owns no URL of its own: the front door keeps every unowned prefix on the React SPA, so
//! this page only answers an unknown child of a prefix another unit already owns (`/pools/x`).
//! That is why the manifest lists no prefix here and the parity routes point inside owned families.

use dioxus::prelude::*;

use crate::shell::ErrorPage;
use crate::Route;

pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

const ERROR_CSS: &str = include_str!("error.css");

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::ErrorPage { .. } => Some(rsx! {
            style { dangerous_inner_html: ERROR_CSS }
            ErrorPage {}
        }),
        _ => None,
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::test_ssr::get;
    use dioxus::server::axum::http::StatusCode;

    #[tokio::test]
    async fn ssr_renders_the_catch_all_inside_the_shell() {
        // Unknown children of owned prefixes reach the Dioxus router; unknown top-level URLs stay
        // on the React SPA, so the catch-all is only listed for paths the front door forwards.
        for path in ["/pools/no-such-page", "/configs/no-such-page"] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(r#"class="airflow-error-page""#),
                "{path}: {body}"
            );
            assert!(
                body.contains("Page Not Found. Please check the URL and try again."),
                "{path}: {body}"
            );
            assert!(body.contains(">Back<"), "{path}: {body}");
            assert!(body.contains(">Home<"), "{path}: {body}");
            assert!(
                body.contains(r#"data-testid="main-content""#),
                "{path} must render inside the shell: {body}"
            );
        }
    }
}
