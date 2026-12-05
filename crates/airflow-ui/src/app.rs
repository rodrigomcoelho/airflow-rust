//! The fullstack app root: a router over the frozen route table.
//!
//! The query cache is provided at the root so every page shares it. On the server the root
//! component renders once per request, which makes the cache per request and keeps one user's
//! rows out of another user's HTML; on the client it lives for the tab.

use dioxus::prelude::*;

use crate::data::QueryClient;
use crate::routes::Route;

/// The Dioxus root. The shell and page modules land here as their units are ported; until then
/// every route renders the placeholder from `routes`.
#[component]
pub fn App() -> Element {
    use_context_provider(QueryClient::new);
    rsx! {
        Router::<Route> {}
    }
}
