//! The fullstack app root: shell providers and the query cache over the frozen route table.
//!
//! The query cache is provided at the root so every page shares it. On the server the root
//! component renders once per request, which makes the cache per request and keeps one user's
//! rows out of another user's HTML; on the client it lives for the tab.
//!
//! The nav data is the first server future, for the same reason: SSR waits for the principal's
//! menus and the client hydrates the same values (the shell server function is the FND-04 subset).

use dioxus::prelude::*;

use crate::data::{QueryClient, server_fns};
use crate::plugins::{PluginCatalogProvider, PluginHostStyles};
use crate::routes::Route;
use crate::shell;

/// The Dioxus root.
///
/// The shell providers and the query cache are installed once, above the router, so every page and
/// the router layout read the same locale, timezone, color mode, shell data and cache. The shell
/// bootstrap comes from the request cookies on the server and from `document.cookie` in the
/// browser, so both sides render the same tree before hydration (ADR-119).
#[component]
pub fn App() -> Element {
    use_hook(crate::base_path::provide);
    use_context_provider(QueryClient::new);
    use_context_provider(shell::ShellToaster::new);
    let loaded = use_server_future(|| async { server_fns::shell().await.unwrap_or_default() })?;
    let data = loaded.read().clone().unwrap_or_default();
    let _ = shell::provide_shell_with(shell::bootstrap(), data);
    rsx! {
        PluginCatalogProvider {
            PluginHostStyles {}
            Router::<Route> {}
            shell::ShellToasterViewport {}
        }
    }
}
