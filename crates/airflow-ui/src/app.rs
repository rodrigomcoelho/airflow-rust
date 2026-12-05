//! The fullstack app root: shell providers over the frozen route table.

use dioxus::prelude::*;

use crate::routes::Route;
use crate::shell;

/// The Dioxus root.
///
/// The shell providers are installed once, above the router, so every page and the router layout
/// read the same locale, timezone, color mode and shell data. The bootstrap comes from the request
/// cookies on the server and from `document.cookie` in the browser, so both sides render the same
/// tree before hydration (ADR-119).
#[component]
pub fn App() -> Element {
    let _ = shell::provide_shell(shell::bootstrap());
    rsx! {
        Router::<Route> {}
    }
}
