//! The fullstack app root: a router over the frozen route table.

use dioxus::prelude::*;

use crate::routes::Route;

/// The Dioxus root. The shell, providers and page modules land here as their units are ported;
/// until then every route renders the placeholder from `routes`.
#[component]
pub fn App() -> Element {
    rsx! {
        Router::<Route> {}
    }
}
