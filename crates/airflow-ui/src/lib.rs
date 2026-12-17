//! The Dioxus UI crate: the frozen 3.4.0 route table, the app root and the server integration.
//!
//! Static files are served by the api-server front door from the `dx build` output under
//! `/static/rust-ui/`, not under Dioxus's default `/assets` (Airflow uses `/assets` for the
//! Assets page). The build script rewrites the generated index; a page that needs a file copied
//! from `public/` must reference `/static/rust-ui/<file>` explicitly instead of using
//! `asset!()`, which would emit `/assets/...`.

pub mod app;
pub mod base_path;
pub mod data;
pub mod detail;
pub mod pages;
pub mod plugins;
pub mod route_ownership;
pub mod routes;
pub mod shell;

pub use app::App;
pub use routes::Route;

#[cfg(feature = "server")]
pub mod server;
