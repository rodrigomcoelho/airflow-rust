//! One router per route family.

mod assets;
mod auth;
mod connections;
mod dags;
mod ops;
mod system;
mod ui;

use axum::Router;

use crate::original::Original;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .merge(dags::router())
        .merge(assets::router())
        .merge(connections::router())
        .merge(ops::router())
        .merge(auth::router())
        .merge(ui::router())
        .merge(system::router())
}
