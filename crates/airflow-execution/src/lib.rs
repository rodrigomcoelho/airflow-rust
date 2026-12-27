//! Execution API: the endpoints the Python worker calls while it runs a task.

#![deny(unsafe_code)]

pub mod asset_changes;
pub mod asset_events;
pub mod asset_lookup;
pub mod asset_state_store;
pub mod callbacks;
pub mod connection_tests;
pub mod hitl;
pub mod mapped;
pub mod port;
pub mod router;
pub mod runtime;
pub mod secrets;
mod secrets_child;
pub mod state_store;
pub mod task_groups;
pub mod task_reads;
pub mod team;
mod token_refresh;
pub mod trigger;
pub mod xcom;

pub use asset_events as events;
pub use asset_lookup as lookup;
pub use asset_state_store as assets;
pub use callbacks as callback;
pub use hitl as human;
pub use hitl::CreateBody as HitlCreateBody;
pub use port::{
    ExecutionError, Refresh, RunContext, RunPayload, StateOutcome, heartbeat, rtif,
    run_task_instance, successor, update_state,
};
pub use router::{refresh_from_config, router};

/// The last step before serving: a request that panics, as on an `airflow.cfg` value that cannot
/// be read, answers what the reference answers to an unhandled exception.
pub fn answer_500_on_panic(app: axum::Router) -> axum::Router {
    airflow_config::serve_requests();
    app.layer(tower_http::catch_panic::CatchPanicLayer::custom(
        |_: Box<dyn std::any::Any + Send>| {
            axum::response::IntoResponse::into_response((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
            ))
        },
    ))
}
pub use runtime::{
    SkipDownstreamPayload, TaskCoordinate, dag, dag_run, dag_run_state, dag_runs_count,
    previous_dag_run, previous_successful_dagrun, rendered_map_index, reschedule_start_date,
    skip_downstream,
};
pub use secrets::{
    Connection, Variable, VariableKeys, connection, delete_variable, get_variable, set_variable,
    variable_keys,
};
pub use state_store::{
    PutBody, clear as clear_state_store, delete as delete_state, get as get_state, set as set_state,
};
pub use task_groups::{
    breadcrumbs, count as ti_count, previous as previous_ti, states as ti_states,
};
pub use task_reads::{Filters as TiFilters, inactive_assets, set_dag_run_note};
pub use trigger::{TriggerPayload, trigger};
pub use xcom::{
    delete as delete_xcom, get as get_xcom, get_item as get_xcom_item, get_slice as get_xcom_slice,
    head_count as head_xcom, set as set_xcom,
};
