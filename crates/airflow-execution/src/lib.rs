//! Execution API: the endpoints the Python worker calls while it runs a task.

#![deny(unsafe_code)]

pub mod asset_events;
pub mod asset_lookup;
pub mod asset_state_store;
pub mod hitl;
pub mod mapped;
pub mod port;
pub mod router;
pub mod runtime;
pub mod secrets;
mod secrets_child;
pub mod state_store;
pub mod task_reads;
mod team;
mod token_refresh;
pub mod trigger;

pub use asset_events as events;
pub use asset_lookup as lookup;
pub use asset_state_store as assets;
pub use hitl as human;
pub use hitl::CreateBody as HitlCreateBody;
pub use port::{
    ExecutionError, Refresh, RunContext, RunPayload, StateOutcome, get_xcom, get_xcom_slice,
    heartbeat, rtif, run_task_instance, set_xcom, update_state,
};
pub use router::{refresh_from_config, router};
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
pub use task_reads::{
    Filters as TiFilters, breadcrumbs, count as ti_count, delete_xcom, inactive_assets,
    previous as previous_ti, set_dag_run_note, states as ti_states,
};
pub use trigger::{TriggerPayload, trigger};
