//! The UI data layer: a TanStack-Query-shaped cache and the `/ui/api/*` server functions.
//!
//! ## What it reproduces
//!
//! The React UI is a TanStack Query client over the generated OpenAPI services
//! (`airflow-core/src/airflow/ui/src/queryClient.ts`). This module keeps the parts that change
//! behavior:
//!
//! | React | Here |
//! |---|---|
//! | `queryKey: [operation, params]` (`openapi-gen/queries/common.ts`) | [`QueryKey`] |
//! | `staleTime: 5 min`, `refetchOnMount`, no window-focus refetch | [`client::DEFAULT_STALE_TIME`], [`QueryOptions`] |
//! | retry 3× on network/5xx/429, never on 4xx | [`client::RetryPolicy`] |
//! | `placeholderData: (prev) => prev` | [`QueryOptions::placeholder_data`] |
//! | `invalidateQueries({ queryKey: [operation] })` | [`QueryClient::invalidate`] |
//! | automatic `refetchInterval` | [`refresh::AutoRefresh`], [`RefetchInterval`] |
//! | 401 redirect, 403 blocklist (`main.tsx:57-99`) | [`QueryClient::observe_failure`] |
//! | 403 mutation toast (`queryClient.ts:41-64`) | [`QueryClient::forbidden_notice`] |
//! | SSR + hydration of the first page | `use_server_future` inside [`use_query`] |
//!
//! ## Shape of a page
//!
//! ```text
//! let pools = use_query(
//!     pool_list_key(&QueryParams::new()),
//!     || async { server_fns::pools(None).await.map_err(QueryError::from) },
//!     QueryOptions::default(),
//! )?;
//!
//! let add_pool = use_mutation(
//!     |body| async move { server_fns::create_pool(body).await.map_err(QueryError::from) },
//!     MutationOptions { invalidate: vec![POOL_LIST], ..Default::default() },
//! );
//! ```
//!
//! `App` provides one [`QueryClient`]; a test probe must provide its own. The cache is per app,
//! which makes it per SSR request — user-scoped rows never cross a request boundary.
//!
//! ## Server functions
//!
//! [`server_fns`] calls `airflow-api-core` in-process (never the Python fallback, ADR-118), and
//! [`auth`] enforces the REST permissions with the caller's cookie/Bearer. [`middleware`] ports
//! the JWT refresh middleware; it verifies the cookie for both the SSR page render and the server
//! functions, and clears an expired token exactly like `refresh_token.py`.
//!
//! [`client::DEFAULT_STALE_TIME`]: crate::data::client::DEFAULT_STALE_TIME

pub mod client;
pub mod config;
pub mod dashboard;
pub mod detail;
pub mod error;
pub mod example;
pub mod graph;
pub mod grid;
pub mod hooks;
pub mod key;
pub mod operations;
pub mod plugin_locales;
pub mod refresh;
pub mod runs_server;
pub mod server_fns;

#[cfg(feature = "server")]
pub mod auth;
#[cfg(feature = "server")]
pub mod middleware;

pub use client::{FetchOptions, QueryClient, QueryResult, QueryStatus, RetryPolicy};
pub use config::{UiConfig, use_auto_refresh, use_config};
pub use detail::{
    DAG_DETAILS, DAG_LIST, DAG_RUN, DAG_RUN_LIST, DagDetails, DagRunSummary,
    DagRunSummaryCollection, TaskInstanceSummary, TaskSummary, TriggerRequest, dag_details_key,
    dag_list_key, dag_run_key, dag_run_list_key, task_instance_key, task_key,
};
pub use error::{AuthReaction, QueryError, QueryErrorKind, login_redirect_url};
pub use example::PoolsVariablesExample;
pub use hooks::{
    MutationOptions, MutationState, QueryOptions, UseMutation, use_mutation, use_query,
    use_query_client,
};
pub use key::QueryKey;
pub use operations::{
    CONFIG, POOL_LIST, VARIABLE_LIST, config_key, pool_list_key, variable_list_key,
};
pub use refresh::{AutoRefresh, RefetchInterval};
pub use server_fns::{PoolBody, VariableBody};
