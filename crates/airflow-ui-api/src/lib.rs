//! The Airflow 3.4.1 UI compatibility contract.
//!
//! This crate owns the parts of the React UI that are not rendering: the 136 URL query keys, the
//! 22 global localStorage keys with their defaults, the `"~"` API sentinel, the alias/redirect
//! table, and the response DTOs shared with the server side. It has no database or browser
//! dependency so the same types compile for the server, the wasm client and unit tests.
//!
//! Sources (upstream `apache/airflow@3.4.0`):
//! - `airflow-core/src/airflow/ui/src/constants/searchParams.ts` — query keys.
//! - `airflow-core/src/airflow/ui/src/constants/localStorage.ts` — storage keys and pruning.
//! - `airflow-core/src/airflow/ui/src/hooks/useUserSettings.ts` — storage defaults.
//! - `airflow-core/src/airflow/ui/src/components/DataTable/searchParams.ts` — table URL state.
//! - `airflow-core/src/airflow/ui/src/hooks/useAdvancedSearch.ts` — `advanced_search` entries.
//! - `airflow-core/src/airflow/ui/src/router.tsx` — redirects and default tab.
//! - `airflow-core/src/airflow/api_fastapi/core_api/openapi/*.yaml` — response DTOs.

pub mod aliases;
pub mod base_path;
pub mod dto;
pub mod endpoints;
pub mod query;
pub mod sentinel;
pub mod storage;

pub use aliases::{REDIRECTS, RedirectRule, redirect_for};
pub use base_path::{base_path, set_base_path, with_base};
pub use query::{
    PERSISTENT_SEARCH_PARAM_KEYS, QueryKey, QueryParams, Sort, TableDefaults, TableState,
    merge_persistent_search_href, merge_persistent_search_params, strip_dags_list_position,
};
pub use sentinel::{ALL, NO_MAP_INDEX, or_all};
pub use storage::{
    LocalStorage, MemoryStorage, StorageKey, UserSettings, column_visibility_key,
    task_instance_default_path,
};
