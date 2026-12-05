//! URL synchronization for the DataTable state.
//!
//! The URL is the table state store in Airflow 3.4.0: `offset` stores the page
//! index (not a row offset), `limit` the page size, repeated `sort` entries the
//! multi-sort, and `cursor` the cursor endpoint. Sorting is also mirrored into
//! localStorage so a fresh visit keeps the last sort for that pathname.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/components/DataTable/useTableUrlState.ts`
//! - `airflow-core/src/airflow/ui/src/components/DataTable/searchParams.ts`
//! - `airflow-core/src/airflow/ui/src/constants/localStorage.ts`

use airflow_ui_api::{LocalStorage, QueryKey, QueryParams, Sort, TableDefaults, TableState};

use super::model::{load_table_sorting, store_table_sorting};

/// Reads and writes the URL-backed table state with the page's defaults.
///
/// A page creates one per table and passes the same instance to `read` and
/// `write`. `default_sorting` mirrors the optional `defaultState` argument of
/// `useTableURLState`: when present it overrides the sorting saved in
/// localStorage. URL `sort` entries always win over both.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableUrlState {
    /// Pagination defaults; `page_index` is normally 0.
    pub defaults: TableDefaults,
    /// Explicit default sorting, usually from a page's initial state.
    pub default_sorting: Option<Vec<Sort>>,
}

impl TableUrlState {
    /// Defaults pagination to `default_page_size` (the API's `fallback_page_limit`).
    #[must_use]
    pub fn new(default_page_size: usize) -> Self {
        Self {
            defaults: TableDefaults {
                page_index: 0,
                page_size: default_page_size,
            },
            default_sorting: None,
        }
    }

    /// A page-level default sort, overriding the stored per-pathname sort.
    #[must_use]
    pub fn with_default_sorting(mut self, sorting: Vec<Sort>) -> Self {
        self.default_sorting = Some(sorting);
        self
    }

    /// `searchParamsToState`: URL pagination/cursor/sorts, falling back to the
    /// page default and then the pathname's stored sorting.
    #[must_use]
    pub fn read(
        &self,
        params: &QueryParams,
        page_name: &str,
        storage: &impl LocalStorage,
    ) -> TableState {
        let mut state = params.table_state(self.defaults.page_size);
        if !params.contains(QueryKey::Offset) {
            state.page_index = self.defaults.page_index;
        }
        if params.get_all(QueryKey::Sort).is_empty() {
            state.sorting = match &self.default_sorting {
                Some(sorting) => sorting.clone(),
                None => load_table_sorting(storage, page_name),
            };
        }
        state
    }

    /// `stateToSearchParams` plus the localStorage sort mirror.
    pub fn write(
        &self,
        params: &mut QueryParams,
        state: &TableState,
        page_name: &str,
        storage: &mut impl LocalStorage,
    ) {
        params.apply_table_state(state, self.defaults);
        store_table_sorting(storage, page_name, &state.sorting);
    }
}
