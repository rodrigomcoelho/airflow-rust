//! Paths and URLs for the endpoints the first UI pages consume.
//!
//! The deployment mounts the UI at `/ui`, server functions at `/ui/api/` (ADR-10) and the public
//! API at `/api/v2`. These helpers keep the strings in one place; the query part is built with
//! [`crate::query::QueryParams`] so repeated values survive.

use crate::query::QueryParams;

pub const UI_DAGS: &str = "/ui/dags";
pub const UI_DAG_FOLDERS: &str = "/ui/dags/folders";
pub const UI_DAG_TIMETABLE_TYPES: &str = "/ui/dags/timetable_types";
pub const UI_DAG_RUN_STATE_COUNTS: &str = "/ui/dags/run_state_counts";
pub const UI_CONFIG: &str = "/ui/config";
pub const API_DAGS: &str = "/api/v2/dags";
pub const API_POOLS: &str = "/api/v2/pools";
pub const API_VARIABLES: &str = "/api/v2/variables";
pub const API_CONNECTIONS: &str = "/api/v2/connections";

/// Append a query string when there is one.
pub fn with_query(path: &str, params: &QueryParams) -> String {
    crate::query::join_path_and_query(path, params)
}

/// `/api/v2/pools?limit=..&offset=..`.
pub fn pools_url(limit: i64, offset: i64) -> String {
    let mut params = QueryParams::new();
    params.set(crate::QueryKey::Limit, limit.to_string());
    params.set(crate::QueryKey::Offset, offset.to_string());
    with_query(API_POOLS, &params)
}

/// The Dag list BFF URL, including the repeated filter values.
pub fn ui_dags_url(params: &QueryParams) -> String {
    with_query(UI_DAGS, params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_url_carries_pagination() {
        assert_eq!(pools_url(50, 100), "/api/v2/pools?limit=50&offset=100");
    }

    #[test]
    fn dags_url_preserves_repeated_tags() {
        let mut params = QueryParams::new();
        params.append(crate::QueryKey::Tags, "a");
        params.append(crate::QueryKey::Tags, "b");
        assert_eq!(ui_dags_url(&params), "/ui/dags?tags=a&tags=b");
    }
}
