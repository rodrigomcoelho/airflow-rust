//! The `"~"` API sentinel used by the global list pages.
//!
//! Source: `airflow-core/src/airflow/ui/src/pages/DagRuns/DagRuns.tsx:338`,
//! `TaskInstances.tsx:411-413`, `XCom.tsx:184`, `services.gen.ts:1154-1157` (the API documents
//! `~` for "all Dags"/"all runs"/"all tasks"). It is a value on the wire, never a missing value:
//! server functions must forward the literal tilde instead of turning it into `None`.

/// The literal every-scope sentinel.
pub const ALL: &str = "~";

/// Routes default `map_index` to `-1` for non-mapped task instances.
pub const NO_MAP_INDEX: i32 = -1;

/// The route/API value for a scope that may be absent.
pub fn or_all(value: Option<&str>) -> &str {
    value.filter(|value| !value.is_empty()).unwrap_or(ALL)
}

pub fn is_all(value: &str) -> bool {
    value == ALL
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_scopes_become_the_sentinel() {
        assert_eq!(or_all(None), "~");
        assert_eq!(or_all(Some("")), "~");
        assert_eq!(or_all(Some("canary")), "canary");
        assert!(is_all("~"));
        assert!(!is_all("-1"));
        assert_eq!(NO_MAP_INDEX, -1);
    }

    #[test]
    fn the_sentinel_survives_the_url_like_url_search_params() {
        use crate::query::{QueryParams, encode};
        // `URLSearchParams` serializes `~` as `%7E` and decodes it back to the literal tilde.
        assert_eq!(encode(ALL), "%7E");
        let params = QueryParams::parse("dag_id=%7E&dag_id=~");
        assert_eq!(params.get_all_raw("dag_id"), vec![ALL, ALL]);
        assert!(params.get_all_raw("dag_id").into_iter().all(is_all));
    }
}
