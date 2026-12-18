//! `/ui/api/dag_code/*`: the reads behind RT-10 (the Dag Code and Dag Versions tabs).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/Dag/Code/Code.tsx` reads `GET /api/v2/dagSources/{dag_id}` (with the selected
//!   `version_number`), `GET /api/v2/dags/{dag_id}/dagVersions` and, in diff mode, the source of
//!   the compared version;
//! - `pages/Dag/Versions/Versions.tsx` reads `GET /api/v2/dags/{dag_id}/dagVersions` for the two
//!   selects and `GET /api/v2/dags/{dag_id}/dagVersions/diff` for the comparison.
//!
//! Every read calls `airflow-api-core` in process (ADR-118) with the same FAB entity the REST
//! route checks: `DAG Versions` for the version list and the diff, `DAG Code` for the source (and
//! for the diff's values, which the reference redacts without it).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use airflow_ui_api::dto::runs::DagVersionResponse;

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity and invalidation.
pub const DAG_VERSIONS: &str = "DagVersionServiceGetDagVersions";
pub const DAG_SOURCE: &str = "DagSourceServiceGetDagSource";
pub const DAG_VERSION_DIFF: &str = "DagVersionServiceGetDagVersionDiff";

/// `DAGVersionCollectionResponse` (`datamodels/dag_version.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagVersionCollection {
    pub dag_versions: Vec<DagVersionResponse>,
    pub total_entries: i64,
}

/// `DAGSourceResponse` (`datamodels/dag_sources.py:31-40`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagSourceRow {
    #[serde(default)]
    pub content: Option<String>,
    pub dag_id: String,
    #[serde(default)]
    pub version_number: Option<i32>,
    pub dag_display_name: String,
    #[serde(default)]
    pub language: Option<String>,
}

/// `DAGVersionDiffResponse`: diff schema v1 (`serialization/dag_version_diff.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagVersionDiff {
    pub diff_schema_version: i64,
    pub base_version_number: i32,
    pub target_version_number: i32,
    pub serializer_versions: SerializerVersions,
    /// `"available"` or `"unavailable"`.
    pub mode: String,
    #[serde(default)]
    pub unavailable_reason: Option<String>,
    /// `"available"` or `"hidden"`: whether the caller may read the Dag's code.
    pub values_status: String,
    #[serde(default)]
    pub truncated: bool,
    pub total_changes: i64,
    #[serde(default)]
    pub changes: Vec<DagVersionDiffChange>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SerializerVersions {
    #[serde(default)]
    pub base: Option<i64>,
    #[serde(default)]
    pub target: Option<i64>,
}

/// One change. `before_value`/`after_value` stay in [`Self::extra`] because the API omits the key
/// for an absent side and sends `null` for a stored null, and the table shows the two differently.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagVersionDiffChange {
    pub path: String,
    pub operation: String,
    pub category: String,
    pub impact: String,
    #[serde(default = "one")]
    pub occurrence_count: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DagVersionDiffChange {
    /// The value of one side; `None` is an absent side, `Some(Value::Null)` a stored null.
    pub fn value(&self, side: &str) -> Option<&Value> {
        self.extra.get(side)
    }
}

fn one() -> i64 {
    1
}

pub fn dag_versions_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(DAG_VERSIONS)
        .param("dag_id", dag_id)
        .param("query", query)
}

pub fn dag_source_key(dag_id: &str, version_number: Option<i32>) -> QueryKey {
    QueryKey::new(DAG_SOURCE)
        .param("dag_id", dag_id)
        .param_opt("version_number", version_number)
}

pub fn dag_version_diff_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(DAG_VERSION_DIFF)
        .param("dag_id", dag_id)
        .param("query", query)
}

/// `GET /api/v2/dags/{dag_id}/dagVersions`.
#[get("/ui/api/dag_code/{dag_id}/versions?query")]
pub async fn dag_versions(
    dag_id: String,
    query: String,
) -> Result<DagVersionCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions =
            crate::data::auth::require_dag_or_wildcard("GET", &dag_id, &[Entity::Version]).await?;
        let readable = permissions.readable_dags();
        let body = airflow_api_core::ui::dag_code::dag_versions(&dag_id, &query, readable.as_ref())
            .await
            .map_err(crate::data::server_fns::api_error)?;
        serde_json::from_str(&body)
            .map_err(|_| crate::data::auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dagSources/{dag_id}?version_number=…`; `None` is the reference's 404.
#[get("/ui/api/dag_code/{dag_id}/source?version_number")]
pub async fn dag_source(
    dag_id: String,
    version_number: Option<i32>,
) -> Result<Option<DagSourceRow>, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions =
            crate::data::auth::require_dag_or_wildcard("GET", &dag_id, &[Entity::Code]).await?;
        let readable = permissions.readable_dags();
        let body =
            airflow_api_core::ui::dag_code::dag_source(&dag_id, version_number, readable.as_ref())
                .await
                .map_err(crate::data::server_fns::api_error)?;
        match body {
            Some(body) => serde_json::from_str(&body)
                .map(Some)
                .map_err(|_| crate::data::auth::server_error(500, "Internal Server Error")),
            None => Err(crate::data::auth::server_error(
                404,
                format!(
                    "The source code of the Dag {dag_id}, version_number {} was not found",
                    version_number.map_or_else(|| "None".to_string(), |value| value.to_string())
                ),
            )),
        }
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagVersions/diff?base_version_number&target_version_number&max_changes`.
#[get("/ui/api/dag_code/{dag_id}/versions/diff?query")]
pub async fn dag_version_diff(
    dag_id: String,
    query: String,
) -> Result<DagVersionDiff, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions =
            crate::data::auth::require_dag_or_wildcard("GET", &dag_id, &[Entity::Version]).await?;
        // `values_status`: the diff discloses values only to a caller who may read the Dag code.
        let include_values =
            airflow_fab::authorize::authorize_dag(&permissions, "GET", Some(&dag_id), Entity::Code);
        let body =
            airflow_api_core::ui::dag_code::dag_version_diff(&dag_id, &query, include_values)
                .await
                .map_err(crate::data::server_fns::api_error)?;
        serde_json::from_str(&body)
            .map_err(|_| crate::data::auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(feature = "server")]
use airflow_fab::authorize::Entity;

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use dioxus::server::ServerFunction;

    #[test]
    fn every_dag_code_read_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/dag_code/{dag_id}/versions",
            "/ui/api/dag_code/{dag_id}/source",
            "/ui/api/dag_code/{dag_id}/versions/diff",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }

    #[test]
    fn a_change_keeps_an_absent_side_distinct_from_a_null_one() {
        let change: DagVersionDiffChange = serde_json::from_str(
            r#"{"path":"a","operation":"changed","category":"task","impact":"execution",
                "occurrence_count":1,"before_value":null}"#,
        )
        .unwrap();
        assert_eq!(change.value("before_value"), Some(&Value::Null));
        assert_eq!(change.value("after_value"), None);
    }
}
