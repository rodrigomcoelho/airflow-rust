//! Native reads of the Dag Code and Dag Versions tabs (RT-10).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/public/dag_sources.py:51-115`
//!   (`GET /api/v2/dagSources/{dag_id}` with the optional `version_number`);
//! - `.../routes/public/dag_versions.py:144-200` (`GET /api/v2/dags/{dag_id}/dagVersions` and the
//!   single version) and `.../dag_versions.py:53` (the `order_by` allow-list);
//! - `.../routes/public/dag_versions.py` for the diff route and `serialization/dag_version_diff.py`
//!   for the engine.
//!
//! `airflow-dags` owns the SQL, the version lookup and the diff engine; this module only parses the
//! query the page sends and maps the domain errors onto the API statuses the pages already render.

use std::collections::HashSet;

use crate::error::ApiError;

/// `GET /api/v2/dags/{dag_id}/dagVersions`.
///
/// The query is passed through; [`airflow_dags::parse_version_params`] owns the ordering
/// allow-list. `bundle_url` is null without a signed URL template, like `dagBundles`.
pub async fn dag_versions(
    dag_id: &str,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    let params = airflow_dags::parse_version_params(query).map_err(|error| match error {
        airflow_dags::ListError::Invalid {
            field,
            input,
            message,
            kind,
        } => ApiError::Invalid {
            field,
            input,
            message,
            kind,
        },
        airflow_dags::ListError::InvalidMany(errors) => crate::error::first_query_error(errors),
        airflow_dags::ListError::TooMany(values) => {
            ApiError::BadRequest(airflow_dags::dag_list::ordering_too_many_detail(&values))
        }
        other => ApiError::BadRequest(other.body()),
    })?;
    if dag_id != "~" && !airflow_dags::dag_exists::serialized_dag_exists(dag_id).await? {
        return Err(super::detail::dag_not_found(dag_id));
    }
    airflow_dags::dag_versions_scoped(dag_id, &params, readable_dags)
        .await
        .map(|collection| collection.to_json())
        .map_err(ApiError::Internal)
}

/// `GET /api/v2/dagSources/{dag_id}?version_number=…` as JSON.
///
/// `None` is the reference's 404: a Dag with run history but no stored source (or a version whose
/// `dag_code` row is missing) has no code, and `Code.tsx` renders its empty state instead of an
/// error.
pub async fn dag_source(
    dag_id: &str,
    version_number: Option<i32>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<String>, ApiError> {
    match airflow_dags::dag_source(dag_id, version_number, readable_dags).await {
        Ok(source) => Ok(Some(source.to_json())),
        Err(airflow_dags::ApiError::NotFound(_) | airflow_dags::ApiError::NotFoundValue(_)) => {
            Ok(None)
        }
        Err(error) => Err(ApiError::Response {
            status: error.status(),
            message: error.body(),
        }),
    }
}

/// `GET /api/v2/dags/{dag_id}/dagVersions/diff?base_version_number&target_version_number[&max_changes]`.
///
/// `include_values` is the caller's `DAG Code` read: without it the diff redacts both sides
/// (`dag_versions.py:108-112`).
pub async fn dag_version_diff(
    dag_id: &str,
    query: &str,
    include_values: bool,
) -> Result<String, ApiError> {
    let params = DiffQuery::parse(query)?;
    match airflow_dags::diff(
        dag_id,
        params.base,
        params.target,
        params.max_changes,
        include_values,
    )
    .await
    {
        Ok(body) => Ok(body),
        Err(airflow_dags::DiffError::NotFound(detail)) => Err(ApiError::Response {
            status: 404,
            message: detail,
        }),
        Err(airflow_dags::DiffError::BadRequest(detail)) => Err(ApiError::BadRequest(detail)),
        Err(airflow_dags::DiffError::Unsupported) => Err(ApiError::Response {
            status: 501,
            message:
                r#"{"detail":"the native Dag version diff does not cover this stored payload"}"#
                    .to_string(),
        }),
        Err(airflow_dags::DiffError::Internal(detail)) => Err(ApiError::Internal(detail)),
    }
}

/// The diff query (`dag_versions.py:53-112`): two required version numbers and the optional bound.
struct DiffQuery {
    base: i32,
    target: i32,
    max_changes: i64,
}

impl DiffQuery {
    fn parse(query: &str) -> Result<Self, ApiError> {
        let mut base = None;
        let mut target = None;
        let mut max_changes = airflow_dags::DEFAULT_MAX_CHANGES;
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "base_version_number" => base = Some(parse_version(&key, &value)?),
                "target_version_number" => target = Some(parse_version(&key, &value)?),
                "max_changes" => {
                    max_changes = value.parse::<i64>().map_err(|_| {
                        invalid("max_changes", &value, "Input should be a valid integer")
                    })?;
                }
                key => return Err(ApiError::Unsupported(key.to_string())),
            }
        }
        Ok(Self {
            base: base.ok_or_else(|| missing("base_version_number"))?,
            target: target.ok_or_else(|| missing("target_version_number"))?,
            max_changes,
        })
    }
}

fn parse_version(key: &str, value: &str) -> Result<i32, ApiError> {
    value
        .parse::<i32>()
        .map_err(|_| invalid(key, value, "Input should be a valid integer"))
}

fn missing(key: &str) -> ApiError {
    ApiError::Invalid {
        field: key.to_string(),
        input: String::new(),
        message: "Field required".to_string(),
        kind: "missing",
    }
}

fn invalid(key: &str, value: &str, message: &str) -> ApiError {
    ApiError::Invalid {
        field: key.to_string(),
        input: value.to_string(),
        message: message.to_string(),
        kind: "int_parsing",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_diff_query_requires_both_versions() {
        assert!(DiffQuery::parse("base_version_number=1&target_version_number=2").is_ok());
        assert!(DiffQuery::parse("base_version_number=1").is_err());
        assert!(DiffQuery::parse("target_version_number=2").is_err());
    }

    #[test]
    fn the_diff_query_applies_the_endpoint_default_and_rejects_unknown_keys() {
        let params = DiffQuery::parse("base_version_number=1&target_version_number=1").unwrap();
        assert_eq!(params.max_changes, airflow_dags::DEFAULT_MAX_CHANGES);
        assert!(DiffQuery::parse("base_version_number=1&target_version_number=1&limit=1").is_err());
        assert!(DiffQuery::parse("base_version_number=x&target_version_number=1").is_err());
    }
}
