//! `GET /api/v2/dagSources/{dag_id}` — the DAG's source, JSON or plain text.
//!
//! Source: `core_api/routes/public/dag_sources.py:51-115` (version lookup via `DagVersion.get_version`,
//! the two 404s, the per-file authorization overlay and the text/JSON split driven by `Accept`),
//! `core_api/datamodels/dag_sources.py:31-40` (field order) and
//! `core_api/common/headers.py:26-46` (`Accept` negotiation).

use std::collections::HashSet;

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::api_error::ApiError;

#[derive(Debug, Serialize)]
pub struct DagSource {
    pub content: Option<String>,
    pub dag_id: String,
    pub version_number: Option<i32>,
    pub dag_display_name: String,
    pub language: Option<String>,
}

impl DagSource {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagSource always serialises")
    }
}

/// `Accept` handling: anything starting with `text/plain` renders the raw source; `*/*`,
/// `application/json` and its parameters render the JSON object; everything else is a 406.
pub enum Accept {
    Json,
    Text,
}

pub fn negotiate(accept: Option<&str>) -> Result<Accept, ApiError> {
    let accept = accept.unwrap_or("*/*");
    if accept.starts_with("*/*") {
        return Ok(Accept::Json);
    }
    if accept.starts_with("application/json") {
        return Ok(Accept::Json);
    }
    if accept.starts_with("text/plain") {
        return Ok(Accept::Text);
    }
    Err(ApiError::UnsupportedMedia(
        "Only application/json or text/plain is supported".to_string(),
    ))
}

/// `REDACTED_SOURCE` (`routes/public/dag_sources.py:34`).
const REDACTED_SOURCE: &str = "REDACTED - you do not have read permission on all Dags in the file";

/// `readable_dags` is `None` for the global `DAGs` read; otherwise a file that also defines a Dag
/// outside the set is redacted (`routes/public/dag_sources.py:78-99`).
pub async fn source(
    pool: &PgPool,
    dag_id: &str,
    version_number: Option<i32>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagSource, ApiError> {
    let row = sqlx::query(
        r#"
        select v.version_number, coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               case when c.source_code is not null and exists (
                        select 1 from dag o
                        where o.relative_fileloc = d.relative_fileloc
                          and o.bundle_name = d.bundle_name and not (o.dag_id = any($3)))
                    then $4 else c.source_code end as source_code,
               c.language
        from dag_version v
        join dag d on d.dag_id = v.dag_id
        left join dag_code c on c.dag_version_id = v.id
        where v.dag_id = $1 and ($2::int is null or v.version_number = $2)
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .bind(version_number)
    .bind(readable_dags.map(|ids| ids.iter().cloned().collect::<Vec<_>>()))
    .bind(REDACTED_SOURCE)
    .fetch_optional(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;

    let Some(row) = row else {
        return Err(ApiError::NotFound(format!(
            "The source code of the Dag {dag_id}, version_number {} was not found",
            version_number.map_or_else(|| "None".to_string(), |value| value.to_string())
        )));
    };
    let content: Option<String> = row
        .try_get("source_code")
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    if content.is_none() {
        return Err(ApiError::NotFound(format!(
            "Code not found. dag_id='{dag_id}' version_number='{}'",
            version_number.map_or_else(|| "None".to_string(), |value| value.to_string())
        )));
    }
    Ok(DagSource {
        content,
        dag_id: dag_id.to_string(),
        version_number: row
            .try_get("version_number")
            .map_err(|err| ApiError::Internal(err.to_string()))?,
        dag_display_name: row
            .try_get("dag_display_name")
            .map_err(|err| ApiError::Internal(err.to_string()))?,
        language: row
            .try_get("language")
            .map_err(|err| ApiError::Internal(err.to_string()))?,
    })
}

/// `GET /api/v2/dagSources/{dag_id}` for the front door.
pub async fn dag_source(
    dag_id: &str,
    version_number: Option<i32>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagSource, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    source(pool, dag_id, version_number, readable_dags).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accept_negotiation() {
        assert!(matches!(negotiate(None), Ok(Accept::Json)));
        assert!(matches!(
            negotiate(Some("application/json")),
            Ok(Accept::Json)
        ));
        assert!(matches!(negotiate(Some("text/plain")), Ok(Accept::Text)));
        assert!(matches!(negotiate(Some("*/*")), Ok(Accept::Json)));
        assert!(negotiate(Some("application/xml")).is_err());
    }
}
