//! `GET /api/v2/dags/{dag_id}/dagVersions` and
//! `GET /api/v2/dags/{dag_id}/dagVersions/{version_number}`.
//!
//! Source: `core_api/routes/public/dag_versions.py:53,144-200` (prefix, `SortParam` allow-list) and
//! the `DagVersionCollectionResponse` datamodel; the single route is `:144-171` and answers the
//! same `DagVersionResponse` item.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{
    ListError, ListParams, check_order, int_param, parse_params_query_lenient, validation_error,
};

const ORDER_FIELDS: [&str; 4] = ["id", "version_number", "bundle_name", "bundle_version"];

#[derive(Debug, Serialize)]
pub struct DagVersion {
    pub id: String,
    pub version_number: i32,
    pub dag_id: String,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub created_at: Option<String>,
    pub dag_display_name: String,
    pub bundle_url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DagVersionCollection {
    pub dag_versions: Vec<DagVersion>,
    pub total_entries: i64,
}

impl DagVersion {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagVersion always serialises")
    }
}

impl DagVersionCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagVersionCollection always serialises")
    }
}

const FILTER_KEYS: [&str; 3] = ["version_number", "bundle_name", "bundle_version"];

pub fn parse_version_params(query: &str) -> Result<ListParams, ListError> {
    let mut parsed = parse_params_query_lenient(query, &ORDER_FIELDS, &FILTER_KEYS)?;
    if let Some(raw) = crate::query::last(&parsed.params.filters, "version_number")
        && let Err(error) = int_param("version_number", raw, None)
    {
        parsed.validation.push(error);
    }
    if !parsed.validation.is_empty() {
        return Err(validation_error(parsed.validation));
    }
    check_order(parsed.order_error, &parsed.order_values)?;
    Ok(parsed.params)
}

/// `FilterParam` equality filters: the last value wins and an empty string is no filter.
fn filter<'a>(params: &'a ListParams, name: &str) -> Option<&'a str> {
    crate::query::last(&params.filters, name).filter(|value| !value.is_empty())
}

/// Read as validation reads it: `str::parse` would drop `+1` or `1_000` and list every version.
fn number_filter(params: &ListParams) -> Option<i64> {
    filter(params, "version_number").and_then(|raw| crate::query::parse_integer("", raw).ok())
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

/// The columns `DagVersionResponse` reads, shared by the list and the single-version query.
pub(crate) fn from_row(row: &sqlx::postgres::PgRow) -> Result<DagVersion, sqlx::Error> {
    Ok(DagVersion {
        id: row.try_get("id")?,
        version_number: row.try_get("version_number")?,
        dag_id: row.try_get("dag_id")?,
        bundle_name: row.try_get("bundle_name")?,
        bundle_version: row.try_get("bundle_version")?,
        created_at: isoformat_z(row.try_get("created_at")?),
        dag_display_name: row.try_get("dag_display_name")?,
        bundle_url: None,
    })
}

/// `~` is the match-all alias: omit the dag filter.
fn dag_filter(dag_id: &str) -> Option<&str> {
    (dag_id != "~").then_some(dag_id)
}

/// `SortParam` order: primary key last unless already chosen, with the first term's direction.
fn order_clause(params: &ListParams) -> String {
    if params.order.is_empty() {
        return "order by v.id asc".to_string();
    }
    let mut clauses: Vec<String> = params
        .order
        .iter()
        .map(|(name, descending)| format!("v.{name} {}", if *descending { "desc" } else { "asc" }))
        .collect();
    if !params.order.iter().any(|(name, _)| name == "id") {
        let descending = params.order[0].1;
        clauses.push(format!("v.id {}", if descending { "desc" } else { "asc" }));
    }
    format!("order by {}", clauses.join(", "))
}

pub async fn versions(
    pool: &PgPool,
    dag_id: &str,
    params: &ListParams,
) -> Result<DagVersionCollection, sqlx::Error> {
    versions_scoped(pool, dag_id, params, None).await
}

pub async fn versions_scoped(
    pool: &PgPool,
    dag_id: &str,
    params: &ListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagVersionCollection, sqlx::Error> {
    let filter_dag = dag_filter(dag_id);
    let scope: Option<Vec<String>> = readable_dags.map(|ids| ids.iter().cloned().collect());
    let number = number_filter(params);
    let bundle_name = filter(params, "bundle_name");
    let bundle_version = filter(params, "bundle_version");
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from dag_version v
          join dag d on d.dag_id = v.dag_id
         where ($1::text is null or v.dag_id = $1)
           and ($2::text[] is null or v.dag_id = any($2))
           and ($3::bigint is null or v.version_number = $3)
           and ($4::text is null or v.bundle_name = $4)
           and ($5::text is null or v.bundle_version = $5)",
    )
    .bind(filter_dag)
    .bind(&scope)
    .bind(number)
    .bind(bundle_name)
    .bind(bundle_version)
    .fetch_one(pool)
    .await?;

    let order = order_clause(params);

    let sql = format!(
        r#"
        select v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
               v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_version v
        join dag d on d.dag_id = v.dag_id
        where ($1::text is null or v.dag_id = $1)
          and ($2::text[] is null or v.dag_id = any($2))
          and ($3::bigint is null or v.version_number = $3)
          and ($4::text is null or v.bundle_name = $4)
          and ($5::text is null or v.bundle_version = $5)
        {order}
        limit $6 offset $7
        "#
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(filter_dag)
        .bind(&scope)
        .bind(number)
        .bind(bundle_name)
        .bind(bundle_version)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut dag_versions = Vec::with_capacity(rows.len());
    for row in &rows {
        dag_versions.push(from_row(row)?);
    }

    crate::bundle_links::fill(pool, &mut dag_versions).await?;

    Ok(DagVersionCollection {
        dag_versions,
        total_entries,
    })
}

/// One Dag version by number, or `None` (the route answers 404).
pub async fn version(
    pool: &PgPool,
    dag_id: &str,
    version_number: i32,
) -> Result<Option<DagVersion>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
               v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_version v
        join dag d on d.dag_id = v.dag_id
        where v.dag_id = $1 and v.version_number = $2
        "#,
    )
    .bind(dag_id)
    .bind(version_number)
    .fetch_optional(pool)
    .await?;

    let mut version = row.as_ref().map(from_row).transpose()?;
    crate::bundle_links::fill(pool, version.as_mut_slice()).await?;
    Ok(version)
}

pub async fn dag_versions(
    dag_id: &str,
    params: &ListParams,
) -> Result<DagVersionCollection, String> {
    dag_versions_scoped(dag_id, params, None).await
}

pub async fn dag_versions_scoped(
    dag_id: &str,
    params: &ListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagVersionCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    versions_scoped(pool, dag_id, params, readable_dags)
        .await
        .map_err(|err| err.to_string())
}

pub async fn dag_version(dag_id: &str, version_number: i32) -> Result<Option<DagVersion>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    version(pool, dag_id, version_number)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_versions_drop_the_dag_filter() {
        assert_eq!(dag_filter("canary"), Some("canary"));
        assert_eq!(dag_filter("~"), None);
    }

    #[test]
    fn order_allow_list_is_the_route_s_own() {
        assert!(parse_version_params("order_by=version_number").is_ok());
        assert!(parse_version_params("order_by=dag_id").is_err());
    }

    #[test]
    fn filters_are_validated_and_empty_values_dropped() {
        let params = parse_version_params("version_number=2&bundle_name=&nope=1").unwrap();
        assert_eq!(filter(&params, "version_number"), Some("2"));
        assert_eq!(filter(&params, "bundle_name"), None);
        assert_eq!(
            parse_version_params("version_number=x")
                .unwrap_err()
                .status(),
            422
        );
    }

    #[test]
    fn version_number_filters_on_every_accepted_form() {
        for (raw, number) in [
            ("+1", 1),
            ("1_000", 1000),
            ("99999999999999999999", i64::MAX),
        ] {
            let params = parse_version_params(&format!("version_number={raw}")).unwrap();
            assert_eq!(number_filter(&params), Some(number), "{raw}");
        }
    }

    #[test]
    fn order_appends_the_primary_key_with_the_first_direction() {
        assert_eq!(
            order_clause(&parse_version_params("").unwrap()),
            "order by v.id asc"
        );
        assert_eq!(
            order_clause(&parse_version_params("order_by=-version_number").unwrap()),
            "order by v.version_number desc, v.id desc"
        );
        assert_eq!(
            order_clause(&parse_version_params("order_by=version_number&order_by=id").unwrap()),
            "order by v.version_number asc, v.id asc"
        );
    }

    #[test]
    fn envelope_key_order() {
        let body = DagVersionCollection {
            dag_versions: vec![DagVersion {
                id: "x".into(),
                version_number: 1,
                dag_id: "d".into(),
                bundle_name: None,
                bundle_version: None,
                created_at: None,
                dag_display_name: "d".into(),
                bundle_url: None,
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"dag_versions":[{"id":"x","version_number":1,"dag_id":"d","bundle_name":null,"bundle_version":null,"created_at":null,"dag_display_name":"d","bundle_url":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn single_version_body_is_the_item_not_the_envelope() {
        let body = DagVersion {
            id: "x".into(),
            version_number: 2,
            dag_id: "d".into(),
            bundle_name: Some("b".into()),
            bundle_version: None,
            created_at: None,
            dag_display_name: "dd".into(),
            bundle_url: None,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"id":"x","version_number":2,"dag_id":"d","bundle_name":"b","bundle_version":null,"created_at":null,"dag_display_name":"dd","bundle_url":null}"#
        );
    }
}
