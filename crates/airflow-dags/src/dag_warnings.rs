//! `GET /api/v2/dagWarnings`.
//!
//! Source: `core_api/routes/public/dag_warning.py:46-90` (filters `dag_id`/`warning_type`,
//! pagination and the order allow-list) and `core_api/datamodels/dag_warning.py:28-44` (field
//! order and `dag_display_name` from the joined Dag). A repeated filter key keeps the last value,
//! as FastAPI's scalar query parameters do.

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{ListError, ListParams, isoformat_z, parse_params_allowing, percent_decode};

const ORDER_FIELDS: [&str; 4] = ["dag_id", "warning_type", "message", "timestamp"];
const WARNING_TYPES: [&str; 5] = [
    "asset conflict",
    "duplicate dag id",
    "non-existent pool",
    "runtime varying value",
    "task group cycle",
];

#[derive(Debug, Serialize)]
pub struct DagWarning {
    pub dag_id: String,
    pub warning_type: String,
    pub message: String,
    pub timestamp: Option<String>,
    pub dag_display_name: String,
}

#[derive(Debug, Serialize)]
pub struct DagWarningCollection {
    pub dag_warnings: Vec<DagWarning>,
    pub total_entries: i64,
}

impl DagWarningCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagWarningCollection always serialises")
    }
}

#[derive(Debug)]
pub enum WarningError {
    List(ListError),
    Enum(String),
}

impl WarningError {
    pub fn status(&self) -> u16 {
        match self {
            WarningError::List(err) => err.status(),
            WarningError::Enum(_) => 422,
        }
    }

    pub fn body(&self) -> String {
        match self {
            WarningError::List(err) => err.body(),
            WarningError::Enum(input) => {
                // The route accepts the enum or a tag-like string, so pydantic reports both
                // branches (`loc` includes the union member names).
                let expected = "'asset conflict', 'duplicate dag id', 'non-existent pool', 'runtime varying value' or 'task group cycle'";
                let pattern = "^[a-z][a-z0-9_]*:[a-z0-9_.\\-]+$";
                serde_json::json!({
                    "detail": [
                        {
                            "type": "enum",
                            "loc": ["query", "warning_type", "str-enum[DagWarningType]"],
                            "msg": format!("Input should be {expected}"),
                            "input": input,
                            "ctx": {"expected": expected},
                        },
                        {
                            "type": "string_pattern_mismatch",
                            "loc": ["query", "warning_type", "constrained-str"],
                            "msg": format!("String should match pattern '{pattern}'"),
                            "input": input,
                            "ctx": {"pattern": pattern},
                        }
                    ]
                })
                .to_string()
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct WarningParams {
    pub dag_id: Option<String>,
    pub warning_type: Option<String>,
    pub list: ListParams,
}

pub fn parse_warning_params(query: &str) -> Result<WarningParams, WarningError> {
    let mut dag_id = None;
    let mut warning_type = None;
    let base: String = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let key = pair.split_once('=').map_or(*pair, |(key, _)| key);
            !matches!(percent_decode(key).as_str(), "dag_id" | "warning_type")
        })
        .collect::<Vec<_>>()
        .join("&");
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match percent_decode(key).as_str() {
            "dag_id" => dag_id = Some(percent_decode(value)),
            "warning_type" => warning_type = Some(percent_decode(value)),
            _ => {}
        }
    }
    if let Some(kind) = &warning_type
        && !WARNING_TYPES.contains(&kind.as_str())
    {
        return Err(WarningError::Enum(kind.clone()));
    }
    let list = parse_params_allowing(&base, &ORDER_FIELDS).map_err(WarningError::List)?;
    Ok(WarningParams {
        dag_id,
        warning_type,
        list,
    })
}

pub async fn warnings(params: &WarningParams) -> Result<DagWarningCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    list_warnings(pool, params)
        .await
        .map_err(|err| err.to_string())
}

fn order_clause(params: &ListParams) -> String {
    if params.order.is_empty() {
        return "w.dag_id asc".to_string();
    }
    let mut clauses: Vec<String> = params
        .order
        .iter()
        .map(|(name, descending)| format!("w.{name} {}", if *descending { "desc" } else { "asc" }))
        .collect();
    // `SortParam` appends the primary key (`dag_id`) with the first term's direction.
    if !params.order.iter().any(|(name, _)| name == "dag_id") {
        let descending = params.order[0].1;
        clauses.push(format!(
            "w.dag_id {}",
            if descending { "desc" } else { "asc" }
        ));
    }
    clauses.join(", ")
}

async fn list_warnings(
    pool: &PgPool,
    params: &WarningParams,
) -> Result<DagWarningCollection, sqlx::Error> {
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from dag_warning
          where ($1::text is null or dag_id = $1)
            and ($2::text is null or warning_type = $2)",
    )
    .bind(&params.dag_id)
    .bind(&params.warning_type)
    .fetch_one(pool)
    .await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select w.dag_id, w.warning_type, w.message, w.timestamp,
               coalesce(d.dag_display_name, w.dag_id) as dag_display_name
          from dag_warning w
          left join dag d on d.dag_id = w.dag_id
         where ($1::text is null or w.dag_id = $1)
           and ($2::text is null or w.warning_type = $2)
         order by {}
         limit $3 offset $4
        "#,
        order_clause(&params.list)
    )))
    .bind(&params.dag_id)
    .bind(&params.warning_type)
    .bind(params.list.limit)
    .bind(params.list.offset)
    .fetch_all(pool)
    .await?;
    let mut dag_warnings = Vec::with_capacity(rows.len());
    for row in &rows {
        dag_warnings.push(DagWarning {
            dag_id: row.try_get("dag_id")?,
            warning_type: row.try_get("warning_type")?,
            message: row.try_get("message")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            dag_display_name: row.try_get("dag_display_name")?,
        });
    }
    Ok(DagWarningCollection {
        dag_warnings,
        total_entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_filter_is_validated() {
        let err = parse_warning_params("warning_type=nope").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("Input should be 'asset conflict'"));
        assert!(parse_warning_params("warning_type=runtime varying value").is_ok());
    }

    #[test]
    fn a_repeated_scalar_filter_keeps_the_last_value() {
        let params =
            parse_warning_params("dag_id=first&dag_id=second&warning_type=non-existent pool")
                .expect("valid");
        assert_eq!(params.dag_id.as_deref(), Some("second"));
        assert_eq!(params.warning_type.as_deref(), Some("non-existent pool"));
    }

    #[test]
    fn default_order_is_the_primary_key() {
        let params = parse_warning_params("dag_id=canary").expect("valid");
        assert_eq!(params.list.order, Vec::<(String, bool)>::new());
        assert_eq!(order_clause(&params.list), "w.dag_id asc");
    }
}
