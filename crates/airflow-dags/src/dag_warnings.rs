//! `GET /api/v2/dagWarnings`.
//!
//! Source: `core_api/routes/public/dag_warning.py:46-90` (filters `dag_id`/`warning_type`,
//! pagination and the order allow-list) and `core_api/datamodels/dag_warning.py:28-44` (field
//! order and `dag_display_name` from the joined Dag). A repeated filter key keeps the last value,
//! as FastAPI's scalar query parameters do.

use std::collections::HashSet;

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{ListError, ListParams, MAX_ORDER_BY, isoformat_z};
use crate::query::{self, QueryParamError};

const ORDER_FIELDS: [&str; 4] = ["dag_id", "warning_type", "message", "timestamp"];
const WARNING_TYPES: [&str; 6] = [
    "asset conflict",
    "asset partition pending",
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
    Invalid(Vec<QueryParamError>),
}

const WARNING_TYPE_EXPECTED: &str = "'asset conflict', 'asset partition pending', 'duplicate dag id', 'non-existent pool', 'runtime varying value' or 'task group cycle'";
const WARNING_TYPE_PATTERN: &str = "^[a-z][a-z0-9_]*:[a-z0-9_.\\-]+$";
const WARNING_TYPE_MAX_LENGTH: usize = 50;

fn importer_warning_type_matches(input: &str) -> bool {
    let mut chars = input.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() {
        return false;
    }
    let mut colon = false;
    let mut suffix = 0;
    for character in chars {
        if !colon {
            if character == ':' {
                colon = true;
                continue;
            }
            if character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_' {
                continue;
            }
            return false;
        }
        if character.is_ascii_lowercase()
            || character.is_ascii_digit()
            || matches!(character, '_' | '.' | '-')
        {
            suffix += 1;
            continue;
        }
        return false;
    }
    colon && suffix > 0
}

fn warning_type_valid(input: &str) -> bool {
    WARNING_TYPES.contains(&input)
        || (input.chars().count() <= WARNING_TYPE_MAX_LENGTH
            && importer_warning_type_matches(input))
}

fn warning_type_errors(input: &str) -> Vec<QueryParamError> {
    let mut errors = vec![
        QueryParamError::new(
            "warning_type",
            input,
            format!("Input should be {WARNING_TYPE_EXPECTED}"),
            "enum",
        )
        .with_branch("str-enum[DagWarningType]")
        .with_ctx(serde_json::json!({ "expected": WARNING_TYPE_EXPECTED })),
    ];
    if input.chars().count() > WARNING_TYPE_MAX_LENGTH {
        errors.push(
            QueryParamError::new(
                "warning_type",
                input,
                format!("String should have at most {WARNING_TYPE_MAX_LENGTH} characters"),
                "string_too_long",
            )
            .with_branch("constrained-str")
            .with_ctx(serde_json::json!({ "max_length": WARNING_TYPE_MAX_LENGTH })),
        );
    } else if !importer_warning_type_matches(input) {
        errors.push(
            QueryParamError::new(
                "warning_type",
                input,
                format!("String should match pattern '{WARNING_TYPE_PATTERN}'"),
                "string_pattern_mismatch",
            )
            .with_branch("constrained-str")
            .with_ctx(serde_json::json!({ "pattern": WARNING_TYPE_PATTERN })),
        );
    }
    errors
}

impl WarningError {
    pub fn status(&self) -> u16 {
        match self {
            WarningError::List(err) => err.status(),
            WarningError::Enum(_) | WarningError::Invalid(_) => 422,
        }
    }

    pub fn body(&self) -> String {
        match self {
            WarningError::List(err) => err.body(),
            WarningError::Enum(input) => query::invalid_body(&warning_type_errors(input)),
            WarningError::Invalid(errors) => query::invalid_body(errors),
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
    let pairs = query::pairs(query);
    let last = |name: &str| query::last(&pairs, name).map(str::to_string);
    let dag_id = last("dag_id").filter(|value| !value.is_empty());
    let warning_type = last("warning_type");
    let mut errors = Vec::new();
    if let Some(kind) = &warning_type
        && !warning_type_valid(kind)
    {
        errors.extend(warning_type_errors(kind));
    }
    let mut list = ListParams::default();
    if let Some(raw) = query::last(&pairs, "limit") {
        match query::parse_non_negative("limit", raw) {
            Ok(value) => list.limit = value.min(100),
            Err(error) => errors.push(error),
        }
    }
    if let Some(raw) = query::last(&pairs, "offset") {
        match query::parse_non_negative("offset", raw) {
            Ok(value) => list.offset = value,
            Err(error) => errors.push(error),
        }
    }
    if !errors.is_empty() {
        return Err(WarningError::Invalid(errors));
    }
    let order_values: Vec<String> = pairs
        .iter()
        .filter(|(key, _)| key == "order_by")
        .map(|(_, value)| value.clone())
        .collect();
    if order_values.len() > MAX_ORDER_BY {
        return Err(WarningError::List(ListError::TooMany(order_values)));
    }
    for raw in &order_values {
        let name = raw.trim_start_matches('-');
        if !ORDER_FIELDS.contains(&name) {
            return Err(WarningError::List(ListError::Disallowed(name.to_string())));
        }
        list.order.push((name.to_string(), raw.starts_with('-')));
    }
    Ok(WarningParams {
        dag_id,
        warning_type,
        list,
    })
}

pub async fn warnings(params: &WarningParams) -> Result<DagWarningCollection, String> {
    warnings_scoped(params, None).await
}

pub async fn warnings_scoped(
    params: &WarningParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagWarningCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    list_warnings(pool, params, readable_dags)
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
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagWarningCollection, sqlx::Error> {
    let scope: Option<Vec<String>> = readable_dags.map(|ids| ids.iter().cloned().collect());
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from dag_warning
          where ($1::text is null or dag_id = $1)
            and ($2::text is null or warning_type = $2)
            and ($3::text[] is null or dag_id = any($3))",
    )
    .bind(&params.dag_id)
    .bind(&params.warning_type)
    .bind(&scope)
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
           and ($3::text[] is null or w.dag_id = any($3))
         order by {}
         limit $4 offset $5
        "#,
        order_clause(&params.list)
    )))
    .bind(&params.dag_id)
    .bind(&params.warning_type)
    .bind(&scope)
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
    fn enum_and_pagination_errors_are_all_listed() {
        let err = parse_warning_params("warning_type=nope&offset=x&limit=-1").unwrap_err();
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 4);
        assert_eq!(
            detail[0]["loc"],
            serde_json::json!(["query", "warning_type", "str-enum[DagWarningType]"])
        );
        assert_eq!(detail[0]["type"], "enum");
        assert_eq!(detail[1]["type"], "string_pattern_mismatch");
        assert_eq!(detail[2]["loc"], serde_json::json!(["query", "limit"]));
        assert_eq!(detail[3]["loc"], serde_json::json!(["query", "offset"]));
    }

    #[test]
    fn enum_filter_is_validated() {
        let err = parse_warning_params("warning_type=nope").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("Input should be 'asset conflict'"));
        assert!(parse_warning_params("warning_type=runtime varying value").is_ok());
        assert!(parse_warning_params("warning_type=asset partition pending").is_ok());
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

    #[test]
    fn importer_warning_types_follow_the_namespace_pattern() {
        assert!(parse_warning_params("warning_type=yaml%3Adeprecated_field").is_ok());
        assert!(parse_warning_params("warning_type=a%3Ab").is_ok());
        let err = parse_warning_params("warning_type=Yaml%3Ax").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("string_pattern_mismatch"));
        let long = format!("a:{}", "b".repeat(60));
        let err = parse_warning_params(&format!("warning_type={long}")).unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("string_too_long"));
    }

    #[test]
    fn unknown_keys_are_ignored_and_empty_dag_id_is_no_filter() {
        let params = parse_warning_params("dag_id=&other=x&limit=-1&limit=5").expect("valid");
        assert_eq!(params.dag_id, None);
        assert_eq!(params.list.limit, 5);
    }

    #[test]
    fn validation_precedes_disallowed_order_or_limit() {
        let err = parse_warning_params("order_by=nope&limit=-1").unwrap_err();
        assert_eq!(err.status(), 422);
    }
}
