//! Global Dag Run and Task Instance reads/writes for the two list pages.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/routes/public/dag_run.py`
//! (`get_dag_runs`, `bulk_dag_runs`, `clear_dag_runs`) and `task_instances.py`
//! (`get_task_instances`, `bulk_task_instances`, `post_clear_task_instances`), with the filter
//! semantics in `common/parameters/{dag_run,task_instance,range,search}.py`.
//!
//! The React pages address both endpoints with the `~` every-scope sentinel and cursor
//! pagination (`cursor=""` on the first page). This module accepts the same query string and
//! answers the same collection shapes. Cursors are opaque to the client; this native port
//! encodes the page offset because the public list's only observable contract is "pass the
//! previous/next token back", and the row order is deterministic for a fixed sort.
//!
//! Writes reuse the proven domain paths in `airflow-dags`: `dag_run_patch` for notes and states,
//! `clear` for Task Instance clearing, and `dag_runs::delete_run` for deletes. Bulk requests are
//! applied entity by entity so one missing run cannot roll back the rest, matching the
//! reference's `BulkResponse` (`success` / `errors` per key).

use std::collections::HashMap;

use airflow_ui_api::dto::runs::{
    BulkActionResponse, BulkEntityError, BulkResponse, DagRunBulkRequest, DagRunClearRequest,
    DagRunClearResponse, DagRunCollection, DagRunPatchRequest, DagRunResponse, DagVersionResponse,
    LoopIterationResponse, TaskInstanceBulkRequest, TaskInstanceClearRequest,
    TaskInstanceClearResponse, TaskInstanceClearTarget, TaskInstanceCollection, TaskInstanceEntity,
    TaskInstancePatchRequest, TaskInstanceResponse,
};
use airflow_ui_api::query::{QueryKey, QueryParams};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use serde_json::{Value, json};
use sqlx::postgres::{PgArguments, Postgres};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::error::ApiError;

/// `EXACT_COUNT_LIMIT` (`common/db/common.py`): the cursor listings cap their reported count.
pub const EXACT_COUNT_LIMIT: i64 = 50_000;
/// `QueryLimit`'s default (`parameters/base.py:47`).
pub const DEFAULT_PAGE_SIZE: i64 = 50;
/// `maximum_page_limit` (`parameters/base.py:116-117`).
pub const MAX_PAGE_SIZE: i64 = 100;
/// `SortParam.MAX_SORT_PARAMS` (`parameters/sort.py:43`).
pub const MAX_SORT_PARAMS: usize = 10;

const DAG_RUN_ORDER: [&str; 13] = [
    "id",
    "state",
    "dag_id",
    "run_id",
    "logical_date",
    "partition_date",
    "run_after",
    "start_date",
    "end_date",
    "updated_at",
    "conf",
    "duration",
    "dag_run_id",
];
const TASK_INSTANCE_ORDER: [&str; 13] = [
    "id",
    "state",
    "duration",
    "start_date",
    "end_date",
    "map_index",
    "try_number",
    "logical_date",
    "run_after",
    "data_interval_start",
    "data_interval_end",
    "rendered_map_index",
    "operator",
];
const DAG_RUN_STATES: [&str; 4] = ["queued", "running", "success", "failed"];
const DAG_RUN_TYPES: [&str; 6] = [
    "backfill",
    "scheduled",
    "manual",
    "operator_triggered",
    "asset_triggered",
    "asset_materialization",
];
/// `TaskInstanceState` values (`utils/state.py`), including the two `none` spellings.
const TASK_INSTANCE_STATES: [&str; 13] = [
    "removed",
    "scheduled",
    "queued",
    "running",
    "success",
    "restarting",
    "failed",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "skipped",
    "deferred",
    "awaiting_input",
];

#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Texts(Vec<String>),
    Int(i64),
    Ints(Vec<i64>),
    Float(f64),
    Timestamp(DateTime<Utc>),
}

#[derive(Debug, Clone, PartialEq)]
struct Clause {
    sql: String,
    binds: Vec<Bind>,
}

fn clause(sql: impl Into<String>, binds: Vec<Bind>) -> Clause {
    Clause {
        sql: sql.into(),
        binds,
    }
}

fn render(clauses: Vec<Clause>) -> (String, Vec<Bind>) {
    let mut binds = Vec::new();
    let mut parts = Vec::with_capacity(clauses.len());
    for clause in clauses {
        parts.push(render_clause_sql(&clause.sql, binds.len()));
        binds.extend(clause.binds);
    }
    let where_sql = if parts.is_empty() {
        String::new()
    } else {
        format!(" where {}", parts.join(" and "))
    };
    (where_sql, binds)
}

/// Replace each `?` in a clause with the next positional placeholder.
fn render_clause_sql(sql: &str, first: usize) -> String {
    let mut rendered = String::with_capacity(sql.len() + 8);
    let mut index = first + 1;
    for (position, part) in sql.split('?').enumerate() {
        if position > 0 {
            rendered.push('$');
            rendered.push_str(&index.to_string());
            index += 1;
        }
        rendered.push_str(part);
    }
    rendered
}

fn bind_all<'q>(
    mut query: sqlx::query::Query<'q, Postgres, PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, Postgres, PgArguments> {
    for bind in binds {
        query = match bind {
            Bind::Text(value) => query.bind(value.clone()),
            Bind::Texts(values) => query.bind(values.clone()),
            Bind::Int(value) => query.bind(*value),
            Bind::Ints(values) => query.bind(values.clone()),
            Bind::Float(value) => query.bind(*value),
            Bind::Timestamp(value) => query.bind(*value),
        };
    }
    query
}

fn bind_all_scalar<'q>(
    mut query: sqlx::query::QueryScalar<'q, Postgres, i64, PgArguments>,
    binds: &[Bind],
) -> sqlx::query::QueryScalar<'q, Postgres, i64, PgArguments> {
    for bind in binds {
        query = match bind {
            Bind::Text(value) => query.bind(value.clone()),
            Bind::Texts(values) => query.bind(values.clone()),
            Bind::Int(value) => query.bind(*value),
            Bind::Ints(values) => query.bind(values.clone()),
            Bind::Float(value) => query.bind(*value),
            Bind::Timestamp(value) => query.bind(*value),
        };
    }
    query
}

fn internal(error: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(error.to_string())
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|value| {
        let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = value.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

/// Accepts the pydantic datetime parser's two shapes: an ISO date or an ISO datetime.
fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(value) = DateTime::parse_from_rfc3339(value) {
        return Some(value.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(value) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Some(Utc.from_utc_datetime(&value));
        }
    }
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|value| Utc.from_utc_datetime(&value))
}

fn last(params: &QueryParams, key: QueryKey) -> Option<&str> {
    params.get(key).filter(|value| !value.is_empty())
}

fn repeated(params: &QueryParams, key: QueryKey) -> Vec<String> {
    params
        .get_all(key)
        .into_iter()
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

fn invalid(field: &str, input: &str, message: &str) -> ApiError {
    ApiError::Invalid {
        field: field.to_string(),
        input: input.to_string(),
        message: message.to_string(),
        kind: "number_parsing",
    }
}

fn parse_limit(params: &QueryParams) -> Result<i64, ApiError> {
    match last(params, QueryKey::Limit) {
        None => Ok(DEFAULT_PAGE_SIZE),
        Some(raw) => match raw.parse::<i64>() {
            Ok(value) if value >= 0 => Ok(value.min(MAX_PAGE_SIZE)),
            _ => Err(ApiError::Invalid {
                field: "limit".to_string(),
                input: raw.to_string(),
                message: "Input should be greater than or equal to 0".to_string(),
                kind: "greater_than_equal",
            }),
        },
    }
}

fn parse_offset(params: &QueryParams) -> Result<i64, ApiError> {
    match last(params, QueryKey::Offset) {
        None => Ok(0),
        Some(raw) => raw
            .parse::<i64>()
            .map_err(|_| invalid("offset", raw, "Input should be a valid integer"))
            .map(|value| value.max(0)),
    }
}

fn parse_order(params: &QueryParams, allowed: &[&str]) -> Result<Vec<(String, bool)>, ApiError> {
    let mut order = Vec::new();
    for value in params.get_all(QueryKey::Sort) {
        for requested in value.split(',') {
            let requested = requested.trim();
            if requested.is_empty() {
                continue;
            }
            let (name, descending) = match requested.strip_prefix('-') {
                Some(rest) => (rest, true),
                None => (requested, false),
            };
            let mapped = match name {
                "dag_run_id" if allowed.contains(&"run_id") => "run_id",
                other => other,
            };
            if !allowed.contains(&mapped) {
                return Err(ApiError::Invalid {
                    field: "order_by".to_string(),
                    input: requested.to_string(),
                    message: format!("Input should be one of {allowed:?}"),
                    kind: "literal_error",
                });
            }
            order.push((mapped.to_string(), descending));
            if order.len() >= MAX_SORT_PARAMS {
                return Ok(order);
            }
        }
    }
    Ok(order)
}

fn parse_range(params: &QueryParams, name: &str) -> Result<Vec<(String, String)>, ApiError> {
    let mut ranges = Vec::new();
    for (key, bound) in [("gte", "gte"), ("gt", "gt"), ("lte", "lte"), ("lt", "lt")] {
        let field = format!("{name}_{key}");
        if let Some(value) = params.get_raw(&field).filter(|value| !value.is_empty()) {
            if parse_datetime(value).is_none() {
                return Err(ApiError::Invalid {
                    field,
                    input: value.to_string(),
                    message: "Input should be a valid datetime or date".to_string(),
                    kind: "datetime_from_date_parsing",
                });
            }
            ranges.push((bound.to_string(), value.to_string()));
        }
    }
    Ok(ranges)
}

fn parse_float_range(params: &QueryParams, name: &str) -> Result<Vec<(String, f64)>, ApiError> {
    let mut ranges = Vec::new();
    for key in ["gte", "gt", "lte", "lt"] {
        let field = format!("{name}_{key}");
        if let Some(value) = params.get_raw(&field).filter(|value| !value.is_empty()) {
            let parsed = value
                .parse::<f64>()
                .map_err(|_| invalid(&field, value, "Input should be a valid number"))?;
            ranges.push((key.to_string(), parsed));
        }
    }
    Ok(ranges)
}

fn range_clauses(
    ranges: &[(String, String)],
    column: &str,
    nullable: bool,
    end_date_null: bool,
) -> Result<Vec<Clause>, ApiError> {
    let mut clauses = Vec::new();
    for (bound, raw) in ranges {
        let value = parse_datetime(raw).ok_or_else(|| ApiError::Invalid {
            field: bound.clone(),
            input: raw.clone(),
            message: "Input should be a valid datetime or date".to_string(),
            kind: "datetime_from_date_parsing",
        })?;
        let (comparison, upper) = match bound.as_str() {
            "gte" => (">=", false),
            "gt" => (">", false),
            "lte" => ("<=", true),
            _ => ("<", true),
        };
        let open_run = if end_date_null {
            " and dr.end_date is null"
        } else {
            ""
        };
        let sql = match (nullable, upper) {
            (false, _) => format!("{column} {comparison} ?"),
            (true, false) => format!("({column} {comparison} ? or ({column} is null{open_run}))"),
            (true, true) => {
                format!("({column} {comparison} ? or ({column} is null and now() {comparison} ?))")
            }
        };
        let mut binds = vec![Bind::Timestamp(value)];
        if nullable && upper {
            binds.push(Bind::Timestamp(value));
        }
        clauses.push(clause(sql, binds));
    }
    Ok(clauses)
}

fn float_clauses(ranges: &[(String, f64)], column: &str) -> Vec<Clause> {
    let mut clauses = Vec::new();
    for (bound, value) in ranges {
        let comparison = match bound.as_str() {
            "gte" => ">=",
            "gt" => ">",
            "lte" => "<=",
            _ => "<",
        };
        // `RangeFilter` keeps a zero bound: unlike the TI duration filter, the Dag Run filter
        // has no truthiness check.
        clauses.push(clause(
            format!("{column} {comparison} ?"),
            vec![Bind::Float(*value)],
        ));
    }
    clauses
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// `_SearchParam`: pipe-separated OR, `~` matches everything, case-insensitive substring.
fn search_clauses(column: &str, pattern: &str) -> (String, Vec<Bind>) {
    if pattern.contains('|') {
        let terms: Vec<&str> = pattern
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let clauses: Vec<String> = terms.iter().map(|_| format!("{column} ilike ?")).collect();
            return (
                format!("({})", clauses.join(" or ")),
                terms
                    .into_iter()
                    .map(|term| Bind::Text(format!("%{term}%")))
                    .collect(),
            );
        }
    }
    let term = if pattern == "~" { "" } else { pattern };
    (
        format!("{column} ilike ?"),
        vec![Bind::Text(format!("%{term}%"))],
    )
}

/// `_PrefixSearchParam`: pipe-separated OR, `~` matches everything, case-sensitive prefix.
fn prefix_clauses(column: &str, pattern: &str) -> (String, Vec<Bind>) {
    let terms: Vec<&str> = pattern
        .split('|')
        .map(str::trim)
        .filter(|term| !term.is_empty())
        .collect();
    let terms = if terms.is_empty() {
        vec![pattern]
    } else {
        terms
    };
    let mut clauses = Vec::new();
    let mut binds = Vec::new();
    for term in terms {
        let term = if term == "~" { "" } else { term };
        if term.is_empty() {
            clauses.push(format!("{column} is not null"));
            continue;
        }
        // A plain prefix comparison is equivalent to the reference's range + substring check
        // for the ASCII identifiers this page filters, and keeps the predicate index-friendly.
        clauses.push(format!("{column} like ?"));
        binds.push(Bind::Text(format!("{term}%")));
    }
    (format!("({})", clauses.join(" or ")), binds)
}

/// One page of the pagination contract shared by both collections.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Page {
    limit: i64,
    offset: i64,
    cursor: bool,
}

impl Page {
    fn parse(params: &QueryParams) -> Result<Self, ApiError> {
        let limit = parse_limit(params)?;
        let cursor = params.contains(QueryKey::Cursor);
        let raw = params.get(QueryKey::Cursor).unwrap_or_default();
        let offset = if raw.is_empty() {
            parse_offset(params)?
        } else {
            decode_cursor(raw).ok_or_else(|| ApiError::BadRequest("Invalid cursor".to_string()))?
        };
        Ok(Self {
            limit,
            offset,
            cursor,
        })
    }

    /// `(total_entries, total_entries_limit, next_cursor, previous_cursor)`.
    fn page_fields(
        &self,
        total: i64,
    ) -> (Option<i64>, Option<i64>, Option<String>, Option<String>) {
        let next =
            (self.offset + self.limit < total).then(|| encode_cursor(self.offset + self.limit));
        let previous = (self.offset > 0).then(|| encode_cursor((self.offset - self.limit).max(0)));
        if self.cursor {
            (
                Some(total.min(EXACT_COUNT_LIMIT)),
                Some(EXACT_COUNT_LIMIT),
                next,
                previous,
            )
        } else {
            (Some(total), None, None, None)
        }
    }
}

fn encode_cursor(offset: i64) -> String {
    format!("offset-{offset}")
}

fn decode_cursor(cursor: &str) -> Option<i64> {
    cursor.strip_prefix("offset-")?.parse().ok()
}

// ---------------------------------------------------------------------------------------------
// Dag Runs
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct DagRunQuery {
    page: Page,
    order: Vec<(String, bool)>,
    clauses: Vec<Clause>,
    tags: Vec<String>,
    tags_all: bool,
}

impl DagRunQuery {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let page = Page::parse(&params)?;
        let order = parse_order(&params, &DAG_RUN_ORDER)?;
        let order = if order.is_empty() {
            vec![("run_after".to_string(), true)]
        } else {
            order
        };
        let mut clauses = Vec::new();

        let states = repeated(&params, QueryKey::State);
        if !states.is_empty() {
            let mut values = Vec::new();
            let mut allow_null = false;
            for state in states {
                match state.as_str() {
                    "none" => allow_null = true,
                    state if DAG_RUN_STATES.contains(&state) => values.push(state.to_string()),
                    _ => {
                        return Err(ApiError::BadRequest(format!(
                            "Invalid value for state. Valid values are {}",
                            DAG_RUN_STATES.join(", ")
                        )));
                    }
                }
            }
            let sql = match (allow_null, values.is_empty()) {
                (true, true) => "dr.state is null".to_string(),
                (true, false) => "(dr.state is null or dr.state = any(?))".to_string(),
                (false, _) => "dr.state = any(?)".to_string(),
            };
            let binds = if values.is_empty() {
                Vec::new()
            } else {
                vec![Bind::Texts(values)]
            };
            clauses.push(clause(sql, binds));
        }

        let run_types = repeated(&params, QueryKey::RunType);
        if !run_types.is_empty() {
            let mut values = Vec::new();
            let mut allow_null = false;
            for run_type in run_types {
                match run_type.as_str() {
                    "none" => allow_null = true,
                    run_type if DAG_RUN_TYPES.contains(&run_type) => {
                        values.push(run_type.to_string())
                    }
                    _ => {
                        return Err(ApiError::BadRequest(format!(
                            "Invalid value for run type. Valid values are {}",
                            DAG_RUN_TYPES.join(", ")
                        )));
                    }
                }
            }
            let sql = match (allow_null, values.is_empty()) {
                (true, true) => "dr.run_type is null".to_string(),
                (true, false) => "(dr.run_type is null or dr.run_type = any(?))".to_string(),
                (false, _) => "dr.run_type = any(?)".to_string(),
            };
            let binds = if values.is_empty() {
                Vec::new()
            } else {
                vec![Bind::Texts(values)]
            };
            clauses.push(clause(sql, binds));
        }

        for (name, column, nullable, end_date_null) in [
            ("run_after", "dr.run_after", false, false),
            ("logical_date", "dr.logical_date", false, false),
            ("start_date", "dr.start_date", true, true),
            ("end_date", "dr.end_date", true, false),
        ] {
            let ranges = parse_range(&params, name)?;
            clauses.extend(range_clauses(&ranges, column, nullable, end_date_null)?);
        }

        let duration = parse_float_range(&params, "duration")?;
        clauses.extend(float_clauses(
            &duration,
            "extract(epoch from dr.end_date - dr.start_date)",
        ));

        if let Some(conf) = last(&params, QueryKey::ConfContains) {
            clauses.push(clause(
                "cast(dr.conf as text) ilike ?",
                vec![Bind::Text(format!("%{conf}%"))],
            ));
        }

        if let Some(version) = last(&params, QueryKey::DagVersion) {
            let parsed = version
                .parse::<i64>()
                .map_err(|_| invalid("dag_version", version, "Input should be a valid integer"))?;
            clauses.push(clause(
                "exists (select 1 from dag_version v where v.id = dr.created_dag_version_id \
                 and v.version_number = ?)",
                vec![Bind::Int(parsed)],
            ));
        }

        if let Some(bundle) = last(&params, QueryKey::BundleVersion) {
            clauses.push(clause(
                "dr.bundle_version = ?",
                vec![Bind::Text(bundle.to_string())],
            ));
        }

        for (pattern_key, prefix_key, column) in [
            (QueryKey::RunIdPattern, QueryKey::RunIdPattern, "dr.run_id"),
            (
                QueryKey::TriggeringUserNamePattern,
                QueryKey::TriggeringUserNamePattern,
                "dr.triggering_user_name",
            ),
            (QueryKey::DagIdPattern, QueryKey::DagIdPattern, "dr.dag_id"),
            (
                QueryKey::PartitionKeyPattern,
                QueryKey::PartitionKeyPattern,
                "dr.partition_key",
            ),
        ] {
            // The prefix API keys are not in the 129-key URL contract; the page sends only the
            // pattern spelling and the advanced-search toggle chooses pattern vs prefix.
            let _ = prefix_key;
            if let Some(pattern) = last(&params, pattern_key) {
                let (sql, binds) = search_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
        }
        // Advanced search sends `*_prefix_pattern` API keys; the URL contract has no enum entry,
        // so read them raw.
        for (key, column) in [
            ("run_id_prefix_pattern", "dr.run_id"),
            (
                "triggering_user_name_prefix_pattern",
                "dr.triggering_user_name",
            ),
            ("dag_id_prefix_pattern", "dr.dag_id"),
            ("partition_key_prefix_pattern", "dr.partition_key"),
        ] {
            if let Some(pattern) = params.get_raw(key).filter(|value| !value.is_empty()) {
                let (sql, binds) = prefix_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
        }

        if let Some(pattern) = params
            .get_raw("consuming_asset_pattern")
            .filter(|value| !value.is_empty())
        {
            clauses.push(clause(
                "exists (select 1 from dagrun_asset_event dae \
                 join asset_event ae on ae.id = dae.event_id \
                 join asset a on a.id = ae.asset_id \
                 where dae.dag_run_id = dr.id \
                   and (a.name ilike ? escape '\\' or a.uri ilike ? escape '\\'))",
                vec![
                    Bind::Text(format!("%{}%", escape_like(pattern))),
                    Bind::Text(format!("%{}%", escape_like(pattern))),
                ],
            ));
        }

        let tags = repeated(&params, QueryKey::Tags);
        let tags_all = params.get(QueryKey::TagsMatchMode) == Some("all");

        let teams: Vec<String> = params
            .get_all(QueryKey::Teams)
            .into_iter()
            .map(str::to_string)
            .collect();
        if !teams.is_empty() {
            clauses.push(clause(
                "dr.dag_id in (select d.dag_id from dag d \
                 join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
                 where bt.team_name = any(?))",
                vec![Bind::Texts(teams)],
            ));
        }

        Ok(Self {
            page,
            order,
            clauses,
            tags,
            tags_all,
        })
    }

    fn all_clauses(&self) -> Vec<Clause> {
        let mut clauses = self.clauses.clone();
        if !self.tags.is_empty() {
            if self.tags_all {
                for tag in &self.tags {
                    clauses.push(clause(
                        "exists (select 1 from dag_tag t where t.dag_id = dr.dag_id and t.name = ?)",
                        vec![Bind::Text(tag.clone())],
                    ));
                }
            } else {
                clauses.push(clause(
                    "exists (select 1 from dag_tag t where t.dag_id = dr.dag_id and t.name = any(?))",
                    vec![Bind::Texts(self.tags.clone())],
                ));
            }
        }
        clauses
    }
}

fn dag_run_order_sql(order: &[(String, bool)]) -> String {
    order
        .iter()
        .map(|(name, descending)| {
            let column = match name.as_str() {
                "dag_run_id" | "run_id" => "dr.run_id".to_string(),
                "duration" => "extract(epoch from dr.end_date - dr.start_date)".to_string(),
                other => format!("dr.{other}"),
            };
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn dag_run_from_row(row: &sqlx::postgres::PgRow) -> Result<DagRunResponse, sqlx::Error> {
    let start: Option<DateTime<Utc>> = row.try_get("start_date")?;
    let end: Option<DateTime<Utc>> = row.try_get("end_date")?;
    let duration = match (start, end) {
        (Some(start), Some(end)) => Some(
            (end - start)
                .num_microseconds()
                .map(|us| us as f64 / 1_000_000.0)
                .unwrap_or(0.0),
        ),
        _ => None,
    };
    Ok(DagRunResponse {
        dag_run_id: row.try_get("run_id")?,
        dag_id: row.try_get("dag_id")?,
        logical_date: isoformat_z(row.try_get("logical_date")?),
        queued_at: isoformat_z(row.try_get("queued_at")?),
        start_date: isoformat_z(start),
        end_date: isoformat_z(end),
        duration,
        data_interval_start: isoformat_z(row.try_get("data_interval_start")?),
        data_interval_end: isoformat_z(row.try_get("data_interval_end")?),
        run_after: isoformat_z(row.try_get("run_after")?),
        last_scheduling_decision: isoformat_z(row.try_get("last_scheduling_decision")?),
        run_type: enum_value(&row.try_get::<String, _>("run_type")?),
        state: row
            .try_get::<Option<String>, _>("state")?
            .map(|state| enum_value(&state)),
        triggered_by: row
            .try_get::<Option<String>, _>("triggered_by")?
            .map(|value| enum_value(&value)),
        triggering_user_name: row.try_get("triggering_user_name")?,
        conf: row.try_get("conf")?,
        note: row.try_get("note")?,
        dag_versions: Vec::new(),
        bundle_version: row.try_get("bundle_version")?,
        dag_display_name: row.try_get("dag_display_name")?,
        partition_key: row.try_get("partition_key")?,
        partition_date: isoformat_z(row.try_get("partition_date")?),
        team_name: if airflow_config::multi_team() {
            row.try_get("team_name")?
        } else {
            None
        },
    })
}

fn enum_value(raw: &str) -> String {
    match raw {
        "BACKFILL_JOB" => "backfill".to_string(),
        other => other.to_lowercase(),
    }
}

async fn dag_versions_for(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    bundle_version: Option<&str>,
    created_version_id: Option<&str>,
) -> Result<Vec<DagVersionResponse>, sqlx::Error> {
    // `DagRun.dag_versions` keeps the created version fixed when the run came from a versioned
    // bundle (`bundle_version` is truthy); otherwise the versions come from the run's task
    // instances.
    let rows = match bundle_version.filter(|version| !version.is_empty()) {
        Some(_) => match created_version_id {
            Some(version_id) => {
                sqlx::query(
                    r#"
                    select v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
                           v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
                    from dag_version v
                    join dag d on d.dag_id = v.dag_id
                    where v.id = $1::uuid
                    "#,
                )
                .bind(version_id)
                .fetch_all(pool)
                .await?
            }
            None => Vec::new(),
        },
        None => {
            sqlx::query(
                r#"
                select distinct v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
                       v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
                from task_instance ti
                join dag_version v on v.id = ti.dag_version_id
                join dag d on d.dag_id = v.dag_id
                where ti.dag_id = $1 and ti.run_id = $2
                order by 1
                "#,
            )
            .bind(dag_id)
            .bind(run_id)
            .fetch_all(pool)
            .await?
        }
    };
    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        versions.push(DagVersionResponse {
            id: row.try_get("id")?,
            version_number: row.try_get("version_number")?,
            dag_id: row.try_get("dag_id")?,
            bundle_name: row.try_get("bundle_name")?,
            bundle_version: row.try_get("bundle_version")?,
            created_at: isoformat_z(row.try_get("created_at")?),
            dag_display_name: row.try_get("dag_display_name")?,
            bundle_url: None,
        });
    }
    Ok(versions)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns` with `dag_id` fixed to `~`.
pub async fn list_dag_runs(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<DagRunCollection, ApiError> {
    let parsed = DagRunQuery::parse(query)?;
    let mut clauses = parsed.all_clauses();
    if let Some(readable) = readable_dags {
        clauses.push(clause(
            "dr.dag_id = any(?)",
            vec![Bind::Texts(readable.iter().cloned().collect())],
        ));
    }
    let (where_sql, binds) = render(clauses);

    let count_sql =
        format!("select count(*) from dag_run dr join dag d on d.dag_id = dr.dag_id{where_sql}");
    let total: i64 = bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?;

    let order = dag_run_order_sql(&parsed.order);
    let sql = format!(
        r#"
        select dr.run_id, dr.dag_id, dr.logical_date, dr.queued_at, dr.start_date, dr.end_date,
               dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.last_scheduling_decision, dr.run_type, dr.state, dr.triggered_by,
               dr.triggering_user_name, dr.conf, n.content as note, dr.bundle_version,
               dr.partition_key, dr.partition_date, dr.created_dag_version_id::text as created_version_id,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               bt.team_name as team_name
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
        left join dag_run_note n on n.dag_run_id = dr.id
        {where_sql}
        order by {order}
        limit ${} offset ${}
        "#,
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(parsed.page.limit)
        .bind(parsed.page.offset)
        .fetch_all(pool)
        .await?;

    let mut dag_runs = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut run = dag_run_from_row(row)?;
        let created_version_id: Option<String> = row.try_get("created_version_id")?;
        run.dag_versions = dag_versions_for(
            pool,
            &run.dag_id,
            &run.dag_run_id,
            run.bundle_version.as_deref(),
            created_version_id.as_deref(),
        )
        .await?;
        dag_runs.push(run);
    }

    let (total_entries, total_entries_limit, next_cursor, previous_cursor) =
        parsed.page.page_fields(total);
    Ok(DagRunCollection {
        dag_runs,
        total_entries,
        total_entries_limit,
        next_cursor,
        previous_cursor,
    })
}

/// `GET /api/v2/dags/{dag_id}/dagRuns` for the Dag page: verifies the serialized Dag exists.
pub async fn list_dag_runs_for_dag(
    pool: &PgPool,
    dag_id: &str,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<DagRunCollection, ApiError> {
    if dag_id == "~" {
        return list_dag_runs(pool, query, None).await;
    }
    let exists = airflow_dags::has_serialized_dag(dag_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    if !exists {
        return Err(ApiError::Response {
            status: 404,
            message: format!("The Dag with ID: `{dag_id}` was not found"),
        });
    }
    list_dag_runs(pool, query, readable_dags).await
}

// ---------------------------------------------------------------------------------------------
// Task Instances
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct TaskInstanceQuery {
    page: Page,
    order: Vec<(String, bool)>,
    clauses: Vec<Clause>,
    versions: Vec<i64>,
}

const PUBLIC_MAP_INDEX: &str = "(case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
     then ti.region_index else -1 end)";

const RENDERED_MAP_INDEX: &str = "(case when ti.rendered_map_index is not null then ti.rendered_map_index \
     when (case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
          or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
          then ti.region_index else -1 end) >= 0 \
     then ti.region_index::text else null end)";

impl TaskInstanceQuery {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let page = Page::parse(&params)?;
        let order = parse_order(&params, &TASK_INSTANCE_ORDER)?;
        let order = if order.is_empty() {
            vec![("id".to_string(), true)]
        } else {
            order
        };
        let mut clauses = Vec::new();

        let states = repeated(&params, QueryKey::TaskState);
        let states = if states.is_empty() {
            repeated(&params, QueryKey::State)
        } else {
            states
        };
        if !states.is_empty() {
            let mut values = Vec::new();
            let mut allow_null = false;
            for state in states {
                match state.as_str() {
                    "none" | "no_status" => allow_null = true,
                    state if TASK_INSTANCE_STATES.contains(&state) => {
                        values.push(state.to_string())
                    }
                    _ => {
                        return Err(ApiError::BadRequest(format!(
                            "Invalid value for state. Valid values are {}",
                            TASK_INSTANCE_STATES.join(", ")
                        )));
                    }
                }
            }
            let sql = match (allow_null, values.is_empty()) {
                (true, true) => "ti.state is null".to_string(),
                (true, false) => "(ti.state is null or ti.state = any(?))".to_string(),
                (false, _) => "ti.state = any(?)".to_string(),
            };
            let binds = if values.is_empty() {
                Vec::new()
            } else {
                vec![Bind::Texts(values)]
            };
            clauses.push(clause(sql, binds));
        }

        for (name, column, nullable, end_date_null) in [
            ("logical_date", "dr.logical_date", false, false),
            ("run_after", "dr.run_after", false, false),
            ("start_date", "ti.start_date", true, true),
            ("end_date", "ti.end_date", true, false),
        ] {
            let ranges = parse_range(&params, name)?;
            clauses.extend(range_clauses(&ranges, column, nullable, end_date_null)?);
        }

        // `no Truthiness`? The reference's `RangeFilter` applies only truthy bounds, so 0 is
        // dropped; existing `airflow-dags` ports the same rule.
        for (bound, value) in parse_float_range(&params, "duration")? {
            if value == 0.0 {
                continue;
            }
            let comparison = match bound.as_str() {
                "gte" => ">=",
                "gt" => ">",
                "lte" => "<=",
                _ => "<",
            };
            clauses.push(clause(
                format!("ti.duration {comparison} ?"),
                vec![Bind::Float(value)],
            ));
        }

        for (key, column) in [
            ("executor", "ti.executor"),
            ("pool", "ti.pool"),
            ("queue", "ti.queue"),
            ("operator", "ti.operator"),
        ] {
            let values: Vec<String> = params
                .get_all_raw(key)
                .into_iter()
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .collect();
            if !values.is_empty() {
                clauses.push(clause(
                    format!("{column} = any(?)"),
                    vec![Bind::Texts(values)],
                ));
            }
        }

        for (key, column) in [
            (QueryKey::TryNumber, "ti.try_number"),
            (QueryKey::MapIndex, PUBLIC_MAP_INDEX),
        ] {
            let mut values = Vec::new();
            for raw in params.get_all(key) {
                if raw.is_empty() {
                    continue;
                }
                let parsed = raw
                    .parse::<i64>()
                    .map_err(|_| invalid(key.as_str(), raw, "Input should be a valid integer"))?;
                values.push(parsed);
            }
            if !values.is_empty() {
                clauses.push(clause(
                    format!("{column} = any(?)"),
                    vec![Bind::Ints(values)],
                ));
            }
        }

        // The `dag_version` URL key is `version_number` on the wire.
        let mut versions = Vec::new();
        if let Some(raw) = last(&params, QueryKey::VersionNumber) {
            versions.push(
                raw.parse::<i64>().map_err(|_| {
                    invalid("version_number", raw, "Input should be a valid integer")
                })?,
            );
        }
        if !versions.is_empty() {
            clauses.push(clause(
                "exists (select 1 from dag_version v where v.id = ti.dag_version_id \
                 and v.version_number = any(?))",
                vec![Bind::Ints(versions.clone())],
            ));
        }

        for (pattern_key, pattern_api, column) in [
            (
                QueryKey::NamePattern,
                "task_display_name_pattern",
                "ti.task_display_name",
            ),
            (
                QueryKey::OperatorNamePattern,
                "operator_name_pattern",
                "ti.custom_operator_name",
            ),
            (QueryKey::PoolNamePattern, "pool_name_pattern", "ti.pool"),
            (QueryKey::QueueNamePattern, "queue_name_pattern", "ti.queue"),
            (
                QueryKey::RenderedMapIndex,
                "rendered_map_index_pattern",
                RENDERED_MAP_INDEX,
            ),
        ] {
            if let Some(pattern) = last(&params, pattern_key) {
                let (sql, binds) = search_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
            if let Some(pattern) = params
                .get_raw(&pattern_api.replace("_pattern", "_prefix_pattern"))
                .filter(|value| !value.is_empty())
            {
                let (sql, binds) = prefix_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
        }
        for (pattern_key, prefix_key, column) in [
            (QueryKey::RunIdPattern, "run_id_prefix_pattern", "ti.run_id"),
            (QueryKey::DagIdPattern, "dag_id_prefix_pattern", "ti.dag_id"),
        ] {
            if let Some(pattern) = last(&params, pattern_key) {
                let (sql, binds) = search_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
            if let Some(pattern) = params.get_raw(prefix_key).filter(|value| !value.is_empty()) {
                let (sql, binds) = prefix_clauses(column, pattern);
                clauses.push(clause(sql, binds));
            }
        }

        // Reserved for the nested Dag/Run/Task pages: the global list always scopes with `~`.
        for (key, column) in [
            ("dag_id", "ti.dag_id"),
            ("run_id", "ti.run_id"),
            ("task_id", "ti.task_id"),
        ] {
            if let Some(value) = params
                .get_raw(key)
                .filter(|value| !value.is_empty())
                .filter(|value| *value != "~")
            {
                clauses.push(clause(
                    format!("{column} = ?"),
                    vec![Bind::Text(value.to_string())],
                ));
            }
        }

        let teams: Vec<String> = params
            .get_all(QueryKey::Teams)
            .into_iter()
            .map(str::to_string)
            .collect();
        if !teams.is_empty() {
            clauses.push(clause(
                "ti.dag_id in (select d.dag_id from dag d \
                 join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
                 where bt.team_name = any(?))",
                vec![Bind::Texts(teams)],
            ));
        }

        Ok(Self {
            page,
            order,
            clauses,
            versions,
        })
    }
}

fn task_instance_order_sql(order: &[(String, bool)]) -> String {
    order
        .iter()
        .map(|(name, descending)| {
            let column = match name.as_str() {
                "logical_date" => "dr.logical_date".to_string(),
                "run_after" => "dr.run_after".to_string(),
                "data_interval_start" => "dr.data_interval_start".to_string(),
                "data_interval_end" => "dr.data_interval_end".to_string(),
                "map_index" => PUBLIC_MAP_INDEX.to_string(),
                "rendered_map_index" => RENDERED_MAP_INDEX.to_string(),
                other => format!("ti.{other}"),
            };
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn version_from_row(row: &sqlx::postgres::PgRow) -> Result<DagVersionResponse, sqlx::Error> {
    Ok(DagVersionResponse {
        id: row.try_get("version_id")?,
        version_number: row.try_get("version_number")?,
        dag_id: row.try_get("version_dag_id")?,
        bundle_name: row.try_get("bundle_name")?,
        bundle_version: row.try_get("bundle_version")?,
        created_at: isoformat_z(row.try_get("version_created_at")?),
        dag_display_name: row.try_get("version_dag_display_name")?,
        bundle_url: None,
    })
}

fn task_instance_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<TaskInstanceResponse, sqlx::Error> {
    let executor_config: Option<Vec<u8>> = row.try_get("executor_config")?;
    let region_id: String = row.try_get("region_id")?;
    let map_index: i32 = row.try_get("map_index")?;
    let (region_id, region_index) = if region_id == "00000000-0000-0000-0000-000000000000" {
        (None, None)
    } else {
        (Some(region_id), Some(map_index))
    };
    let dag_version = if row.try_get::<Option<String>, _>("version_id")?.is_some() {
        Some(version_from_row(row)?)
    } else {
        None
    };
    Ok(TaskInstanceResponse {
        id: row.try_get("id")?,
        task_id: row.try_get("task_id")?,
        dag_id: row.try_get("dag_id")?,
        dag_run_id: row.try_get("run_id")?,
        map_index,
        region_id,
        region_index,
        in_loop: false,
        loop_iteration: None::<LoopIterationResponse>,
        logical_date: isoformat_z(row.try_get("logical_date")?),
        run_after: isoformat_z(row.try_get("run_after")?),
        start_date: isoformat_z(row.try_get("start_date")?),
        end_date: isoformat_z(row.try_get("end_date")?),
        duration: row.try_get("duration")?,
        state: row.try_get("state")?,
        try_number: row.try_get("try_number")?,
        max_tries: row.try_get("max_tries")?,
        task_display_name: row.try_get("task_display_name")?,
        dag_display_name: row.try_get("dag_display_name")?,
        hostname: row.try_get("hostname")?,
        unixname: row.try_get("unixname")?,
        pool: row.try_get("pool")?,
        pool_slots: row.try_get("pool_slots")?,
        queue: row.try_get("queue")?,
        priority_weight: row.try_get("priority_weight")?,
        operator: row.try_get("operator")?,
        operator_name: row.try_get("operator_name")?,
        queued_when: isoformat_z(row.try_get("queued_dttm")?),
        scheduled_when: isoformat_z(row.try_get("scheduled_dttm")?),
        pid: row.try_get("pid")?,
        executor: row.try_get("executor")?,
        executor_config: airflow_dags::task_instances::executor_config_str(
            executor_config.as_deref(),
        ),
        note: row.try_get("note")?,
        rendered_map_index: row.try_get("rendered_map_index")?,
        rendered_fields: Some(
            row.try_get::<Option<serde_json::Value>, _>("rendered_fields")?
                .unwrap_or_else(|| json!({})),
        ),
        trigger: None,
        triggerer_job: None,
        dag_version,
        team_name: if airflow_config::multi_team() {
            row.try_get("team_name")?
        } else {
            None
        },
        state_reason: row.try_get("retry_reason")?,
        retry_at: isoformat_z(row.try_get("retry_at")?),
    })
}

const TI_FROM: &str = r#"
        select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index as map_index,
               ti.region_id::text as region_id,
               coalesce(ti.task_display_name, ti.task_id) as task_display_name,
               dr.logical_date, dr.run_after, ti.start_date, ti.end_date, ti.duration, ti.state,
               ti.try_number, ti.max_tries, ti.hostname, ti.unixname,
               ti.pool, ti.pool_slots, ti.queue, ti.priority_weight, ti.operator,
               coalesce(nullif(ti.custom_operator_name, ''), ti.operator) as operator_name, ti.queued_dttm, ti.scheduled_dttm, ti.pid,
               ti.executor, ti.executor_config, ti.retry_reason, ti.retry_at,
               ti.rendered_map_index,
               ti.dag_version_id::text as dag_version_id,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               bt.team_name as team_name,
               (select n.content from task_instance_note n where n.ti_id = ti.id
                order by n.updated_at desc limit 1) as note,
               (select r.rendered_fields from rtif_v2 r where r.task_instance_id = ti.id) as rendered_fields,
               v.id::text as version_id, v.version_number, v.dag_id as version_dag_id,
               v.bundle_name, v.bundle_version, v.created_at as version_created_at,
               coalesce(vd.dag_display_name, vd.dag_id) as version_dag_display_name
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
        left join dag_version v on v.id = ti.dag_version_id
        left join dag vd on vd.dag_id = v.dag_id
"#;

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` with both scopes at `~`.
pub async fn list_task_instances(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
    // `(dag_id, run_id)`: the reference's path scope; `~` skips that level.
    scope: Option<(&str, &str)>,
    // Extra task filter: a task group expanded to its member task ids.
    task_ids: Option<&[String]>,
) -> Result<TaskInstanceCollection, ApiError> {
    let parsed = TaskInstanceQuery::parse(query)?;
    let mut clauses = parsed.clauses.clone();
    if let Some((dag_id, run_id)) = scope {
        if dag_id != "~" {
            if run_id != "~" {
                let run = airflow_dags::dag_run(dag_id, run_id)
                    .await
                    .map_err(ApiError::Internal)?;
                if run.is_none() {
                    return Err(ApiError::Response {
                        status: 404,
                        message: format!(
                            "DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
                        ),
                    });
                }
            }
            let exists = airflow_dags::has_serialized_dag(dag_id)
                .await
                .map_err(|error| ApiError::Internal(error.to_string()))?;
            if !exists {
                return Err(ApiError::Response {
                    status: 404,
                    message: format!("The Dag with ID: `{dag_id}` was not found"),
                });
            }
            clauses.push(clause(
                "ti.dag_id = ?",
                vec![Bind::Text(dag_id.to_string())],
            ));
        }
        if run_id != "~" {
            clauses.push(clause(
                "ti.run_id = ?",
                vec![Bind::Text(run_id.to_string())],
            ));
        }
    }
    if let Some(task_ids) = task_ids {
        clauses.push(clause(
            "ti.task_id = any(?)",
            vec![Bind::Texts(task_ids.to_vec())],
        ));
    }
    if let Some(readable) = readable_dags {
        clauses.push(clause(
            "ti.dag_id = any(?)",
            vec![Bind::Texts(readable.iter().cloned().collect())],
        ));
    }
    let (where_sql, binds) = render(clauses);
    let count_sql = format!(
        "select count(*) from task_instance ti join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id{where_sql}"
    );
    let total: i64 = bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?;

    let order = task_instance_order_sql(&parsed.order);
    let sql = format!(
        "{TI_FROM}{where_sql} order by {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(parsed.page.limit)
        .bind(parsed.page.offset)
        .fetch_all(pool)
        .await?;
    let mut task_instances = Vec::with_capacity(rows.len());
    let mut loop_rows = Vec::with_capacity(rows.len());
    for row in &rows {
        let response = task_instance_from_row(row)?;
        let raw_version: Option<String> = row.try_get("dag_version_id")?;
        loop_rows.push(airflow_dags::task_coordinates::LoopRow::new(
            &response.dag_id,
            &response.dag_run_id,
            &response.task_id,
            raw_version.and_then(|id| Uuid::parse_str(&id).ok()),
            response.region_id.as_deref(),
            response.region_index,
        ));
        task_instances.push(response);
    }
    let iterations = airflow_dags::task_coordinates::resolve_loop_iterations(pool, &loop_rows)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    for (response, iteration) in task_instances.iter_mut().zip(iterations) {
        response.in_loop = iteration.is_some();
        response.loop_iteration = iteration.map(|iteration| LoopIterationResponse {
            loop_id: iteration.loop_id,
            iteration: iteration.iteration,
        });
    }

    let (total_entries, total_entries_limit, next_cursor, previous_cursor) =
        parsed.page.page_fields(total);
    Ok(TaskInstanceCollection {
        task_instances,
        total_entries,
        total_entries_limit,
        next_cursor,
        previous_cursor,
    })
}

// ---------------------------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------------------------

/// `DAGRunPatchBody`: `None` means "not sent"; `note: ""` clears.
pub async fn patch_dag_run(
    pool: &PgPool,
    request: &DagRunPatchRequest,
    user_id: Option<&str>,
) -> Result<DagRunResponse, ApiError> {
    let mut body = serde_json::Map::new();
    if let Some(state) = &request.state {
        body.insert("state".into(), json!(state));
    }
    if let Some(note) = &request.note {
        body.insert("note".into(), json!(note));
    }
    let encoded = Value::Object(body).to_string();
    let response = airflow_dags::dag_run_patch::patch(
        pool,
        &request.dag_id,
        &request.dag_run_id,
        encoded.as_bytes(),
        None,
        user_id,
    )
    .await?;
    serde_json::from_str::<DagRunResponse>(&response)
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `PATCH /dags/{dag_id}/dagRuns` (bulk update or delete).
pub async fn bulk_dag_runs(
    pool: &PgPool,
    request: &DagRunBulkRequest,
    user_id: Option<&str>,
) -> Result<BulkResponse, ApiError> {
    let mut action = BulkActionResponse {
        success: Vec::new(),
        errors: Vec::new(),
    };
    match request.action.as_str() {
        "update" => {
            for entity in &request.entities {
                let key = format!("{}.{}", entity.dag_id, entity.dag_run_id);
                let patch = DagRunPatchRequest {
                    dag_id: entity.dag_id.clone(),
                    dag_run_id: entity.dag_run_id.clone(),
                    state: entity.state.clone(),
                    note: entity.note.clone(),
                };
                match patch_dag_run(pool, &patch, user_id).await {
                    Ok(_) => action.success.push(key),
                    Err(error) => action.errors.push(BulkEntityError {
                        entity: key,
                        error: error.to_string(),
                    }),
                }
            }
            Ok(BulkResponse::update(action))
        }
        "delete" => {
            for entity in &request.entities {
                let key = format!("{}.{}", entity.dag_id, entity.dag_run_id);
                match airflow_dags::dag_runs::delete_run(&entity.dag_id, &entity.dag_run_id).await {
                    Ok(()) => action.success.push(key),
                    Err(airflow_dags::dag_runs::DeleteRunError::NotFound) => {
                        action.errors.push(BulkEntityError {
                            entity: key,
                            error: "not found".to_string(),
                        })
                    }
                    Err(airflow_dags::dag_runs::DeleteRunError::NotMutable(state)) => {
                        action.errors.push(BulkEntityError {
                            entity: key,
                            error: format!("cannot be deleted in {state} state"),
                        })
                    }
                    Err(airflow_dags::dag_runs::DeleteRunError::Database(error)) => {
                        action.errors.push(BulkEntityError {
                            entity: key,
                            error: error.to_string(),
                        })
                    }
                }
            }
            Ok(BulkResponse::delete(action))
        }
        other => Err(ApiError::BadRequest(format!(
            "unsupported bulk action '{other}'"
        ))),
    }
}

/// `PATCH /dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}` (bulk update or delete).
pub async fn bulk_task_instances(
    pool: &PgPool,
    request: &TaskInstanceBulkRequest,
    user_id: Option<&str>,
) -> Result<BulkResponse, ApiError> {
    let mut action = BulkActionResponse {
        success: Vec::new(),
        errors: Vec::new(),
    };
    match request.action.as_str() {
        "update" => {
            for entity in &request.entities {
                let key = task_instance_key(entity);
                let patch = TaskInstancePatchRequest {
                    dag_id: entity.dag_id.clone(),
                    dag_run_id: entity.dag_run_id.clone(),
                    task_id: entity.task_id.clone(),
                    map_index: entity.map_index,
                    region_id: entity.region_id.clone(),
                    region_index: entity.region_index,
                    state: entity.new_state.clone(),
                    note: entity.note.clone(),
                    include_upstream: entity.include_upstream,
                    include_downstream: entity.include_downstream,
                };
                match patch_task_instance(pool, &patch, user_id).await {
                    Ok(_) => action.success.push(key),
                    Err(error) => action.errors.push(BulkEntityError {
                        entity: key,
                        error: error.to_string(),
                    }),
                }
            }
            Ok(BulkResponse::update(action))
        }
        "delete" => {
            for entity in &request.entities {
                let key = task_instance_key(entity);
                match delete_task_instance(pool, entity).await {
                    Ok(()) => action.success.push(key),
                    Err(error) => action.errors.push(BulkEntityError {
                        entity: key,
                        error: error.to_string(),
                    }),
                }
            }
            Ok(BulkResponse::delete(action))
        }
        other => Err(ApiError::BadRequest(format!(
            "unsupported bulk action '{other}'"
        ))),
    }
}

fn task_instance_key(entity: &TaskInstanceEntity) -> String {
    // The reference echoes `getRowKey`: a regional row is keyed by its id, every other row by
    // its coordinates.
    if entity.region_id.is_some()
        && let Some(id) = &entity.id
    {
        return id.clone();
    }
    format!(
        "{}.{}.{}[{}]",
        entity.dag_id,
        entity.dag_run_id,
        entity.task_id,
        entity.map_index.unwrap_or(-1)
    )
}

/// `PATCH …/taskInstances/{task_id}` through the proven domain implementation. The UI's region
/// selector is an execution-graph concept; the list passes the map index, and the domain path
/// refuses regional selection it cannot reproduce.
pub async fn patch_task_instance(
    pool: &PgPool,
    request: &TaskInstancePatchRequest,
    user_id: Option<&str>,
) -> Result<TaskInstanceCollection, ApiError> {
    let mut body = serde_json::Map::new();
    if let Some(state) = &request.state {
        body.insert("new_state".into(), json!(state));
    }
    if let Some(note) = &request.note {
        body.insert("note".into(), json!(note));
    }
    if request.include_upstream {
        body.insert("include_upstream".into(), json!(true));
    }
    if request.include_downstream {
        body.insert("include_downstream".into(), json!(true));
    }
    let encoded = Value::Object(body).to_string();
    let map_index = request.map_index.filter(|index| *index >= 0);
    let response = airflow_dags::task_instance_patch::patch(
        pool,
        &request.dag_id,
        &request.dag_run_id,
        &request.task_id,
        encoded.as_bytes(),
        None,
        map_index,
        None,
        None,
        user_id,
        false,
    )
    .await?;
    serde_json::from_str::<TaskInstanceCollection>(&response)
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `DELETE …/taskInstances/{task_id}`: the row is addressed by its id when the list has it, and
/// by its coordinates otherwise.
pub async fn delete_task_instance(
    pool: &PgPool,
    entity: &TaskInstanceEntity,
) -> Result<(), ApiError> {
    let affected = sqlx::query(
        r#"
        delete from task_instance
         where dag_id = $1 and run_id = $2 and task_id = $3
           and ($4::int is null or region_index = $4)
        "#,
    )
    .bind(&entity.dag_id)
    .bind(&entity.dag_run_id)
    .bind(&entity.task_id)
    .bind(entity.map_index.filter(|index| *index >= 0))
    .execute(pool)
    .await?
    .rows_affected();
    if affected == 0 {
        return Err(ApiError::BadRequest(format!(
            "The Task Instance with dag_id: `{}`, run_id: `{}` and task_id: `{}` was not found",
            entity.dag_id, entity.dag_run_id, entity.task_id
        )));
    }
    Ok(())
}

/// `POST /api/v2/dags/{dag_id}/clearDagRuns` with the URL Dag at `~`: a dry run returns the
/// affected Task Instances, a real clear the cleared runs.
pub async fn clear_dag_runs(
    pool: &PgPool,
    request: &DagRunClearRequest,
    user_id: Option<&str>,
) -> Result<DagRunClearResponse, ApiError> {
    if request.only_new {
        return Err(ApiError::BadRequest(
            "only_new is not ported: it needs the Dag version diff to create missing task \
             instances"
                .to_string(),
        ));
    }
    let mut cleared = Vec::new();
    let mut affected = Vec::new();
    for run in &request.dag_runs {
        let Some(dag_id) = run.dag_id.as_deref().filter(|dag_id| !dag_id.is_empty()) else {
            return Err(ApiError::BadRequest(format!(
                "When the URL dag_id is '~', every entry must provide a concrete dag_id \
                 (missing on dag_run_id: '{}').",
                run.dag_run_id
            )));
        };
        let body = json!({
            "dry_run": request.dry_run,
            "only_failed": request.only_failed,
            "only_running": false,
            "reset_dag_runs": true,
            "dag_run_id": run.dag_run_id,
            "run_on_latest_version": request.run_on_latest_version,
        });
        let response =
            airflow_dags::clear::clear(pool, dag_id, body.to_string().as_bytes(), user_id).await?;
        if request.dry_run {
            let page: TaskInstanceCollection = serde_json::from_str(&response)
                .map_err(|error| ApiError::Internal(error.to_string()))?;
            affected.extend(page.task_instances);
            continue;
        }
        if let Some(note) = &request.note {
            airflow_dags::dag_run_patch::set_run_note(dag_id, &run.dag_run_id, note, user_id)
                .await?;
        }
        let run = airflow_dags::dag_runs::run(pool, dag_id, &run.dag_run_id)
            .await
            .map_err(internal)?
            .ok_or_else(|| ApiError::BadRequest("run not found after clear".to_string()))?;
        let value: Value = serde_json::to_value(run).map_err(internal)?;
        cleared.push(
            serde_json::from_value::<DagRunResponse>(value)
                .map_err(|error| ApiError::Internal(error.to_string()))?,
        );
    }
    let total_entries = if request.dry_run {
        affected.len()
    } else {
        cleared.len()
    } as i64;
    Ok(DagRunClearResponse {
        dag_runs: cleared,
        task_instances: affected,
        total_entries,
    })
}

/// `POST /api/v2/dags/{dag_id}/clearTaskInstances` for the selected rows, grouped per run.
pub async fn clear_task_instances(
    pool: &PgPool,
    request: &TaskInstanceClearRequest,
    user_id: Option<&str>,
) -> Result<TaskInstanceClearResponse, ApiError> {
    let mut per_run: HashMap<(String, String), Vec<&TaskInstanceClearTarget>> = HashMap::new();
    for target in &request.task_instances {
        per_run
            .entry((target.dag_id.clone(), target.dag_run_id.clone()))
            .or_default()
            .push(target);
    }

    let mut affected = Vec::new();
    for ((dag_id, run_id), targets) in per_run {
        let task_ids: Vec<Value> = targets
            .iter()
            .map(|target| {
                if target.map_index >= 0 {
                    json!([target.task_id, target.map_index])
                } else {
                    json!(target.task_id)
                }
            })
            .collect();
        let body = json!({
            "dry_run": request.dry_run,
            "only_failed": request.only_failed,
            "only_running": false,
            "reset_dag_runs": false,
            "dag_run_id": run_id,
            "task_ids": task_ids,
            "include_upstream": request.include_upstream,
            "include_downstream": request.include_downstream,
            "include_future": request.include_future,
            "include_past": request.include_past,
            "prevent_running_task": request.prevent_running_task,
            "note": request.note,
        });
        let response =
            airflow_dags::clear::clear(pool, &dag_id, body.to_string().as_bytes(), user_id).await?;
        let page: TaskInstanceCollection = serde_json::from_str(&response)
            .map_err(|error| ApiError::Internal(error.to_string()))?;
        affected.extend(page.task_instances);
    }
    let total_entries = affected.len() as i64;
    Ok(TaskInstanceClearResponse {
        task_instances: affected,
        total_entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip() {
        assert_eq!(encode_cursor(100), "offset-100");
        assert_eq!(decode_cursor("offset-100"), Some(100));
        assert_eq!(decode_cursor("bad"), None);
    }

    #[test]
    fn a_missing_cursor_uses_offset_pagination() {
        let query = DagRunQuery::parse("limit=25&offset=2").unwrap();
        assert!(!query.page.cursor);
        assert_eq!(query.page.limit, 25);
        assert_eq!(query.page.offset, 2);
        assert_eq!(query.page.page_fields(10).1, None);
    }

    #[test]
    fn an_empty_cursor_switches_to_cursor_pagination() {
        let query = DagRunQuery::parse("limit=25&cursor=").unwrap();
        assert!(query.page.cursor);
        let (total, limit, next, previous) = query.page.page_fields(100);
        assert_eq!(total, Some(100));
        assert_eq!(limit, Some(EXACT_COUNT_LIMIT));
        assert_eq!(next, Some("offset-25".to_string()));
        assert_eq!(previous, None);
    }

    #[test]
    fn the_next_cursor_advances_by_the_page_size() {
        let query = DagRunQuery::parse("limit=25&cursor=offset-50").unwrap();
        let (_, _, next, previous) = query.page.page_fields(100);
        assert_eq!(next, Some("offset-75".to_string()));
        assert_eq!(previous, Some("offset-25".to_string()));
    }

    #[test]
    fn dag_run_filters_are_parsed_from_the_page_query() {
        let query = DagRunQuery::parse(
            "state=failed&state=queued&run_type=manual&dag_id_pattern=ui_%25&tags=a&tags=b&tags_match_mode=all&duration_gte=1.5&dag_version=3&conf_contains=x",
        )
        .unwrap();
        assert_eq!(query.tags, ["a", "b"]);
        assert!(query.tags_all);
        // state, run_type, duration, dag_version, conf, one pattern, two tags.
        assert_eq!(query.all_clauses().len(), 8);
    }

    #[test]
    fn a_bad_state_is_the_reference_400() {
        let error = DagRunQuery::parse("state=unknown").unwrap_err();
        assert_eq!(
            error,
            ApiError::BadRequest(
                "Invalid value for state. Valid values are queued, running, success, failed"
                    .to_string()
            )
        );
    }

    #[test]
    fn task_instance_filters_and_scoping_are_parsed() {
        let query = TaskInstanceQuery::parse(
            "state=success&version_number=2&try_number=3&map_index=-1&pool_name_pattern=default&pool=default_pool&name_pattern=work",
        )
        .unwrap();
        assert_eq!(query.versions, vec![2]);
        // state, version, try, map index, two pool clauses, task name.
        assert_eq!(query.clauses.len(), 7);
    }

    #[test]
    fn the_advanced_prefix_keys_are_read_raw() {
        let query = TaskInstanceQuery::parse("run_id_pattern=a&run_id_prefix_pattern=b").unwrap();
        assert_eq!(query.clauses.len(), 2);
    }

    #[test]
    fn ranges_end_exclusive_upper_bounds_keep_the_null_branch() {
        let clauses = range_clauses(
            &[("lte".to_string(), "2026-01-15".to_string())],
            "ti.start_date",
            true,
            true,
        )
        .unwrap();
        assert_eq!(
            clauses[0].sql,
            "(ti.start_date <= ? or (ti.start_date is null and now() <= ?))"
        );
        assert_eq!(clauses[0].binds.len(), 2);
    }

    #[test]
    fn date_only_bounds_parse_to_midnight_utc() {
        let parsed = parse_datetime("2026-01-15").unwrap();
        assert_eq!(parsed.to_rfc3339(), "2026-01-15T00:00:00+00:00");
    }
}
