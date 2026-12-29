//! `GET /api/v2/dags/{dag_id}/dagRuns` and `…/dagRuns/{dag_run_id}`.
//!
//! Sources: `core_api/datamodels/dag_run.py:163-186` (field order and aliases),
//! `core_api/routes/public/dag_run.py:540-565` (ordering allow-list, default `id`),
//! `models/dagrun.py:550-565` (`dag_versions`: distinct versions of the run's task instances,
//! sorted by id) and `models/dagrun.py:581-601` (`duration` = epoch difference).
//!
//! The list applies every 3.4.1 query filter, ordering, cursor and pagination natively.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, Utc};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::ApiError;
use crate::cursor::{self, CursorValue, EXACT_COUNT_LIMIT, SortColumn, SortKind};
use crate::dag_list::{
    Bind, Clause, ListError, ListParams, bind_all, bind_all_scalar, check_order, clause,
    escape_like, int_list_values, parse_params_query_lenient, prefix_clause, push_datetime_ranges,
    push_float_ranges, render, search_clause, validation_error,
};
use crate::dag_versions::DagVersion;
use crate::query::{self, QueryParamError};

const ORDER_FIELDS: [&str; 13] = [
    "dag_run_id",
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
];

/// `QueryDagRunStateFilter` accepts the enum and `none` (`parameters/dag_run.py:100-120`).
const STATES: [&str; 4] = ["queued", "running", "success", "failed"];
/// `DagRunType` (`utils/types.py:25-33`); the wire value is what the filter compares.
const RUN_TYPES: [&str; 6] = [
    "backfill",
    "scheduled",
    "manual",
    "operator_triggered",
    "asset_triggered",
    "asset_materialization",
];

/// The 3.4.1 query keys the native list applies.
pub(crate) const APPLIED_KEYS: &[&str] = &[
    "limit",
    "offset",
    "order_by",
    "state",
    "run_type",
    "run_after_gte",
    "run_after_gt",
    "run_after_lte",
    "run_after_lt",
    "logical_date_gte",
    "logical_date_gt",
    "logical_date_lte",
    "logical_date_lt",
    "start_date_gte",
    "start_date_gt",
    "start_date_lte",
    "start_date_lt",
    "end_date_gte",
    "end_date_gt",
    "end_date_lte",
    "end_date_lt",
    "duration_gte",
    "duration_gt",
    "duration_lte",
    "duration_lt",
    "updated_at_gte",
    "updated_at_gt",
    "updated_at_lte",
    "updated_at_lt",
    "conf_contains",
    "dag_version",
    "bundle_version",
    "teams",
    "tags",
    "tags_match_mode",
    "run_id_pattern",
    "run_id_prefix_pattern",
    "triggering_user_name_pattern",
    "triggering_user_name_prefix_pattern",
    "dag_id_pattern",
    "dag_id_prefix_pattern",
    "partition_key_pattern",
    "partition_key_prefix_pattern",
    "consuming_asset_pattern",
    "partition_date_gte",
    "partition_date_lte",
    "cursor",
];

#[derive(Debug, Serialize)]
pub struct DagRun {
    pub dag_run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub queued_at: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub duration: Option<f64>,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub run_after: Option<String>,
    pub last_scheduling_decision: Option<String>,
    pub run_type: String,
    pub state: Option<String>,
    pub triggered_by: Option<String>,
    pub triggering_user_name: Option<String>,
    pub conf: Option<serde_json::Value>,
    pub note: Option<String>,
    pub dag_versions: Vec<DagVersion>,
    pub bundle_version: Option<String>,
    pub dag_display_name: String,
    pub partition_key: Option<String>,
    pub partition_date: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DagRunCollection {
    pub dag_runs: Vec<DagRun>,
    pub total_entries: i64,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl DagRunCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagRunCollection always serialises")
    }
}

impl DagRun {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagRun always serialises")
    }
}

#[derive(Debug)]
pub struct DagRunListParams {
    pub list: ListParams,
    clauses: Vec<Clause>,
    pub partition_date_gte: Option<NaiveDate>,
    pub partition_date_lte: Option<NaiveDate>,
    order_error: Option<String>,
    order_values: Vec<String>,
}

impl DagRunListParams {
    /// The parameters `POST dagRuns/list` builds from its body.
    pub(crate) fn batch(list: ListParams, clauses: Vec<Clause>, order: Option<String>) -> Self {
        Self {
            list,
            clauses,
            partition_date_gte: None,
            partition_date_lte: None,
            order_values: order.clone().into_iter().collect(),
            order_error: order,
        }
    }

    /// `SortParam` resolves after the route's body checks and filter validation.
    pub fn check_order(&self) -> Result<(), ListError> {
        check_order(self.order_error.clone(), &self.order_values)
    }

    pub fn order_api_error(&self) -> Option<ApiError> {
        match self.check_order() {
            Ok(()) => None,
            Err(ListError::Disallowed(name)) => Some(ApiError::BadRequest(format!(
                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
            ))),
            Err(ListError::TooMany(values)) => Some(ApiError::BadRequest(
                crate::dag_list::ordering_too_many_detail(&values),
            )),
            Err(error) => Some(ApiError::BadRequest(error.body())),
        }
    }
}

pub fn parse_run_params(query: &str) -> Result<DagRunListParams, ListError> {
    let params = parse_run_params_unchecked(query)?;
    params.check_order()?;
    Ok(params)
}

/// The REST handler parses first and resolves `order_by` after its Dag/partition checks.
pub fn parse_run_params_unchecked(query: &str) -> Result<DagRunListParams, ListError> {
    let parsed = parse_params_query_lenient(query, &ORDER_FIELDS, APPLIED_KEYS)?;
    validate_transforms(&parsed.params.filters)?;
    let mut filter_errors = Vec::new();
    let (clauses, partition_date_gte, partition_date_lte) =
        filter_clauses(&parsed.params.filters, &mut filter_errors);
    let mut validation = parsed.validation;
    validation.extend(filter_errors);
    if !validation.is_empty() {
        return Err(validation_error(validation));
    }
    Ok(DagRunListParams {
        list: parsed.params,
        clauses,
        partition_date_gte,
        partition_date_lte,
        order_error: parsed.order_error,
        order_values: parsed.order_values,
    })
}

/// `datetime.date | None` query parameter parsing.
fn parse_date_filter(field: &'static str, raw: &str) -> Result<NaiveDate, QueryParamError> {
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        return Ok(date);
    }
    let datetime = if let Ok(parsed) = DateTime::parse_from_rfc3339(raw) {
        Some(parsed.naive_local())
    } else {
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
            .iter()
            .find_map(|format| chrono::NaiveDateTime::parse_from_str(raw, format).ok())
    };
    if let Some(datetime) = datetime {
        if datetime.time() != chrono::NaiveTime::MIN {
            return Err(query::date_from_datetime_inexact(field, raw));
        }
        return Ok(datetime.date());
    }
    Err(query::date_from_datetime_parsing(field, raw))
}

/// The enum transforms raise an HTTPException inside their dependency callable, before pydantic
/// reports the accumulated query errors; `run_type` is declared before `state`.
fn validate_transforms(filters: &[(String, String)]) -> Result<(), ListError> {
    for run_type in filters
        .iter()
        .filter(|(key, _)| key == "run_type")
        .map(|(_, value)| value.as_str())
    {
        if !matches!(run_type, "none") && !RUN_TYPES.contains(&run_type) {
            return Err(ListError::Message(format!(
                "Invalid value for run type. Valid values are {}",
                RUN_TYPES.join(", ")
            )));
        }
    }
    for state in filters
        .iter()
        .filter(|(key, _)| key == "state")
        .map(|(_, value)| value.as_str())
    {
        if !matches!(state, "none") && !STATES.contains(&state) {
            return Err(ListError::Message(format!(
                "Invalid value for state. Valid values are {}",
                STATES.join(", ")
            )));
        }
    }
    Ok(())
}

/// The filter values, converted and validated exactly as the route's FastAPI dependencies do.
fn filter_clauses(
    filters: &[(String, String)],
    errors: &mut Vec<QueryParamError>,
) -> (Vec<Clause>, Option<NaiveDate>, Option<NaiveDate>) {
    let last = |name: &str| query::last(filters, name);
    let mut clauses = Vec::new();

    let states: Vec<&str> = filters
        .iter()
        .filter(|(key, _)| key == "state")
        .map(|(_, value)| value.as_str())
        .collect();
    if !states.is_empty() {
        let mut null = false;
        let mut values = Vec::new();
        for state in states {
            match state {
                "none" => null = true,
                state if STATES.contains(&state) => values.push(state.to_string()),
                _ => {}
            }
        }
        let sql = match (null, values.is_empty()) {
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

    let types: Vec<&str> = filters
        .iter()
        .filter(|(key, _)| key == "run_type")
        .map(|(_, value)| value.as_str())
        .collect();
    if !types.is_empty() {
        let mut null = false;
        let mut values = Vec::new();
        for run_type in types {
            match run_type {
                "none" => null = true,
                run_type if RUN_TYPES.contains(&run_type) => values.push(run_type.to_string()),
                _ => {}
            }
        }
        let sql = match (null, values.is_empty()) {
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

    // `datetime_range_filter_factory` + `NullableDatetimeRangeFilter`
    // (`parameters/range.py:75-96,140-200`); `start_date` also admits a null row whose run is
    // still open (`dr.end_date is null`).
    push_datetime_ranges(
        filters,
        errors,
        "run_after",
        "dr.run_after",
        false,
        None,
        &mut clauses,
    );
    push_datetime_ranges(
        filters,
        errors,
        "logical_date",
        "dr.logical_date",
        false,
        None,
        &mut clauses,
    );
    push_datetime_ranges(
        filters,
        errors,
        "start_date",
        "dr.start_date",
        true,
        Some("dr.end_date"),
        &mut clauses,
    );
    push_datetime_ranges(
        filters,
        errors,
        "end_date",
        "dr.end_date",
        true,
        None,
        &mut clauses,
    );
    push_float_ranges(
        filters,
        errors,
        "duration",
        "extract(epoch from dr.end_date - dr.start_date)",
        &mut clauses,
    );
    push_datetime_ranges(
        filters,
        errors,
        "updated_at",
        "dr.updated_at",
        false,
        None,
        &mut clauses,
    );

    if let Some(conf) = last("conf_contains").filter(|value| !value.is_empty()) {
        clauses.push(clause(
            "cast(dr.conf as text) like ?",
            vec![Bind::Text(format!("%{conf}%"))],
        ));
    }

    let versions = int_list_values(filters, errors, "dag_version");
    if !versions.is_empty() {
        clauses.push(clause(
            "exists (select 1 from dag_version dv where dv.id = dr.created_dag_version_id \
             and dv.version_number = any(?))",
            vec![Bind::Ints(versions)],
        ));
    }

    if let Some(bundle) = last("bundle_version").filter(|value| !value.is_empty()) {
        clauses.push(clause(
            "dr.bundle_version = ?",
            vec![Bind::Text(bundle.to_string())],
        ));
    }

    let teams: Vec<String> = filters
        .iter()
        .filter(|(key, _)| key == "teams")
        .map(|(_, value)| value.clone())
        .collect();
    if !teams.is_empty() {
        clauses.push(clause(
            "dr.dag_id in (select d.dag_id from dag d \
             join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
             where bt.team_name = any(?))",
            vec![Bind::Texts(teams)],
        ));
    }

    let tags_match_mode = last("tags_match_mode");
    if let Some(mode) = tags_match_mode
        && !matches!(mode, "any" | "all")
    {
        errors.push(
            QueryParamError::new(
                "tags_match_mode",
                mode,
                "Input should be 'any' or 'all'",
                "literal_error",
            )
            .with_ctx(serde_json::json!({ "expected": "'any' or 'all'" })),
        );
    }
    let tags: Vec<String> = filters
        .iter()
        .filter(|(key, _)| key == "tags")
        .map(|(_, value)| value.clone())
        .collect();
    if !tags.is_empty() {
        if tags_match_mode == Some("all") {
            for tag in tags {
                clauses.push(clause(
                    "exists (select 1 from dag_tag t where t.dag_id = dr.dag_id and t.name = ?)",
                    vec![Bind::Text(tag)],
                ));
            }
        } else {
            clauses.push(clause(
                "dr.dag_id in (select t.dag_id from dag_tag t where t.name = any(?))",
                vec![Bind::Texts(tags)],
            ));
        }
    }

    for (key, column, pipe_as_or) in [
        ("run_id_pattern", "dr.run_id", true),
        ("run_id_prefix_pattern", "dr.run_id", true),
        (
            "triggering_user_name_pattern",
            "dr.triggering_user_name",
            true,
        ),
        (
            "triggering_user_name_prefix_pattern",
            "dr.triggering_user_name",
            true,
        ),
        ("dag_id_pattern", "dr.dag_id", true),
        ("dag_id_prefix_pattern", "dr.dag_id", true),
        ("partition_key_pattern", "dr.partition_key", false),
        ("partition_key_prefix_pattern", "dr.partition_key", false),
    ] {
        if let Some(value) = last(key) {
            let clause = if key.ends_with("_prefix_pattern") {
                prefix_clause(column, value, pipe_as_or)
            } else {
                search_clause(column, value, pipe_as_or)
            };
            clauses.push(clause);
        }
    }

    if let Some(pattern) = last("consuming_asset_pattern").filter(|value| !value.is_empty()) {
        let pattern = format!("%{}%", escape_like(pattern));
        clauses.push(clause(
            "exists (select 1 from dagrun_asset_event dae \
             join asset_event ae on ae.id = dae.event_id \
             join asset a on a.id = ae.asset_id \
             where dae.dag_run_id = dr.id \
               and (a.name ilike ? escape '\\' or a.uri ilike ? escape '\\'))",
            vec![Bind::Text(pattern.clone()), Bind::Text(pattern)],
        ));
    }

    let mut partition_date_gte = None;
    if let Some(raw) = last("partition_date_gte") {
        match parse_date_filter("partition_date_gte", raw) {
            Ok(date) => partition_date_gte = Some(date),
            Err(error) => errors.push(error),
        }
    }
    let mut partition_date_lte = None;
    if let Some(raw) = last("partition_date_lte") {
        match parse_date_filter("partition_date_lte", raw) {
            Ok(date) => partition_date_lte = Some(date),
            Err(error) => errors.push(error),
        }
    }

    (clauses, partition_date_gte, partition_date_lte)
}

/// The `SortParam` resolution for the dag-run list: `dag_run_id` aliases `run_id`, `duration`
/// is the model's epoch expression and the primary key `id` is appended in the first term's
/// direction unless already ordered (`common/parameters/sort.py:59-133`).
fn run_sort_columns(order: &[(String, bool)]) -> Result<Vec<SortColumn>, ApiError> {
    let requested: Vec<(String, bool)> = if order.is_empty() {
        vec![("id".to_string(), false)]
    } else {
        order.to_vec()
    };
    let mut columns = Vec::with_capacity(requested.len() + 1);
    for (name, descending) in &requested {
        let column = match name.as_str() {
            "dag_run_id" => SortColumn {
                attr: "dag_run_id".to_string(),
                sql: "dr.run_id".to_string(),
                desc: *descending,
                kind: SortKind::Text,
            },
            "duration" => SortColumn {
                attr: "duration".to_string(),
                sql: "extract(epoch from dr.end_date - dr.start_date)".to_string(),
                desc: *descending,
                kind: SortKind::Float,
            },
            "id" => SortColumn {
                attr: "id".to_string(),
                sql: "dr.id".to_string(),
                desc: *descending,
                kind: SortKind::Int,
            },
            "state" | "dag_id" | "run_id" => SortColumn {
                attr: name.clone(),
                sql: format!("dr.{name}"),
                desc: *descending,
                kind: SortKind::Text,
            },
            "logical_date" | "partition_date" | "run_after" | "start_date" | "end_date"
            | "updated_at" => SortColumn {
                attr: name.clone(),
                sql: format!("dr.{name}"),
                desc: *descending,
                kind: SortKind::Timestamp,
            },
            "conf" => SortColumn {
                attr: "conf".to_string(),
                sql: "dr.conf".to_string(),
                desc: *descending,
                kind: SortKind::Json,
            },
            other => {
                return Err(ApiError::BadRequest(format!(
                    "Ordering with '{other}' is disallowed or the attribute does not exist on the model"
                )));
            }
        };
        columns.push(column);
    }
    if !columns.iter().any(|column| column.attr == "id") {
        let descending = requested.first().is_some_and(|(_, descending)| *descending);
        columns.push(SortColumn {
            attr: "id".to_string(),
            sql: "dr.id".to_string(),
            desc: descending,
            kind: SortKind::Int,
        });
    }
    Ok(columns)
}

fn duration_seconds(start: Option<DateTime<Utc>>, end: Option<DateTime<Utc>>) -> Option<f64> {
    let (Some(start), Some(end)) = (start, end) else {
        return None;
    };
    Some(
        (end - start)
            .num_microseconds()
            .map_or(0.0, |micros| micros as f64 / 1_000_000.0),
    )
}

fn run_cursor_values(
    row: &sqlx::postgres::PgRow,
    columns: &[SortColumn],
) -> Result<Vec<CursorValue>, ApiError> {
    columns
        .iter()
        .map(|column| {
            Ok(match column.attr.as_str() {
                "id" => CursorValue::Int(row.try_get::<i64, _>("cursor_id")? as i128),
                "dag_run_id" => CursorValue::text(Some(row.try_get::<String, _>("run_id")?)),
                "state" => CursorValue::text(row.try_get::<Option<String>, _>("state")?),
                "dag_id" => CursorValue::text(Some(row.try_get::<String, _>("dag_id")?)),
                "run_id" => CursorValue::text(Some(row.try_get::<String, _>("run_id")?)),
                "duration" => {
                    let start: Option<DateTime<Utc>> = row.try_get("start_date")?;
                    let end: Option<DateTime<Utc>> = row.try_get("end_date")?;
                    duration_seconds(start, end).map_or(CursorValue::Null, CursorValue::Float)
                }
                "logical_date" => CursorValue::timestamp(row.try_get("logical_date")?),
                "partition_date" => CursorValue::timestamp(row.try_get("partition_date")?),
                "run_after" => CursorValue::timestamp(row.try_get("run_after")?),
                "start_date" => CursorValue::timestamp(row.try_get("start_date")?),
                "end_date" => CursorValue::timestamp(row.try_get("end_date")?),
                "updated_at" => CursorValue::timestamp(row.try_get("cursor_updated_at")?),
                "conf" => {
                    let value: Option<serde_json::Value> = row.try_get("conf")?;
                    value.map_or(CursorValue::Null, |value| CursorValue::from_json(&value))
                }
                other => {
                    return Err(ApiError::Internal(format!(
                        "unsupported cursor sort column {other}"
                    )));
                }
            })
        })
        .collect()
}

fn encode_run_cursor(
    row: &sqlx::postgres::PgRow,
    columns: &[SortColumn],
) -> Result<String, ApiError> {
    cursor::encode_cursor(&run_cursor_values(row, columns)?)
}

/// The database stores the enum *name* (`REST_API`, `BACKFILL_JOB`); the API answers the value
/// (`rest_api`, `backfill`) — `utils/types.py:25-33,55-65`.
fn enum_value(raw: &str) -> String {
    match raw {
        "BACKFILL_JOB" => "backfill".to_string(),
        other => other.to_lowercase(),
    }
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

async fn versions_for(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Vec<DagVersion>, sqlx::Error> {
    let rows = sqlx::query(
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
    .await?;

    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        versions.push(DagVersion {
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
    crate::bundle_links::fill(pool, &mut versions).await?;
    Ok(versions)
}

fn run_from_row(row: &sqlx::postgres::PgRow) -> Result<DagRun, sqlx::Error> {
    let start: Option<DateTime<Utc>> = row.try_get("start_date")?;
    let end: Option<DateTime<Utc>> = row.try_get("end_date")?;
    let duration = duration_seconds(start, end);
    Ok(DagRun {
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

/// `~` is the match-all alias: omit the dag filter.
fn dag_filter(dag_id: &str) -> Option<&str> {
    (dag_id != "~").then_some(dag_id)
}

const RUN_LIST_SELECT: &str = r#"
        select dr.run_id, dr.dag_id, dr.logical_date, dr.queued_at, dr.start_date, dr.end_date,
               dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.last_scheduling_decision, dr.run_type, dr.state, dr.triggered_by,
               dr.triggering_user_name, dr.conf, n.content as note, dr.bundle_version,
               dr.partition_key, dr.partition_date,
               dr.id::bigint as cursor_id, dr.updated_at as cursor_updated_at,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               bt.team_name as team_name
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
        left join dag_run_note n on n.dag_run_id = dr.id
"#;

async fn load_runs(
    pool: &PgPool,
    rows: &[sqlx::postgres::PgRow],
) -> Result<Vec<DagRun>, sqlx::Error> {
    // shortcut: one extra query per run for its versions; fold into a single query if a page
    // with many runs makes it visible in the resource baseline.
    let mut dag_runs = Vec::with_capacity(rows.len());
    for row in rows {
        let mut run = run_from_row(row)?;
        run.dag_versions = versions_for(pool, &run.dag_id, &run.dag_run_id).await?;
        dag_runs.push(run);
    }
    Ok(dag_runs)
}

pub async fn runs(
    pool: &PgPool,
    dag_id: &str,
    params: &DagRunListParams,
) -> Result<DagRunCollection, ApiError> {
    runs_scoped(pool, dag_id, params, None).await
}

pub async fn runs_scoped(
    pool: &PgPool,
    dag_id: &str,
    params: &DagRunListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagRunCollection, ApiError> {
    let mut partition_clauses = Vec::new();
    if params.partition_date_gte.is_some() || params.partition_date_lte.is_some() {
        if dag_id == "~" {
            return Err(ApiError::BadRequest(
                "partition_date_gte and partition_date_lte require a specific dag_id.".to_string(),
            ));
        }
        let dag = crate::task_instance_patch::latest_dag(pool, dag_id)
            .await?
            .ok_or_else(|| {
                ApiError::NotFound(format!("The Dag with ID: `{dag_id}` was not found"))
            })?;
        let timetable = dag
            .get("timetable")
            .and_then(|value| airflow_timetable::from_serialized(value).ok())
            .ok_or_else(|| {
                ApiError::NotPorted(
                    "the partition date window needs the native timetable".to_string(),
                )
            })?;
        if !timetable.partitioned() {
            return Err(ApiError::BadRequest(format!(
                "Dag with dag_id: '{dag_id}' is not partitioned; partition_date_gte and partition_date_lte are not supported."
            )));
        }
        if let Some(date) = params.partition_date_gte {
            let lower = timetable.localize_partition_datetime(
                date.and_hms_opt(0, 0, 0)
                    .expect("midnight exists")
                    .and_utc(),
            );
            partition_clauses.push(clause(
                "dr.partition_date >= ?",
                vec![Bind::Timestamp(lower)],
            ));
        }
        if let Some(date) = params.partition_date_lte {
            let next = date
                .succ_opt()
                .ok_or_else(|| ApiError::BadRequest("partition_date_lte is out of range".into()))?;
            let upper = timetable.localize_partition_datetime(
                next.and_hms_opt(0, 0, 0)
                    .expect("midnight exists")
                    .and_utc(),
            );
            partition_clauses.push(clause(
                "dr.partition_date < ?",
                vec![Bind::Timestamp(upper)],
            ));
        }
    }
    if let Some(error) = params.order_api_error() {
        return Err(error);
    }
    let filter = dag_filter(dag_id);
    let mut clauses = params.clauses.clone();
    clauses.extend(partition_clauses);
    if let Some(dag_id) = filter {
        clauses.push(clause(
            "dr.dag_id = ?",
            vec![Bind::Text(dag_id.to_string())],
        ));
    }
    if let Some(readable) = readable_dags {
        clauses.push(clause(
            "dr.dag_id = any(?)",
            vec![Bind::Texts(readable.iter().cloned().collect())],
        ));
    }
    let columns = run_sort_columns(&params.list.order)?;

    if let Some(raw_cursor) = params.list.cursor.as_deref() {
        let page_limit = params.list.limit;
        let (base_where, base_binds) = render(clauses.clone());
        let mut query_clauses = clauses;
        let mut backward = false;
        if !raw_cursor.is_empty() {
            let (token, is_backward) = cursor::parse_cursor(raw_cursor);
            backward = is_backward;
            let values = cursor::decode_cursor(token)?;
            let predicate = cursor::keyset_clause(&columns, &values, backward)?;
            query_clauses.push(predicate);
        }
        let (query_where, query_binds) = render(query_clauses);
        let order = cursor::order_sql(&columns, backward);
        let sql = format!(
            "{RUN_LIST_SELECT} {query_where}\n        order by {order}\n        limit ${}",
            query_binds.len() + 1
        );
        let mut rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &query_binds)
            .bind(page_limit + 1)
            .fetch_all(pool)
            .await?;
        let has_more = rows.len() as i64 > page_limit;
        rows.truncate(page_limit as usize);
        if backward {
            rows.reverse();
        }
        let (has_prev, has_next) = if backward {
            (has_more, true)
        } else {
            (!raw_cursor.is_empty(), has_more)
        };
        let next_cursor = if has_next && !rows.is_empty() {
            let last = rows.last().expect("rows is not empty");
            Some(encode_run_cursor(last, &columns)?)
        } else {
            None
        };
        let previous_cursor = if has_prev && !rows.is_empty() {
            let first = rows.first().expect("rows is not empty");
            Some(cursor::make_backward_cursor(&encode_run_cursor(
                first, &columns,
            )?))
        } else {
            None
        };
        let dag_runs = load_runs(pool, &rows).await?;
        let count_sql = format!(
            "select count(*) from (select 1 from dag_run dr{base_where} limit {EXACT_COUNT_LIMIT}) bounded"
        );
        let total_entries: i64 = bind_all_scalar(
            sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)),
            &base_binds,
        )
        .fetch_one(pool)
        .await?;
        return Ok(DagRunCollection {
            dag_runs,
            total_entries,
            total_entries_limit: Some(EXACT_COUNT_LIMIT),
            next_cursor,
            previous_cursor,
        });
    }

    let (where_clause, binds) = render(clauses);
    let count_sql = format!("select count(*) from dag_run dr{where_clause}");
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
            .fetch_one(pool)
            .await?;
    let order = cursor::order_sql(&columns, false);
    let sql = format!(
        "{RUN_LIST_SELECT} {where_clause}\n        order by {order}\n        limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.list.limit)
        .bind(params.list.offset)
        .fetch_all(pool)
        .await?;
    let dag_runs = load_runs(pool, &rows).await?;

    Ok(DagRunCollection {
        dag_runs,
        total_entries,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

pub async fn run(pool: &PgPool, dag_id: &str, run_id: &str) -> Result<Option<DagRun>, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    fetch_run(&mut conn, dag_id, run_id).await
}

/// One run read inside an open transaction (sees uncommitted clear/note writes).
pub async fn run_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<DagRun>, sqlx::Error> {
    fetch_run(tx, dag_id, run_id).await
}

async fn fetch_run(
    conn: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<DagRun>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select dr.run_id, dr.dag_id, dr.logical_date, dr.queued_at, dr.start_date, dr.end_date,
               dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.last_scheduling_decision, dr.run_type, dr.state, dr.triggered_by,
               dr.triggering_user_name, dr.conf, n.content as note, dr.bundle_version,
               dr.partition_key, dr.partition_date,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               bt.team_name as team_name
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
        left join dag_run_note n on n.dag_run_id = dr.id
        where dr.dag_id = $1 and dr.run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(row) = row else { return Ok(None) };
    let mut dag_run = run_from_row(&row)?;
    dag_run.dag_versions = versions_for_conn(conn, dag_id, run_id).await?;
    Ok(Some(dag_run))
}

async fn versions_for_conn(
    conn: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
) -> Result<Vec<DagVersion>, sqlx::Error> {
    let rows = sqlx::query(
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
    .fetch_all(&mut *conn)
    .await?;
    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        versions.push(DagVersion {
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
    crate::bundle_links::fill(&mut *conn, &mut versions).await?;
    Ok(versions)
}

pub async fn dag_runs(
    dag_id: &str,
    params: &DagRunListParams,
) -> Result<DagRunCollection, ApiError> {
    dag_runs_scoped(dag_id, params, None).await
}

pub async fn dag_runs_scoped(
    dag_id: &str,
    params: &DagRunListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagRunCollection, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    runs_scoped(pool, dag_id, params, readable_dags).await
}

pub async fn dag_run(dag_id: &str, run_id: &str) -> Result<Option<DagRun>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    run(pool, dag_id, run_id)
        .await
        .map_err(|err| err.to_string())
}

/// One line of the experimental `…/dagRuns/{dag_run_id}/wait` NDJSON stream
/// (`services/public/dag_run.py:311-361`): the run state, and the Dag results once it finishes.
pub struct WaitLine {
    pub finished: bool,
    pub text: String,
}

/// `_serialize_response` + `_serialize_xcoms` (`services/public/dag_run.py:315-360`). The result
/// query reads the current attempt (`working_set`, the ORM's default row filter) of every task,
/// keeps the author's Dag results (`dag_result`) unless the caller names tasks, and groups mapped
/// rows into a list.
///
/// shortcut: `validate_result_selection`'s loop guard needs the serialized task-group tree, which
/// this stack does not model; a loop task's result is returned instead of the reference's 409.
async fn wait_results(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<serde_json::Map<String, serde_json::Value>, sqlx::Error> {
    let base = format!(
        r#"
        select ti.task_id, ti.region_id::text as region_id, ti.region_index as map_index, x.value
        from {} x
        join task_instance ti on ti.id = x.task_instance_id
        where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
          and x.key = 'return_value'
    "#,
        airflow_db::xcom::ROWS
    );
    let rows = match result_task_ids {
        Some(ids) => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "{base} and ti.task_id = any($3) order by ti.task_id, ti.region_index"
            )))
            .bind(dag_id)
            .bind(run_id)
            .bind(ids)
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "{base} and x.dag_result is true order by ti.task_id, ti.region_index"
            )))
            .bind(dag_id)
            .bind(run_id)
            .fetch_all(pool)
            .await?
        }
    };

    let mut results = serde_json::Map::new();
    let mut index = 0;
    while index < rows.len() {
        let task_id: String = rows[index].try_get("task_id")?;
        let start = index;
        while index < rows.len() && rows[index].try_get::<String, _>("task_id")? == task_id {
            index += 1;
        }
        let group = &rows[start..index];
        let map_indexes = group
            .iter()
            .map(|row| row.try_get::<i32, _>("map_index"))
            .collect::<Result<Vec<_>, _>>()?;
        let regions = group
            .iter()
            .map(|row| row.try_get::<Option<String>, _>("region_id"))
            .collect::<Result<Vec<_>, _>>()?;
        let distinct_regions: std::collections::HashSet<_> = regions.iter().collect();
        if distinct_regions.len() > 1
            || (group.len() > 1 && map_indexes.iter().any(|value| *value < 0))
        {
            // The reference raises `Ambiguous current producers` (a 500); flat map indices cannot
            // produce it here, so the task is left out rather than failing the whole stream.
            continue;
        }
        let value = if group.len() == 1 && map_indexes[0] < 0 {
            rows[start].try_get("value")?
        } else {
            serde_json::Value::Array(
                group
                    .iter()
                    .map(|row| row.try_get("value"))
                    .collect::<Result<Vec<_>, _>>()?,
            )
        };
        results.insert(task_id, value);
    }
    Ok(results)
}

async fn wait_line_at(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<Option<WaitLine>, sqlx::Error> {
    let state: Option<String> =
        sqlx::query_scalar("select state from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    let Some(state) = state else { return Ok(None) };
    // `State.finished_dr_states` (`utils/state.py:148`).
    let finished = matches!(state.as_str(), "success" | "failed");
    let mut response = serde_json::Map::new();
    response.insert("state".to_string(), serde_json::Value::String(state));
    if finished && result_task_ids.is_none_or(|ids| !ids.is_empty()) {
        let found = wait_results(pool, dag_id, run_id, result_task_ids).await?;
        if !found.is_empty() {
            response.insert("results".to_string(), serde_json::Value::Object(found));
        }
    }
    Ok(Some(WaitLine {
        finished,
        text: airflow_daghash::python_json(&serde_json::Value::Object(response)),
    }))
}

/// `GET …/dagRuns/{dag_run_id}/wait`: one poll. `Ok(None)` when the run does not exist.
pub async fn wait_line(
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<Option<WaitLine>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    wait_line_at(pool, dag_id, run_id, result_task_ids)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_runs_drop_the_dag_filter() {
        assert_eq!(dag_filter("canary"), Some("canary"));
        assert_eq!(dag_filter("~"), None);
    }

    #[test]
    fn order_allow_list_and_alias() {
        assert!(parse_run_params("order_by=dag_run_id").is_ok());
        assert!(parse_run_params("order_by=duration").is_ok());
        assert!(parse_run_params("order_by=nope").is_err());
    }

    #[test]
    fn duration_orders_by_the_model_expression() {
        let params = parse_run_params("order_by=duration").expect("allowed");
        let columns = run_sort_columns(&params.list.order).expect("valid");
        assert_eq!(
            cursor::order_sql(&columns, false),
            "extract(epoch from dr.end_date - dr.start_date) asc, dr.id asc"
        );
        let params = parse_run_params("order_by=-dag_run_id").expect("allowed");
        let columns = run_sort_columns(&params.list.order).expect("valid");
        assert_eq!(
            cursor::order_sql(&columns, false),
            "dr.run_id desc, dr.id desc"
        );
    }

    #[test]
    fn ordering_is_repeatable_and_appends_the_primary_key() {
        let params = parse_run_params("order_by=state&order_by=-run_id").expect("allowed");
        let columns = run_sort_columns(&params.list.order).expect("valid");
        assert_eq!(
            cursor::order_sql(&columns, false),
            "dr.state asc, dr.run_id desc, dr.id asc"
        );

        let params = parse_run_params("order_by=-id").expect("allowed");
        let columns = run_sort_columns(&params.list.order).expect("valid");
        assert_eq!(columns.len(), 1);
        assert_eq!(cursor::order_sql(&columns, false), "dr.id desc");

        let err = parse_run_params("order_by=dag_id,-dag_id").expect_err("not comma separated");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'dag_id,-dag_id' is disallowed or the attribute does not exist on the model"}"#
        );

        let params = parse_run_params("order_by=--dag_id").expect("all leading dashes strip");
        assert_eq!(params.list.order, vec![("dag_id".to_string(), true)]);
    }

    #[test]
    fn too_many_order_terms_are_a_400_with_the_python_repr() {
        let query = (0..=crate::dag_list::MAX_ORDER_BY)
            .map(|_| "order_by=id")
            .collect::<Vec<_>>()
            .join("&");
        let err = parse_run_params(&query).expect_err("too many");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with more than 10 parameters is not allowed. Provided: ['id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id']"}"#
        );
    }

    #[test]
    fn cursor_is_accepted_and_takes_the_last_value() {
        let params = parse_run_params("order_by=id&cursor=").expect("empty cursor");
        assert_eq!(params.list.cursor.as_deref(), Some(""));
        let params = parse_run_params("cursor=a&cursor=b").expect("last wins");
        assert_eq!(params.list.cursor.as_deref(), Some("b"));
        let params = parse_run_params("").expect("absent");
        assert_eq!(params.list.cursor, None);
    }

    #[test]
    fn repeated_states_are_any_equal() {
        let params =
            parse_run_params("state=failed&state=success").expect("the enum values are valid");
        assert_eq!(params.clauses.len(), 1);
        assert_eq!(params.clauses[0].sql, "dr.state = any(?)");
        assert_eq!(
            params.clauses[0].binds,
            vec![Bind::Texts(vec!["failed".into(), "success".into()])]
        );
    }

    #[test]
    fn a_none_state_matches_the_null_column() {
        let params = parse_run_params("state=none").expect("none is valid");
        assert_eq!(params.clauses[0].sql, "dr.state is null");
        assert!(params.clauses[0].binds.is_empty());

        let params = parse_run_params("state=failed&state=none").expect("mixed");
        assert_eq!(
            params.clauses[0].sql,
            "(dr.state is null or dr.state = any(?))"
        );
        assert_eq!(
            params.clauses[0].binds,
            vec![Bind::Texts(vec!["failed".into()])]
        );
    }

    #[test]
    fn invalid_query_parameters_are_all_listed_in_declaration_order() {
        let err = parse_run_params("logical_date_lte=nope&limit=-1&run_after_gte=bad&offset=x")
            .expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&serde_json::Value> = detail.iter().map(|error| &error["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &serde_json::json!("limit"),
                &serde_json::json!("offset"),
                &serde_json::json!("run_after_gte"),
                &serde_json::json!("logical_date_lte"),
            ]
        );
        assert_eq!(detail[2]["ctx"]["error"], "input is too short");
    }

    #[test]
    fn transform_errors_short_circuit_pydantic_errors() {
        let err = parse_run_params("run_type=bogus&state=bogus&limit=-1&order_by=nope")
            .expect_err("invalid");
        assert_eq!(
            err.body(),
            r#"{"detail":"Invalid value for run type. Valid values are backfill, scheduled, manual, operator_triggered, asset_triggered, asset_materialization"}"#
        );
        let err = parse_run_params("state=bogus&limit=-1").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("Invalid value for state."));
    }

    #[test]
    fn an_invalid_state_is_the_route_422_message() {
        let err = parse_run_params("state=no_status").expect_err("not a DagRunState");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":"Invalid value for state. Valid values are queued, running, success, failed"}"#
        );
    }

    #[test]
    fn run_type_is_a_repeated_enum_filter() {
        let params = parse_run_params("run_type=manual&run_type=backfill").expect("valid");
        assert_eq!(params.clauses[0].sql, "dr.run_type = any(?)");
        assert_eq!(
            params.clauses[0].binds,
            vec![Bind::Texts(vec!["manual".into(), "backfill".into()])]
        );
        assert_eq!(
            parse_run_params("run_type=nope")
                .expect_err("invalid")
                .status(),
            422
        );
    }

    #[test]
    fn date_ranges_follow_the_nullable_range_filter() {
        let params = parse_run_params(
            "run_after_gte=2026-11-27T00:00:00Z&start_date_lte=2026-12-01&end_date_gt=2026-12-02T00:00:00Z",
        )
        .expect("valid");
        let sql: Vec<&str> = params
            .clauses
            .iter()
            .map(|clause| clause.sql.as_str())
            .collect();
        assert_eq!(
            sql,
            vec![
                "dr.run_after >= ?",
                "(dr.start_date <= ? or (dr.start_date is null and now() <= ?))",
                "(dr.end_date > ? or (dr.end_date is null))",
            ]
        );

        let params = parse_run_params("start_date_gte=2026-12-01T00:00:00Z").expect("valid");
        assert_eq!(
            params.clauses[0].sql,
            "(dr.start_date >= ? or (dr.start_date is null and dr.end_date is null))"
        );
    }

    #[test]
    fn every_declared_filter_key_produces_a_clause() {
        let samples = [
            ("state", "failed"),
            ("run_type", "manual"),
            ("run_after_gte", "2026-12-01T00:00:00Z"),
            ("run_after_gt", "2026-12-01T00:00:00Z"),
            ("run_after_lte", "2026-12-01T00:00:00Z"),
            ("run_after_lt", "2026-12-01T00:00:00Z"),
            ("logical_date_gte", "2026-12-01T00:00:00Z"),
            ("logical_date_gt", "2026-12-01T00:00:00Z"),
            ("logical_date_lte", "2026-12-01T00:00:00Z"),
            ("logical_date_lt", "2026-12-01T00:00:00Z"),
            ("start_date_gte", "2026-12-01T00:00:00Z"),
            ("start_date_gt", "2026-12-01T00:00:00Z"),
            ("start_date_lte", "2026-12-01T00:00:00Z"),
            ("start_date_lt", "2026-12-01T00:00:00Z"),
            ("end_date_gte", "2026-12-01T00:00:00Z"),
            ("end_date_gt", "2026-12-01T00:00:00Z"),
            ("end_date_lte", "2026-12-01T00:00:00Z"),
            ("end_date_lt", "2026-12-01T00:00:00Z"),
            ("duration_gte", "1"),
            ("duration_gt", "1"),
            ("duration_lte", "1"),
            ("duration_lt", "1"),
            ("updated_at_gte", "2026-12-01T00:00:00Z"),
            ("updated_at_gt", "2026-12-01T00:00:00Z"),
            ("updated_at_lte", "2026-12-01T00:00:00Z"),
            ("updated_at_lt", "2026-12-01T00:00:00Z"),
            ("conf_contains", "a"),
            ("dag_version", "1"),
            ("bundle_version", "v1"),
            ("teams", "team_a"),
            ("tags", "canary"),
            ("run_id_pattern", "r"),
            ("run_id_prefix_pattern", "r"),
            ("triggering_user_name_pattern", "u"),
            ("triggering_user_name_prefix_pattern", "u"),
            ("dag_id_pattern", "c"),
            ("dag_id_prefix_pattern", "c"),
            ("partition_key_pattern", "p"),
            ("partition_key_prefix_pattern", "p"),
            ("consuming_asset_pattern", "a"),
        ];
        // limit/offset/order_by/cursor, tags_match_mode (a mode) and partition_date_* (stored
        // for the timetable window) are the declared keys that do not add a clause on their own.
        assert_eq!(samples.len(), APPLIED_KEYS.len() - 7);
        for (key, value) in samples {
            let params = parse_run_params(&format!("{key}={value}")).expect("valid");
            assert_eq!(
                params.clauses.len(),
                1,
                "{key} was declared but not applied"
            );
        }
        let dates = parse_run_params("partition_date_gte=2026-12-01&partition_date_lte=2026-12-02")
            .expect("valid");
        assert_eq!(
            dates.partition_date_gte,
            Some(chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap())
        );
        assert_eq!(
            dates.partition_date_lte,
            Some(chrono::NaiveDate::from_ymd_opt(2026, 12, 2).unwrap())
        );
    }

    #[test]
    fn unknown_keys_are_ignored_and_new_filters_validate_like_pydantic() {
        let params = parse_run_params("fields=0&unknown=1&limit=2").expect("ignored");
        assert!(params.clauses.is_empty());
        assert_eq!(params.list.limit, 2);

        let err = parse_run_params("dag_version=x&tags_match_mode=nope&partition_date_gte=bad")
            .expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).unwrap();
        let detail = body["detail"].as_array().unwrap();
        assert_eq!(
            detail[0]["loc"],
            serde_json::json!(["query", "dag_version", 0])
        );
        assert_eq!(
            detail[1]["loc"],
            serde_json::json!(["query", "tags_match_mode"])
        );
        assert_eq!(detail[1]["type"], "literal_error");
        assert_eq!(
            detail[2]["loc"],
            serde_json::json!(["query", "partition_date_gte"])
        );
        assert_eq!(detail[2]["type"], "date_from_datetime_parsing");

        let err = parse_run_params("partition_date_gte=2026-12-01T12:00:00").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("date_from_datetime_inexact"));
    }

    #[test]
    fn literal_patterns_keep_the_pipe_as_part_of_the_term() {
        let params = parse_run_params("partition_key_pattern=a|b&partition_key_prefix_pattern=x|y")
            .expect("valid");
        assert_eq!(params.clauses[0].sql, "dr.partition_key ilike ?");
        assert_eq!(params.clauses[0].binds, vec![Bind::Text("%a|b%".into())]);
        assert_eq!(
            params.clauses[1].sql,
            "dr.partition_key >= ? and dr.partition_key < ? and substr(dr.partition_key, 1, ?) = ?"
        );
    }

    #[test]
    fn empty_envelope_shape() {
        let body = DagRunCollection {
            dag_runs: Vec::new(),
            total_entries: 0,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"dag_runs":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}"#
        );
    }
}

#[derive(Debug)]
pub enum DeleteRunError {
    NotFound,
    NotMutable(String),
    Database(sqlx::Error),
}

impl From<sqlx::Error> for DeleteRunError {
    fn from(err: sqlx::Error) -> Self {
        DeleteRunError::Database(err)
    }
}

/// `delete_dag_run` (`routes/public/dag_run.py:174-193`): a run in `queued`/`success`/`failed`
/// may be deleted; the `task_instance` FK cascades the run's instances.
pub async fn delete_run(dag_id: &str, run_id: &str) -> Result<(), DeleteRunError> {
    let pool = airflow_db::pool().await.ok_or(DeleteRunError::NotFound)?;
    // The state is checked by the delete itself: a run that started again meanwhile stays.
    if delete_finished_run(pool, dag_id, run_id).await? {
        return Ok(());
    }
    let state: Option<String> =
        sqlx::query_scalar("select state from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    match state {
        Some(state) => Err(DeleteRunError::NotMutable(state)),
        None => Err(DeleteRunError::NotFound),
    }
}

/// Deletes the run only while it is in a state the API may delete.
pub(crate) async fn delete_finished_run(
    executor: impl sqlx::PgExecutor<'_>,
    dag_id: &str,
    run_id: &str,
) -> Result<bool, sqlx::Error> {
    let deleted = sqlx::query(
        "delete from dag_run where dag_id = $1 and run_id = $2 \
         and state in ('queued', 'success', 'failed')",
    )
    .bind(dag_id)
    .bind(run_id)
    .execute(executor)
    .await?
    .rows_affected();
    Ok(deleted == 1)
}
