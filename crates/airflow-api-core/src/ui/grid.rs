//! The native `/ui/grid/*` endpoints: runs, structure and the NDJSON TI summaries.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/grid.py:100-624`,
//! `core_api/services/ui/grid.py:41-315` and `core_api/services/ui/task_group.py:80-189`
//! (Apache Airflow 3.4.0).
//!
//! Faithfulness notes:
//! - `get_grid_runs` over-fetches only on the client (`limit + 1`); the endpoint returns exactly
//!   `limit` rows. `duration` is `(end_date ?? now) - start_date` in seconds and 0 without a
//!   start date.
//! - The run's `dag_versions` are the distinct versions across every attempt of its task
//!   instances, sorted by id (`models/dagrun.py` 3.4.1).
//! - `get_dag_structure` starts from the latest serialized Dag and merges the trees of every
//!   other Dag version that ran in the selected runs; a node already present keeps the latest
//!   structure and only gains children (`_merge_node_dicts`).
//! - The NDJSON stream is one `GridTISummaries` object per run, in the requested run order, and
//!   is not buffered by this module: [`grid_ti_summaries_for_run`] computes one line so a raw
//!   axum route can write and flush each run (MAP open question 7). [`ndjson_body`] is the
//!   buffered helper used by tests.
//! - Loop coordinates come from `dynamic_region`; this port has no loop scheduling yet, so
//!   `latest_region_id`/`latest_region_index` stay null and `loop_iterations_count` is omitted.
//!   This is a named stand-in for the loop family, never a silent drop.
//! - `partial_subset` supports a task root and its upstream/downstream tasks; a group root keeps
//!   its subtree. Depth is honoured.
//!
//! shortcut: the latest Dag's `timetable.run_ordering` is not stored in this port, so an absent
//! `order_by` falls back to `run_after desc, id desc` (the UI always sends `-run_after`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use airflow_dags::bundle_links::BundleLinks;
use airflow_dags::dag_list::{ListError, ListParams, parse_params_with};
use airflow_ui_api::dto::grid::{
    GridNode, GridRun, GridRunVersion, GridTISummaries, GridTaskInstanceSummary, SetupTeardownType,
};
use airflow_ui_api::query::parse_bool;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};

use crate::error::ApiError;

/// Default `QueryLimit` (`parameters/base.py:47`).
pub const DEFAULT_PAGE_SIZE: i64 = 50;
/// `QueryLimit` ceiling (`parameters/base.py:116-117`).
pub const MAX_PAGE_SIZE: i64 = 100;
/// `SortParam` allow-list for both grid routes.
pub const GRID_ORDER_FIELDS: [&str; 4] = ["run_after", "logical_date", "start_date", "end_date"];
/// Every query key the native grid parses.
pub const GRID_QUERY_KEYS: [&str; 19] = [
    "limit",
    "offset",
    "order_by",
    "run_after_gte",
    "run_after_gt",
    "run_after_lte",
    "run_after_lt",
    "run_type",
    "state",
    "triggering_user",
    "triggering_user_prefix",
    "run_id_pattern",
    "run_id_prefix_pattern",
    "include_upstream",
    "include_downstream",
    "depth",
    "root",
    "latest_run_id",
    "dag_run_id",
];

const RUN_STATES: [&str; 4] = ["queued", "running", "success", "failed"];
const RUN_TYPES: [&str; 6] = [
    "backfill",
    "scheduled",
    "manual",
    "operator_triggered",
    "asset_triggered",
    "asset_materialization",
];

/// One parsed `/ui/grid/runs` or `/ui/grid/structure` query.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct GridQuery {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(String, bool)>,
    pub run_after_gte: Option<DateTime<Utc>>,
    pub run_after_gt: Option<DateTime<Utc>>,
    pub run_after_lte: Option<DateTime<Utc>>,
    pub run_after_lt: Option<DateTime<Utc>>,
    pub states: Vec<String>,
    pub run_types: Vec<String>,
    pub triggering_user: Option<String>,
    pub triggering_user_prefix: Option<String>,
    pub run_id_pattern: Option<String>,
    pub run_id_prefix_pattern: Option<String>,
    pub include_upstream: bool,
    pub include_downstream: bool,
    pub depth: Option<i64>,
    pub root: Option<String>,
}

impl GridQuery {
    /// Parses the FastAPI query contract: limit is clamped to 100, negatives are 422, repeated
    /// `state`/`run_type` are ORed, and the pattern keys are case-insensitive substrings or
    /// case-sensitive prefixes.
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let ListParams {
            limit,
            offset,
            order,
            filters,
            ..
        } = parse_params_with(query, &GRID_ORDER_FIELDS, &GRID_QUERY_KEYS).map_err(list_error)?;
        let mut parsed = Self {
            limit,
            offset,
            order,
            ..Self::default()
        };
        for (key, value) in filters {
            match key.as_str() {
                "run_after_gte" => parsed.run_after_gte = Some(parse_datetime(&key, &value)?),
                "run_after_gt" => parsed.run_after_gt = Some(parse_datetime(&key, &value)?),
                "run_after_lte" => parsed.run_after_lte = Some(parse_datetime(&key, &value)?),
                "run_after_lt" => parsed.run_after_lt = Some(parse_datetime(&key, &value)?),
                "state" => {
                    if value != "none" && !RUN_STATES.contains(&value.as_str()) {
                        return Err(ApiError::Invalid {
                            field: key,
                            input: value,
                            message:
                                "Input should be 'queued', 'running', 'success', 'failed' or 'none'"
                                    .to_string(),
                            kind: "enum",
                        });
                    }
                    parsed.states.push(value);
                }
                "run_type" => {
                    if value != "none" && !RUN_TYPES.contains(&value.as_str()) {
                        return Err(ApiError::Invalid {
                            field: key,
                            input: value,
                            message: format!("Input should be one of {}", RUN_TYPES.join(", ")),
                            kind: "enum",
                        });
                    }
                    parsed.run_types.push(value);
                }
                "triggering_user" => parsed.triggering_user = Some(value),
                "triggering_user_prefix" => parsed.triggering_user_prefix = Some(value),
                "run_id_pattern" => parsed.run_id_pattern = Some(value),
                "run_id_prefix_pattern" => parsed.run_id_prefix_pattern = Some(value),
                "include_upstream" => {
                    parsed.include_upstream = bool_value(&key, &value)?;
                }
                "include_downstream" => {
                    parsed.include_downstream = bool_value(&key, &value)?;
                }
                "depth" => {
                    parsed.depth = Some(value.parse::<i64>().map_err(|_| ApiError::Invalid {
                        field: key,
                        input: value,
                        message: "Input should be a valid integer".to_string(),
                        kind: "int_parsing",
                    })?);
                }
                "root" => parsed.root = Some(value),
                // Consumed by the pagination helper, not the SQL; accepted here so a shared
                // query string stays parseable.
                "latest_run_id" | "dag_run_id" => {}
                other => return Err(ApiError::Unsupported(other.to_string())),
            }
        }
        Ok(parsed)
    }

    /// The effective SQL ordering for the runs select.
    pub fn sql_order(&self) -> String {
        if self.order.is_empty() {
            return "dr.run_after desc, dr.id desc".to_string();
        }
        self.order
            .iter()
            .map(|(field, descending)| {
                format!("dr.{field} {}", if *descending { "desc" } else { "asc" })
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn list_error(error: ListError) -> ApiError {
    match error {
        ListError::Invalid {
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
        ListError::InvalidMany(errors) => crate::error::first_query_error(errors),
        ListError::Message(message) => ApiError::BadRequest(message),
        ListError::TooMany(values) => {
            ApiError::BadRequest(airflow_dags::dag_list::ordering_too_many_detail(&values))
        }
        other => ApiError::BadRequest(other.body()),
    }
}

fn bool_value(field: &str, value: &str) -> Result<bool, ApiError> {
    parse_bool(value).ok_or_else(|| ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid boolean".to_string(),
        kind: "bool_parsing",
    })
}

fn parse_datetime(field: &str, value: &str) -> Result<DateTime<Utc>, ApiError> {
    if let Ok(datetime) = DateTime::parse_from_rfc3339(value) {
        return Ok(datetime.with_timezone(&Utc));
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        && let Some(datetime) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(datetime.and_utc());
    }
    Err(ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid datetime or date, invalid character in year".to_string(),
        kind: "datetime_from_date_parsing",
    })
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|datetime| {
        let base = datetime.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = datetime.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

fn enum_value(raw: &str) -> String {
    match raw {
        "BACKFILL_JOB" => "backfill".to_string(),
        other => other.to_lowercase(),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Texts(Vec<String>),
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

/// Number the `?` placeholders from the running bind position.
fn render(clauses: Vec<Clause>) -> (String, Vec<Bind>) {
    let mut sql = String::from(" where true");
    let mut binds = Vec::new();
    for clause in clauses {
        sql.push_str(" and (");
        let mut piece = clause.sql;
        for bind in clause.binds {
            piece = piece.replacen('?', &format!("${}", binds.len() + 1), 1);
            binds.push(bind);
        }
        sql.push_str(&piece);
        sql.push(')');
    }
    (sql, binds)
}

fn bind_all<'q>(
    mut query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    for bind in binds {
        query = match bind {
            Bind::Text(value) => query.bind(value.clone()),
            Bind::Texts(values) => query.bind(values.clone()),
            Bind::Timestamp(value) => query.bind(*value),
        };
    }
    query
}

fn filters(query: &GridQuery) -> Vec<Clause> {
    let mut clauses = Vec::new();
    if let Some(value) = query.run_after_gte {
        clauses.push(clause("dr.run_after >= ?", vec![Bind::Timestamp(value)]));
    }
    if let Some(value) = query.run_after_gt {
        clauses.push(clause("dr.run_after > ?", vec![Bind::Timestamp(value)]));
    }
    if let Some(value) = query.run_after_lte {
        clauses.push(clause("dr.run_after <= ?", vec![Bind::Timestamp(value)]));
    }
    if let Some(value) = query.run_after_lt {
        clauses.push(clause("dr.run_after < ?", vec![Bind::Timestamp(value)]));
    }
    if !query.states.is_empty() {
        let mut null = false;
        let mut values = Vec::new();
        for state in &query.states {
            if state == "none" {
                null = true;
            } else {
                values.push(state.clone());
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
    if !query.run_types.is_empty() {
        let mut null = false;
        let mut values = Vec::new();
        for run_type in &query.run_types {
            if run_type == "none" {
                null = true;
            } else {
                values.push(run_type.clone());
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
    if let Some(value) = &query.triggering_user {
        clauses.push(clause(
            "coalesce(dr.triggering_user_name, '') ilike ?",
            vec![Bind::Text(format!("%{value}%"))],
        ));
    }
    if let Some(value) = &query.triggering_user_prefix {
        clauses.push(clause(
            "coalesce(dr.triggering_user_name, '') like ?",
            vec![Bind::Text(format!("{value}%"))],
        ));
    }
    if let Some(value) = &query.run_id_pattern {
        clauses.push(clause(
            "dr.run_id ilike ?",
            vec![Bind::Text(format!("%{value}%"))],
        ));
    }
    if let Some(value) = &query.run_id_prefix_pattern {
        clauses.push(clause(
            "dr.run_id like ?",
            vec![Bind::Text(format!("{value}%"))],
        ));
    }
    clauses
}

async fn selected_runs(
    pool: &PgPool,
    dag_id: &str,
    query: &GridQuery,
) -> Result<Vec<(i32, String)>, ApiError> {
    let mut clauses = filters(query);
    clauses.push(clause(
        "dr.dag_id = ?",
        vec![Bind::Text(dag_id.to_string())],
    ));
    let (where_clause, binds) = render(clauses);
    let sql = format!(
        "select dr.id, dr.run_id from dag_run dr{where_clause} order by {} limit ${} offset ${}",
        query.sql_order(),
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(query.limit)
        .bind(query.offset)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    rows.iter()
        .map(|row| {
            Ok((
                row.try_get::<i32, _>("id").map_err(internal)?,
                row.try_get::<String, _>("run_id").map_err(internal)?,
            ))
        })
        .collect()
}

/// `GET /ui/grid/runs/{dag_id}` (`routes/ui/grid.py:276-420`).
pub async fn grid_runs(
    pool: &PgPool,
    dag_id: &str,
    query: &GridQuery,
) -> Result<Vec<GridRun>, ApiError> {
    if query.order.is_empty() && !airflow_dags::dag_exists::serialized_dag_exists(dag_id).await? {
        return Err(dag_not_found(dag_id));
    }
    let mut clauses = filters(query);
    clauses.push(clause(
        "dr.dag_id = ?",
        vec![Bind::Text(dag_id.to_string())],
    ));
    let (where_clause, binds) = render(clauses);
    let sql = format!(
        r#"
        select dr.dag_id, dr.run_id, dr.queued_at, dr.start_date, dr.end_date, dr.run_after,
               dr.state, dr.run_type, dr.bundle_version,
               exists (
                   select 1 from deadline dl where dl.dagrun_id = dr.id and dl.missed
               ) as has_missed_deadline,
               exists (
                   select 1 from dag_run_note n where n.dag_run_id = dr.id and n.content is not null
               ) as has_note
        from dag_run dr
        {where_clause}
        order by {}
        limit ${} offset ${}
        "#,
        query.sql_order(),
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(query.limit)
        .bind(query.offset)
        .fetch_all(pool)
        .await
        .map_err(internal)?;

    let run_ids: Vec<String> = rows
        .iter()
        .map(|row| row.try_get("run_id").map_err(internal))
        .collect::<Result<_, _>>()?;
    let versions = run_versions(pool, dag_id, &run_ids).await?;
    let now = Utc::now();
    let mut runs = Vec::with_capacity(rows.len());
    for row in &rows {
        let run_id: String = row.try_get("run_id").map_err(internal)?;
        let start: Option<DateTime<Utc>> = row.try_get("start_date").map_err(internal)?;
        let end: Option<DateTime<Utc>> = row.try_get("end_date").map_err(internal)?;
        let duration = start.map_or(0.0, |start| {
            (end.unwrap_or(now) - start).num_seconds() as f64
        });
        runs.push(GridRun {
            dag_id: row.try_get("dag_id").map_err(internal)?,
            run_id: run_id.clone(),
            queued_at: isoformat_z(row.try_get("queued_at").map_err(internal)?),
            start_date: isoformat_z(start),
            end_date: isoformat_z(end),
            run_after: isoformat_z(
                row.try_get::<Option<DateTime<Utc>>, _>("run_after")
                    .map_err(internal)?,
            )
            .unwrap_or_default(),
            state: row
                .try_get::<Option<String>, _>("state")
                .map_err(internal)?
                .map(|state| enum_value(&state)),
            run_type: enum_value(&row.try_get::<String, _>("run_type").map_err(internal)?),
            dag_versions: versions.get(&run_id).cloned().unwrap_or_default(),
            has_missed_deadline: row.try_get("has_missed_deadline").map_err(internal)?,
            has_note: row.try_get("has_note").map_err(internal)?,
            duration,
        });
    }
    Ok(runs)
}

async fn run_versions(
    pool: &PgPool,
    dag_id: &str,
    run_ids: &[String],
) -> Result<HashMap<String, Vec<GridRunVersion>>, ApiError> {
    if run_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut by_run: HashMap<String, Vec<GridRunVersion>> = HashMap::new();
    // Airflow 3.4.1 `DagRun.dag_versions`: distinct versions across every attempt of each run's
    // task instances, including bundle-versioned runs.
    let ti_rows = sqlx::query(
        r#"
        select distinct ti.run_id, v.id::text as id, v.version_number, v.dag_id, v.bundle_name,
               v.bundle_version, v.created_at,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from task_instance ti
        join dag_version v on v.id = ti.dag_version_id
        join dag d on d.dag_id = v.dag_id
        where ti.dag_id = $1 and ti.run_id = any($2)
        order by ti.run_id, v.id::text
        "#,
    )
    .bind(dag_id)
    .bind(run_ids)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let names = ti_rows
        .iter()
        .map(|row| row.try_get::<Option<&str>, _>("bundle_name"))
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?
        .into_iter()
        .flatten()
        .collect();
    let links = BundleLinks::load(pool, names).await.map_err(internal)?;
    for row in &ti_rows {
        let run_id: String = row.try_get("run_id").map_err(internal)?;
        let mut version = version_from_row(row)?;
        version.bundle_url = links
            .url(
                version.bundle_name.as_deref(),
                version.bundle_version.as_deref(),
            )
            .await
            .map_err(internal)?;
        by_run.entry(run_id).or_default().push(version);
    }
    Ok(by_run)
}

fn version_from_row(row: &PgRow) -> Result<GridRunVersion, ApiError> {
    Ok(GridRunVersion {
        id: row.try_get("id").map_err(internal)?,
        version_number: row.try_get("version_number").map_err(internal)?,
        dag_id: row.try_get("dag_id").map_err(internal)?,
        bundle_name: row.try_get("bundle_name").map_err(internal)?,
        bundle_version: row.try_get("bundle_version").map_err(internal)?,
        created_at: isoformat_z(row.try_get("created_at").map_err(internal)?).unwrap_or_default(),
        dag_display_name: row.try_get("dag_display_name").map_err(internal)?,
        // Set by the caller from the bundle's URL template.
        bundle_url: None,
    })
}

fn internal(error: sqlx::Error) -> ApiError {
    ApiError::Internal(error.to_string())
}

async fn latest_serialized(
    pool: &PgPool,
    dag_id: &str,
) -> Result<Option<(String, Value)>, ApiError> {
    let row = sqlx::query(
        "select id::text as id, data->'dag' as dag, data_compressed from serialized_dag \
         where dag_id = $1 order by created_at desc, id desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    row.map(|row| {
        Ok((
            row.try_get("id").map_err(internal)?,
            airflow_db::serialized_row_dag(&row).map_err(internal)?,
        ))
    })
    .transpose()
}

async fn serialized_for_version(
    pool: &PgPool,
    dag_version_id: &str,
) -> Result<Option<Value>, ApiError> {
    let row = sqlx::query(
        "select data->'dag' as dag, data_compressed from serialized_dag \
         where dag_version_id = $1::uuid limit 1",
    )
    .bind(dag_version_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    row.as_ref()
        .map(airflow_db::serialized_row_dag)
        .transpose()
        .map_err(internal)
}

fn dag_not_found(dag_id: &str) -> ApiError {
    ApiError::Response {
        status: 404,
        message: format!("Dag with id {dag_id} was not found"),
    }
}

/// `GET /ui/grid/structure/{dag_id}` (`routes/ui/grid.py:100-274`).
pub async fn grid_structure(
    pool: &PgPool,
    dag_id: &str,
    query: &GridQuery,
) -> Result<Vec<GridNode>, ApiError> {
    let Some((latest_id, latest_dag)) = latest_serialized(pool, dag_id).await? else {
        return Err(dag_not_found(dag_id));
    };
    let order = airflow_config::get("api", "grid_view_sorting_order")
        .unwrap_or_else(|| "topological".to_string());
    let metas = task_metas(&latest_dag);
    let mut nodes = build_tree(&latest_dag, &metas, &order);
    if let Some(root) = &query.root {
        let keep = subset_ids(&nodes, &metas, root, query);
        nodes = subset_tree(nodes, &keep);
    }

    let run_ids = selected_runs(pool, dag_id, query).await?;
    if run_ids.is_empty() {
        return Ok(nodes);
    }
    let names: Vec<String> = run_ids.iter().map(|(_, run_id)| run_id.clone()).collect();
    let version_rows = sqlx::query(
        "select distinct ti.dag_version_id::text as id from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = any($2) and ti.dag_version_id is not null",
    )
    .bind(dag_id)
    .bind(&names)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    for row in &version_rows {
        let version_id: String = row.try_get("id").map_err(internal)?;
        if version_id == latest_id {
            continue;
        }
        let Some(dag) = serialized_for_version(pool, &version_id).await? else {
            continue;
        };
        let version_metas = task_metas(&dag);
        let mut version_nodes = build_tree(&dag, &version_metas, &order);
        if let Some(root) = &query.root {
            let keep = subset_ids(&version_nodes, &version_metas, root, query);
            version_nodes = subset_tree(version_nodes, &keep);
        }
        merge_node_dicts(&mut nodes, version_nodes);
    }
    Ok(nodes)
}

/// One nullable-datetime range filter (`NullableDatetimeRangeFilter` in `parameters/range.py`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DateTimeRangeFilter {
    pub gte: Option<DateTime<Utc>>,
    pub gt: Option<DateTime<Utc>>,
    pub lte: Option<DateTime<Utc>>,
    pub lt: Option<DateTime<Utc>>,
}

impl DateTimeRangeFilter {
    /// Whether any bound is set.
    pub fn is_active(&self) -> bool {
        self.gte.is_some() || self.gt.is_some() || self.lte.is_some() || self.lt.is_some()
    }
}

/// The task-instance date filters accepted by `/ui/grid/ti_summaries/{dag_id}`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TiSummaryFilters {
    pub start_date: DateTimeRangeFilter,
    pub end_date: DateTimeRangeFilter,
}

impl TiSummaryFilters {
    /// Whether any bound is set.
    pub fn is_active(&self) -> bool {
        self.start_date.is_active() || self.end_date.is_active()
    }

    /// Parses the eight datetime query params; unrelated keys are ignored and later duplicates win.
    pub fn parse_pairs<I>(pairs: I) -> Result<Self, ApiError>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut filters = Self::default();
        for (key, value) in pairs {
            let parsed = match key.as_str() {
                "start_date_gte" | "start_date_gt" | "start_date_lte" | "start_date_lt"
                | "end_date_gte" | "end_date_gt" | "end_date_lte" | "end_date_lt" => {
                    parse_datetime(&key, &value)?
                }
                _ => continue,
            };
            let target = match key.as_str() {
                "start_date_gte" => &mut filters.start_date.gte,
                "start_date_gt" => &mut filters.start_date.gt,
                "start_date_lte" => &mut filters.start_date.lte,
                "start_date_lt" => &mut filters.start_date.lt,
                "end_date_gte" => &mut filters.end_date.gte,
                "end_date_gt" => &mut filters.end_date.gt,
                "end_date_lte" => &mut filters.end_date.lte,
                _ => &mut filters.end_date.lt,
            };
            *target = Some(parsed);
        }
        Ok(filters)
    }
}

fn push_nullable_datetime_filter(
    clauses: &mut Vec<String>,
    binds: &mut Vec<Bind>,
    column: &str,
    range: &DateTimeRangeFilter,
) {
    if let Some(value) = range.gte {
        binds.push(Bind::Timestamp(value));
        let position = binds.len();
        clauses.push(format!("({column} >= ${position} or {column} is null)"));
    }
    if let Some(value) = range.gt {
        binds.push(Bind::Timestamp(value));
        let position = binds.len();
        clauses.push(format!("({column} > ${position} or {column} is null)"));
    }
    if let Some(value) = range.lte {
        binds.push(Bind::Timestamp(value));
        let lower = binds.len();
        binds.push(Bind::Timestamp(value));
        let now = binds.len();
        clauses.push(format!(
            "({column} <= ${lower} or ({column} is null and now() <= ${now}))"
        ));
    }
    if let Some(value) = range.lt {
        binds.push(Bind::Timestamp(value));
        let lower = binds.len();
        binds.push(Bind::Timestamp(value));
        let now = binds.len();
        clauses.push(format!(
            "({column} < ${lower} or ({column} is null and now() < ${now}))"
        ));
    }
}

/// The filtered/unfiltered `ti_summaries` select and its flat binds.
fn ti_summaries_sql(dag_id: &str, run_id: &str, filters: &TiSummaryFilters) -> (String, Vec<Bind>) {
    let has_date_filter = filters.is_active();
    let mut binds = vec![
        Bind::Text(dag_id.to_string()),
        Bind::Text(run_id.to_string()),
    ];
    let mut clauses = vec![
        "ti.dag_id = $1".to_string(),
        "ti.run_id = $2".to_string(),
        if has_date_filter {
            "(ti.state <> 'up_for_retry' or ti.state is null)".to_string()
        } else {
            "ti.working_set".to_string()
        },
    ];
    if has_date_filter {
        push_nullable_datetime_filter(
            &mut clauses,
            &mut binds,
            "ti.start_date",
            &filters.start_date,
        );
        push_nullable_datetime_filter(&mut clauses, &mut binds, "ti.end_date", &filters.end_date);
    }
    let where_sql = clauses.join(" and ");
    let columns = "ti.task_id, ti.region_id::text as region_id, ti.region_index, ti.state, \
        ti.dag_version_id::text as dag_version_id, ti.retry_at, v.version_number, \
        exists (select 1 from task_instance_note n where n.ti_id = ti.id and n.content is not null) as has_note";
    let from_sql = "from task_instance ti \
        left join dag_version v on v.id = ti.dag_version_id";
    let sql = if has_date_filter {
        format!(
            "select attempts.task_id, attempts.region_id, attempts.region_index, attempts.state, \
             attempts.dag_version_id, attempts.retry_at, attempts.version_number, attempts.has_note, \
             attempts.start_date, attempts.end_date \
             from (select {columns}, \
             min(ti.start_date) over (partition by ti.task_id, ti.region_id, ti.region_index) as start_date, \
             max(ti.end_date) over (partition by ti.task_id, ti.region_id, ti.region_index) as end_date, \
             row_number() over (partition by ti.task_id, ti.region_id, ti.region_index order by ti.try_number desc) as attempt_rank \
             {from_sql} where {where_sql}) attempts \
             where attempts.attempt_rank = 1 order by attempts.task_id"
        )
    } else {
        format!(
            "select {columns}, ti.start_date, ti.end_date {from_sql} where {where_sql} order by ti.task_id"
        )
    };
    (sql, binds)
}

/// The newest serialized Dag version among the run's working-set task instances.
async fn latest_working_version_id(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<String>, ApiError> {
    sqlx::query_scalar(
        r#"
        select ti.dag_version_id::text
        from task_instance ti
        join dag_version v on v.id = ti.dag_version_id
        where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set is true
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)
}

/// Whether the run itself exists (`is_filtered_existing_run`, `common/db/dag_runs.py`).
async fn run_exists(pool: &PgPool, dag_id: &str, run_id: &str) -> Result<bool, ApiError> {
    let found: Option<i32> =
        sqlx::query_scalar("select 1 from dag_run where dag_id = $1 and run_id = $2 limit 1")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .map_err(internal)?;
    Ok(found.is_some())
}

/// `GET /ui/grid/ti_summaries/{dag_id}` for one run: one `GridTISummaries` or `None` when the
/// run has no task instances. A raw route loops the requested `run_ids` and writes
/// [`GridTISummaries::to_ndjson_line`] per result, so the client renders columns progressively.
pub async fn grid_ti_summaries_for_run(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<GridTISummaries>, ApiError> {
    grid_ti_summaries_for_run_filtered(pool, dag_id, run_id, &TiSummaryFilters::default()).await
}

/// The date-filtered `ti_summaries` read: applies `NullableDatetimeRangeFilter` semantics across
/// every attempt, including archived ones, and aggregates each coordinate to one span.
pub async fn grid_ti_summaries_for_run_filtered(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    filters: &TiSummaryFilters,
) -> Result<Option<GridTISummaries>, ApiError> {
    let (sql, binds) = ti_summaries_sql(dag_id, run_id, filters);
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    if rows.is_empty() {
        if filters.is_active() && run_exists(pool, dag_id, run_id).await? {
            return Ok(Some(GridTISummaries {
                run_id: run_id.to_string(),
                dag_id: dag_id.to_string(),
                task_instances: Vec::new(),
            }));
        }
        return Ok(None);
    }

    let mut aggs: BTreeMap<String, GroupAgg> = BTreeMap::new();
    let mut dag_version_id: Option<String> = None;
    for row in &rows {
        let task_id: String = row.try_get("task_id").map_err(internal)?;
        let version: Option<String> = row.try_get("dag_version_id").map_err(internal)?;
        dag_version_id = dag_version_id.or(version);
        let state: Option<String> = row.try_get("state").map_err(internal)?;
        let agg = aggs.entry(task_id).or_default();
        agg.add(
            state.as_deref(),
            row.try_get("start_date").map_err(internal)?,
            row.try_get("end_date").map_err(internal)?,
            row.try_get("version_number").map_err(internal)?,
            row.try_get("has_note").map_err(internal)?,
            row.try_get("retry_at").map_err(internal)?,
        );
    }

    let structure_version_id = latest_working_version_id(pool, dag_id, run_id).await?;
    let dag_version_id = match structure_version_id
        .filter(|id| !id.is_empty())
        .or(dag_version_id)
    {
        Some(id) => id,
        None => oldest_version_id(pool, dag_id).await?.unwrap_or_default(),
    };
    let dag = if dag_version_id.is_empty() {
        None
    } else {
        serialized_for_version(pool, &dag_version_id).await?
    };
    let Some(dag) = dag else {
        // A run with no resolvable serialized Dag still reports its TIs, with task-id labels.
        let mut task_instances = Vec::with_capacity(aggs.len());
        for (task_id, agg) in aggs {
            task_instances.push(summary_for_task(&task_id, &task_id, &agg));
        }
        return Ok(Some(GridTISummaries {
            run_id: run_id.to_string(),
            dag_id: dag_id.to_string(),
            task_instances,
        }));
    };
    let metas = task_metas(&dag);
    let order = airflow_config::get("api", "grid_view_sorting_order")
        .unwrap_or_else(|| "topological".to_string());
    let tree = build_tree(&dag, &metas, &order);
    let mut collected = Vec::new();
    let mut groups = HashSet::new();
    let mut yielded = HashSet::new();
    collect_summaries(
        &tree,
        &aggs,
        &metas,
        &mut collected,
        &mut groups,
        &mut yielded,
    );
    let mut missing: Vec<&String> = aggs.keys().filter(|id| !yielded.contains(*id)).collect();
    missing.sort();
    for task_id in missing {
        let agg = &aggs[task_id];
        collected.push((false, summary_for_task(task_id, task_id, agg)));
    }
    // If a group and a task share an id, the group record wins (`routes/ui/grid.py:580-588`).
    let task_instances = collected
        .into_iter()
        .filter(|(is_group, summary)| *is_group || !groups.contains(&summary.task_id))
        .map(|(_, summary)| summary)
        .collect();
    Ok(Some(GridTISummaries {
        run_id: run_id.to_string(),
        dag_id: dag_id.to_string(),
        task_instances,
    }))
}

/// All requested runs as NDJSON, one line per run (`get_grid_ti_summaries_stream`).
pub async fn grid_ti_summaries(
    pool: &PgPool,
    dag_id: &str,
    run_ids: &[String],
) -> Result<Vec<GridTISummaries>, ApiError> {
    grid_ti_summaries_filtered(pool, dag_id, run_ids, &TiSummaryFilters::default()).await
}

/// Date-filtered NDJSON summaries for all requested runs.
pub async fn grid_ti_summaries_filtered(
    pool: &PgPool,
    dag_id: &str,
    run_ids: &[String],
    filters: &TiSummaryFilters,
) -> Result<Vec<GridTISummaries>, ApiError> {
    let mut summaries = Vec::new();
    for run_id in run_ids {
        if let Some(summary) =
            grid_ti_summaries_for_run_filtered(pool, dag_id, run_id, filters).await?
        {
            summaries.push(summary);
        }
    }
    Ok(summaries)
}

/// Buffered NDJSON body; production streams one line at a time via
/// [`GridTISummaries::to_ndjson_line`].
pub fn ndjson_body(summaries: &[GridTISummaries]) -> String {
    let mut body = String::new();
    for summary in summaries {
        body.push_str(&summary.to_ndjson_line());
    }
    body
}

async fn oldest_version_id(pool: &PgPool, dag_id: &str) -> Result<Option<String>, ApiError> {
    sqlx::query_scalar(
        "select id::text from dag_version where dag_id = $1 order by version_number limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)
}

#[derive(Debug, Default, Clone)]
struct GroupAgg {
    child_states: BTreeMap<String, i64>,
    min_start_date: Option<DateTime<Utc>>,
    max_end_date: Option<DateTime<Utc>>,
    dag_version_number: Option<i32>,
    has_note: bool,
    retry_at: Option<DateTime<Utc>>,
    count: i64,
}

impl GroupAgg {
    fn add(
        &mut self,
        state: Option<&str>,
        start_date: Option<DateTime<Utc>>,
        end_date: Option<DateTime<Utc>>,
        dag_version_number: Option<i32>,
        has_note: bool,
        retry_at: Option<DateTime<Utc>>,
    ) {
        let state = state.unwrap_or("none");
        *self.child_states.entry(state.to_string()).or_default() += 1;
        self.count += 1;
        self.retry_at = (self.count == 1).then_some(retry_at).flatten();
        if let Some(start) = start_date
            && self.min_start_date.is_none_or(|current| start < current)
        {
            self.min_start_date = Some(start);
        }
        if let Some(end) = end_date
            && self.max_end_date.is_none_or(|current| end > current)
        {
            self.max_end_date = Some(end);
        }
        if let Some(version) = dag_version_number
            && self
                .dag_version_number
                .is_none_or(|current| version > current)
        {
            self.dag_version_number = Some(version);
        }
        self.has_note |= has_note;
    }

    fn merge(&mut self, other: &Self) {
        for (state, count) in &other.child_states {
            *self.child_states.entry(state.clone()).or_default() += count;
        }
        self.count += other.count;
        if let Some(start) = other.min_start_date
            && self.min_start_date.is_none_or(|current| start < current)
        {
            self.min_start_date = Some(start);
        }
        if let Some(end) = other.max_end_date
            && self.max_end_date.is_none_or(|current| end > current)
        {
            self.max_end_date = Some(end);
        }
        if let Some(version) = other.dag_version_number
            && self
                .dag_version_number
                .is_none_or(|current| version > current)
        {
            self.dag_version_number = Some(version);
        }
        self.has_note |= other.has_note;
    }

    fn state(&self) -> Option<String> {
        const PRIORITY: [&str; 15] = [
            "failed",
            "upstream_failed",
            "up_for_retry",
            "up_for_reschedule",
            "running",
            "restarting",
            "deferred",
            "awaiting_input",
            "queued",
            "scheduled",
            "none",
            "success",
            "skipped",
            "removed",
            "",
        ];
        PRIORITY
            .iter()
            .find(|state| self.child_states.contains_key(**state))
            .filter(|state| **state != "none")
            .map(|state| (*state).to_string())
    }
}

fn summary_for_task(node_id: &str, display_name: &str, agg: &GroupAgg) -> GridTaskInstanceSummary {
    let source = agg;
    GridTaskInstanceSummary {
        task_id: node_id.to_string(),
        task_display_name: display_name.to_string(),
        state: source.state(),
        child_states: Some(source.child_states.clone()),
        min_start_date: isoformat_z(source.min_start_date),
        max_end_date: isoformat_z(source.max_end_date),
        dag_version_number: source.dag_version_number,
        has_note: source.has_note,
        loop_iterations_count: None,
        latest_region_id: None,
        latest_region_index: None,
        retry_at: isoformat_z(source.retry_at),
    }
}

fn collect_summaries(
    nodes: &[GridNode],
    aggs: &BTreeMap<String, GroupAgg>,
    metas: &BTreeMap<String, TaskMeta>,
    out: &mut Vec<(bool, GridTaskInstanceSummary)>,
    groups: &mut HashSet<String>,
    yielded: &mut HashSet<String>,
) -> GroupAgg {
    let mut children_summary = GroupAgg::default();
    for node in nodes {
        if node.children.is_some() {
            let child_summary = collect_summaries(
                node.children.as_deref().unwrap_or_default(),
                aggs,
                metas,
                out,
                groups,
                yielded,
            );
            children_summary.merge(&child_summary);
            yielded.insert(node.id.clone());
            groups.insert(node.id.clone());
            out.push((
                true,
                GridTaskInstanceSummary {
                    task_id: node.id.clone(),
                    task_display_name: node.id.clone(),
                    state: child_summary.state(),
                    child_states: Some(child_summary.child_states.clone()),
                    min_start_date: isoformat_z(child_summary.min_start_date),
                    max_end_date: isoformat_z(child_summary.max_end_date),
                    dag_version_number: child_summary.dag_version_number,
                    has_note: child_summary.has_note,
                    loop_iterations_count: None,
                    latest_region_id: None,
                    latest_region_index: None,
                    retry_at: isoformat_z(child_summary.retry_at),
                },
            ));
            continue;
        }
        let agg = aggs.get(&node.id).cloned().unwrap_or_default();
        let agg = if agg.count == 0 && node.is_mapped.unwrap_or(false) {
            placeholder_agg(agg.dag_version_number)
        } else {
            agg
        };
        children_summary.merge(&agg);
        yielded.insert(node.id.clone());
        let display_name = metas
            .get(&node.id)
            .map_or_else(|| node.label.clone(), |meta| meta.display_name.clone());
        out.push((false, summary_for_task(&node.id, &display_name, &agg)));
    }
    children_summary
}

fn placeholder_agg(version: Option<i32>) -> GroupAgg {
    let mut agg = GroupAgg {
        dag_version_number: version,
        ..GroupAgg::default()
    };
    agg.add(None, None, None, version, false, None);
    agg
}

/// The serialized task fields both UI trees read. The structure builder reuses this walk.
#[derive(Debug, Clone, Default)]
pub(crate) struct TaskMeta {
    pub(crate) display_name: String,
    pub(crate) is_mapped: bool,
    pub(crate) setup_teardown: Option<SetupTeardownType>,
    pub(crate) is_setup: bool,
    pub(crate) is_teardown: bool,
    pub(crate) operator: String,
    pub(crate) ui_color: Option<String>,
    pub(crate) ui_fgcolor: Option<String>,
    pub(crate) upstream: Vec<String>,
    pub(crate) downstream: Vec<String>,
    pub(crate) doc_md: Option<String>,
}

pub(crate) fn task_metas(dag: &Value) -> BTreeMap<String, TaskMeta> {
    let mut metas = BTreeMap::new();
    let Some(tasks) = dag.get("tasks").and_then(Value::as_array) else {
        return metas;
    };
    for task in tasks {
        let Some(serialized) = task.get("__var") else {
            continue;
        };
        let Some(task_id) = serialized.get("task_id").and_then(Value::as_str) else {
            continue;
        };
        let display_name = serialized
            .get("_task_display_name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty() && *name != task_id)
            .or_else(|| {
                serialized
                    .get("task_display_name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty() && *name != task_id)
            })
            .or_else(|| serialized.get("label").and_then(Value::as_str))
            .map_or_else(|| short_task_id(task_id), str::to_string);
        let is_setup = serialized.get("is_setup").and_then(Value::as_bool) == Some(true);
        let is_teardown = serialized.get("is_teardown").and_then(Value::as_bool) == Some(true);
        let setup_teardown = if is_setup {
            Some(SetupTeardownType::Setup)
        } else if is_teardown {
            Some(SetupTeardownType::Teardown)
        } else {
            None
        };
        let operator = serialized
            .get("_operator_name")
            .and_then(Value::as_str)
            .or_else(|| serialized.get("task_type").and_then(Value::as_str))
            .unwrap_or_default()
            .to_string();
        metas.insert(
            task_id.to_string(),
            TaskMeta {
                display_name,
                is_mapped: serialized
                    .get("_is_mapped")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                setup_teardown,
                is_setup,
                is_teardown,
                operator,
                ui_color: serialized
                    .get("ui_color")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                ui_fgcolor: serialized
                    .get("ui_fgcolor")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                upstream: string_list(serialized.get("upstream_task_ids")),
                downstream: string_list(serialized.get("downstream_task_ids")),
                doc_md: serialized
                    .get("doc_md")
                    .and_then(Value::as_str)
                    .map(cleandoc),
            },
        );
    }
    // The serializer keeps only `downstream_task_ids`; upstream is the reverse edge. Rebuild it
    // so the upstream walk, the subgraph filters and the topological sort see the whole graph.
    let mut reverse: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (task_id, meta) in &metas {
        for downstream in &meta.downstream {
            reverse
                .entry(downstream.clone())
                .or_default()
                .push(task_id.clone());
        }
    }
    for (task_id, meta) in &mut metas {
        for upstream in reverse.get(task_id).into_iter().flatten() {
            if !meta.upstream.contains(upstream) {
                meta.upstream.push(upstream.clone());
            }
        }
    }
    metas
}

pub(crate) fn string_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn short_task_id(task_id: &str) -> String {
    task_id.rsplit('.').next().unwrap_or(task_id).to_string()
}

/// `inspect.cleandoc`: strip blank leading/trailing lines and the common indentation.
pub(crate) fn cleandoc(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.iter().position(|line| !line.trim().is_empty());
    let Some(start) = start else {
        return String::new();
    };
    let end = lines
        .iter()
        .rposition(|line| !line.trim().is_empty())
        .unwrap_or(start);
    let body = &lines[start..=end];
    let indent = body
        .iter()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.len() - line.trim_start().len())
        .min()
        .unwrap_or(0);
    body.iter()
        .map(|line| line.get(indent..).unwrap_or("").trim_end())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Builds the grid tree from `dag.task_group` (`task_group_to_dict_grid`).
fn build_tree(dag: &Value, metas: &BTreeMap<String, TaskMeta>, order: &str) -> Vec<GridNode> {
    let Some(root) = dag.get("task_group") else {
        return Vec::new();
    };
    build_children(root, false, metas, order)
}

fn build_children(
    group: &Value,
    parent_mapped: bool,
    metas: &BTreeMap<String, TaskMeta>,
    order: &str,
) -> Vec<GridNode> {
    let group_mapped = group
        .get("is_mapped")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mapped = parent_mapped || group_mapped;
    let mut nodes = Vec::new();
    let mut dependencies: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let Some(children) = group.get("children").and_then(Value::as_object) else {
        return nodes;
    };
    for (child_id, child) in children {
        let kind = child.get(0).and_then(Value::as_str);
        let payload = child.get(1);
        match (kind, payload) {
            (Some("operator"), Some(task)) => {
                let task_id = task
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| {
                        task.get("task_id")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .unwrap_or_else(|| child_id.clone());
                let meta = metas.get(&task_id);
                let is_mapped = mapped || meta.is_some_and(|meta| meta.is_mapped);
                nodes.push(GridNode {
                    id: task_id.clone(),
                    label: meta
                        .map_or_else(|| short_task_id(&task_id), |meta| meta.display_name.clone()),
                    children: None,
                    is_mapped: is_mapped.then_some(true),
                    is_loop: None,
                    loop_max_iterations: None,
                    loop_exit_task_id: None,
                    loop_exit_criteria_doc: None,
                    setup_teardown_type: meta.and_then(|meta| meta.setup_teardown),
                    doc_md: None,
                });
                dependencies.insert(
                    task_id.clone(),
                    meta.map(|meta| meta.upstream.clone()).unwrap_or_default(),
                );
            }
            (Some("taskgroup"), Some(sub)) => {
                let id = child_id.clone();
                let children = build_children(sub, mapped, metas, order);
                let children = if children.is_empty() {
                    None
                } else {
                    Some(children)
                };
                let loop_node = sub.get("loop");
                let has_until = loop_node
                    .and_then(|looped| looped.get("has_until"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let gate = loop_node
                    .and_then(|looped| looped.get("gate_task_id"))
                    .and_then(Value::as_str);
                let exit_doc = if has_until {
                    gate.and_then(|gate| metas.get(gate))
                        .and_then(|meta| meta.doc_md.clone())
                } else {
                    None
                };
                nodes.push(GridNode {
                    id: id.clone(),
                    label: group_label(sub, &id),
                    children,
                    is_mapped: (mapped || group_mapped).then_some(true),
                    is_loop: loop_node.is_some().then_some(true),
                    loop_max_iterations: loop_node
                        .and_then(|looped| looped.get("max_iterations"))
                        .and_then(Value::as_i64),
                    loop_exit_task_id: has_until.then(|| gate.map(str::to_string)).flatten(),
                    loop_exit_criteria_doc: exit_doc,
                    setup_teardown_type: None,
                    doc_md: sub
                        .get("doc_md")
                        .and_then(Value::as_str)
                        .filter(|doc| !doc.trim().is_empty())
                        .map(cleandoc),
                });
                let mut upstream = string_list(sub.get("upstream_task_ids"));
                upstream.extend(string_list(sub.get("upstream_group_ids")));
                dependencies.insert(id, upstream);
            }
            _ => {}
        }
    }
    sort_nodes(&mut nodes, &dependencies, order);
    nodes
}

pub(crate) fn group_label(group: &Value, id: &str) -> String {
    group
        .get("group_display_name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .or_else(|| group.get("_group_id").and_then(Value::as_str))
        .map_or_else(
            || id.rsplit('.').next().unwrap_or(id).to_string(),
            str::to_string,
        )
}

/// The reference's projected sweep; `None` when the projection is cyclic.
fn topological_sweep(
    nodes: &[GridNode],
    dependencies: &BTreeMap<String, Vec<String>>,
) -> Option<Vec<String>> {
    let count = nodes.len();
    let subtrees: Vec<BTreeSet<&str>> = nodes.iter().map(|node| subtree(task_ids(node))).collect();
    let mut projected: Vec<Vec<usize>> = vec![Vec::new(); count];
    for (index, node) in nodes.iter().enumerate() {
        for upstream in dependencies.get(&node.id).into_iter().flatten() {
            // A dependency outside this group is projected onto the sibling that contains it.
            if let Some(sibling) = (0..count).find(|candidate| {
                *candidate != index && subtrees[*candidate].contains(upstream.as_str())
            }) && !projected[index].contains(&sibling)
            {
                projected[index].push(sibling);
            }
        }
    }
    let mut emitted = vec![false; count];
    let mut ordered = Vec::with_capacity(count);
    let mut pending: Vec<usize> = Vec::new();
    for index in 0..count {
        if projected[index].iter().all(|dep| emitted[*dep]) {
            emitted[index] = true;
            ordered.push(nodes[index].id.clone());
        } else {
            pending.push(index);
        }
    }
    while !pending.is_empty() {
        let before = pending.len();
        let mut next = Vec::new();
        for index in pending {
            if projected[index].iter().all(|dep| emitted[*dep]) {
                emitted[index] = true;
                ordered.push(nodes[index].id.clone());
            } else {
                next.push(index);
            }
        }
        if next.len() == before {
            // No progress: the reference resolves a cycle with its own fallback order.
            return None;
        }
        pending = next;
    }
    Some(ordered)
}

fn sort_nodes(nodes: &mut [GridNode], dependencies: &BTreeMap<String, Vec<String>>, order: &str) {
    if order != "topological" {
        nodes.sort_by(|left, right| {
            left.label
                .to_lowercase()
                .cmp(&right.label.to_lowercase())
                .then_with(|| left.id.cmp(&right.id))
        });
        return;
    }
    // `SerializedTaskGroup.topological_sort` (`serialization/definitions/taskgroup.py:233-323`):
    // sweep the declared order, emitting every child whose projected sibling dependencies are
    // already emitted, and rescan the blocked ones on the next pass. Python deserializes the
    // children map from `sorted(children.items())`, so the declared order is the id order.
    nodes.sort_by(|left, right| left.id.cmp(&right.id));
    if let Some(ordered) = topological_sweep(nodes, dependencies) {
        let positions: BTreeMap<&str, usize> = ordered
            .iter()
            .enumerate()
            .map(|(index, id)| (id.as_str(), index))
            .collect();
        nodes.sort_by_key(|node| {
            positions
                .get(node.id.as_str())
                .copied()
                .unwrap_or(usize::MAX)
        });
        return;
    }
    let ids: Vec<String> = nodes.iter().map(|node| node.id.clone()).collect();
    let mut indegree: BTreeMap<&str, usize> = ids.iter().map(|id| (id.as_str(), 0)).collect();
    let mut outgoing: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for node in nodes.iter() {
        let target = node.id.as_str();
        for upstream in dependencies.get(target).into_iter().flatten() {
            if let Some(source) = ids.iter().find(|candidate| {
                *candidate == upstream || subtree(task_ids(node)).contains(upstream.as_str())
            }) && source != target
                && outgoing.entry(source.as_str()).or_default().insert(target)
            {
                *indegree.entry(target).or_default() += 1;
            }
        }
    }
    let mut ready: Vec<&str> = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(id, _)| *id)
        .collect();
    ready.sort_unstable();
    let mut ordered: Vec<String> = Vec::with_capacity(nodes.len());
    while let Some(id) = ready.first().copied() {
        ready.remove(0);
        ordered.push(id.to_string());
        if let Some(targets) = outgoing.get(id) {
            for target in targets {
                let degree = indegree.get_mut(target).expect("known target");
                *degree -= 1;
                if *degree == 0 {
                    ready.push(target);
                    ready.sort_unstable();
                }
            }
        }
    }
    // A cycle in the serialized graph (invalid, but a database fixture can contain one) keeps
    // the insertion order for the unvisited nodes.
    for node in nodes.iter() {
        if !ordered.contains(&node.id) {
            ordered.push(node.id.clone());
        }
    }
    let positions: BTreeMap<&str, usize> = ordered
        .iter()
        .enumerate()
        .map(|(index, id)| (id.as_str(), index))
        .collect();
    nodes.sort_by_key(|node| {
        positions
            .get(node.id.as_str())
            .copied()
            .unwrap_or(usize::MAX)
    });
}

fn task_ids(node: &GridNode) -> Vec<&str> {
    let mut ids = vec![node.id.as_str()];
    if let Some(children) = &node.children {
        for child in children {
            ids.extend(task_ids(child));
        }
    }
    ids
}

fn subtree(ids: Vec<&str>) -> BTreeSet<&str> {
    ids.into_iter().collect()
}

fn merge_node_dicts(current: &mut Vec<GridNode>, new: Vec<GridNode>) {
    for node in new {
        if let Some(existing) = current.iter_mut().find(|existing| existing.id == node.id) {
            if existing.children.is_some() {
                let mut merged = existing.children.take().unwrap_or_default();
                merge_node_dicts(&mut merged, node.children.unwrap_or_default());
                existing.children = Some(merged);
            }
        } else {
            current.push(node);
        }
    }
}

/// The ids kept by `partial_subset(task_ids=root, ...)`.
fn subset_ids(
    nodes: &[GridNode],
    metas: &BTreeMap<String, TaskMeta>,
    root: &str,
    query: &GridQuery,
) -> BTreeSet<String> {
    let Some(node) = find_node(nodes, root) else {
        return BTreeSet::new();
    };
    let mut keep: BTreeSet<String> = task_ids(node).into_iter().map(str::to_string).collect();
    if !query.include_upstream && !query.include_downstream {
        return keep;
    }
    let mut reverse: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut forward: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (task_id, meta) in metas {
        for upstream in &meta.upstream {
            reverse
                .entry(upstream.as_str())
                .or_default()
                .push(task_id.as_str());
            forward
                .entry(task_id.as_str())
                .or_default()
                .push(upstream.as_str());
        }
        for downstream in &meta.downstream {
            forward
                .entry(task_id.as_str())
                .or_default()
                .push(downstream.as_str());
        }
    }
    let seeds: Vec<String> = keep.iter().cloned().collect();
    if query.include_upstream {
        walk_dependencies(&seeds, &reverse, query.depth, &mut keep);
    }
    if query.include_downstream {
        walk_dependencies(&seeds, &forward, query.depth, &mut keep);
    }
    keep
}

fn find_node<'a>(nodes: &'a [GridNode], id: &str) -> Option<&'a GridNode> {
    for node in nodes {
        if node.id == id {
            return Some(node);
        }
        if let Some(children) = &node.children
            && let Some(found) = find_node(children, id)
        {
            return Some(found);
        }
    }
    None
}

fn walk_dependencies(
    seeds: &[String],
    edges: &BTreeMap<&str, Vec<&str>>,
    depth: Option<i64>,
    keep: &mut BTreeSet<String>,
) {
    let mut queue: VecDeque<(String, i64)> = seeds.iter().map(|id| (id.clone(), 0)).collect();
    let mut visited: HashSet<String> = seeds.iter().cloned().collect();
    while let Some((id, level)) = queue.pop_front() {
        if depth.is_some_and(|limit| level >= limit) {
            continue;
        }
        for next in edges.get(id.as_str()).into_iter().flatten() {
            if visited.insert((*next).to_string()) {
                keep.insert((*next).to_string());
                queue.push_back(((*next).to_string(), level + 1));
            }
        }
    }
}

/// Keeps only the selected tasks and the groups that contain them.
fn subset_tree(nodes: Vec<GridNode>, keep: &BTreeSet<String>) -> Vec<GridNode> {
    let mut kept = Vec::new();
    for mut node in nodes {
        if let Some(children) = node.children.take() {
            let children = subset_tree(children, keep);
            if !children.is_empty() || keep.contains(&node.id) {
                node.children = Some(children);
                kept.push(node);
            }
        } else if keep.contains(&node.id) {
            kept.push(node);
        }
    }
    kept
}

/// Convenience wrappers that open the process pool, matching `airflow-api-core`'s other BFF
/// entry points. Server functions call these.
pub async fn grid_runs_native(dag_id: &str, query: &GridQuery) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let runs = grid_runs(pool, dag_id, query).await?;
    serde_json::to_string(&runs).map_err(|error| ApiError::Internal(error.to_string()))
}

pub async fn grid_structure_native(dag_id: &str, query: &GridQuery) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let nodes = grid_structure(pool, dag_id, query).await?;
    serde_json::to_string(&nodes).map_err(|error| ApiError::Internal(error.to_string()))
}

pub async fn grid_ti_summaries_native(
    dag_id: &str,
    run_ids: &[String],
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let summaries = grid_ti_summaries(pool, dag_id, run_ids).await?;
    Ok(ndjson_body(&summaries))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag_json() -> Value {
        json!({
            "tasks": [
                {"__var": {"task_id": "start", "downstream_task_ids": ["section.a"]}},
                {"__var": {"task_id": "section.a", "upstream_task_ids": ["start"], "_is_mapped": true, "is_setup": true}},
                {"__var": {"task_id": "section.b", "upstream_task_ids": ["section.a"]}},
                {"__var": {"task_id": "section.__loop_gate", "doc_md": "  stop\n    when done\n"}}
            ],
            "task_group": {
                "_group_id": null,
                "children": {
                    "start": ["operator", "start"],
                    "section": ["taskgroup", {
                        "_group_id": "section",
                        "group_display_name": "",
                        "prefix_group_id": true,
                        "children": {
                            "section.a": ["operator", "section.a"],
                            "section.b": ["operator", "section.b"],
                            "section.__loop_gate": ["operator", "section.__loop_gate"]
                        },
                        "loop": {"has_until": true, "gate_task_id": "section.__loop_gate", "max_iterations": 3}
                    }]
                }
            }
        })
    }

    #[test]
    fn query_defaults_match_the_route() {
        let query = GridQuery::parse("").unwrap();
        assert_eq!(query.limit, 50);
        assert_eq!(query.offset, 0);
        assert_eq!(query.sql_order(), "dr.run_after desc, dr.id desc");
        assert!(!query.include_upstream);
    }

    #[test]
    fn query_collects_repeated_filters_and_patterns() {
        let query = GridQuery::parse(
            "limit=1000&offset=3&order_by=-run_after&state=failed&state=none&run_type=manual\
             &triggering_user=alice&run_id_pattern=2026&run_after_gte=2026-01-01",
        )
        .unwrap();
        assert_eq!(query.limit, 100);
        assert_eq!(query.offset, 3);
        assert_eq!(query.order, vec![("run_after".to_string(), true)]);
        assert_eq!(query.states, ["failed", "none"]);
        assert_eq!(query.run_types, ["manual"]);
        assert_eq!(query.triggering_user.as_deref(), Some("alice"));
        assert_eq!(query.run_id_pattern.as_deref(), Some("2026"));
        assert!(query.run_after_gte.is_some());
    }

    #[test]
    fn query_rejects_unknown_keys_and_invalid_values() {
        assert_eq!(GridQuery::parse("bogus=1").unwrap_err().status(), 400);
        assert_eq!(GridQuery::parse("state=lost").unwrap_err().status(), 422);
        assert_eq!(GridQuery::parse("run_type=lost").unwrap_err().status(), 422);
        assert_eq!(
            GridQuery::parse("include_upstream=maybe")
                .unwrap_err()
                .status(),
            422
        );
        assert_eq!(GridQuery::parse("depth=x").unwrap_err().status(), 422);
        assert_eq!(GridQuery::parse("limit=-1").unwrap_err().status(), 422);
    }

    #[test]
    fn tree_mirrors_the_serialized_group_and_loop_metadata() {
        let dag = dag_json();
        let metas = task_metas(&dag);
        let tree = build_tree(&dag, &metas, "hierarchical_alphabetical");
        assert_eq!(tree.len(), 2);
        assert_eq!(tree[0].id, "section");
        assert_eq!(tree[1].id, "start");
        let section = &tree[0];
        assert_eq!(section.label, "section");
        assert!(section.is_loop.unwrap_or(false));
        assert_eq!(section.loop_max_iterations, Some(3));
        assert_eq!(
            section.loop_exit_task_id.as_deref(),
            Some("section.__loop_gate")
        );
        assert_eq!(
            section.loop_exit_criteria_doc.as_deref(),
            Some("stop\n  when done")
        );
        let children = section.children.as_ref().unwrap();
        assert_eq!(
            children
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["section.__loop_gate", "section.a", "section.b"]
        );
        assert!(children[1].is_mapped.unwrap_or(false));
        assert_eq!(
            children[1].setup_teardown_type,
            Some(SetupTeardownType::Setup)
        );
        assert_eq!(children[1].label, "a");
    }

    #[test]
    fn topological_order_follows_the_serialized_dependencies() {
        let dag = dag_json();
        let metas = task_metas(&dag);
        let tree = build_tree(&dag, &metas, "topological");
        let children = tree[0].children.as_ref().unwrap();
        let ids: Vec<&str> = children.iter().map(|node| node.id.as_str()).collect();
        assert!(
            ids.iter().position(|id| *id == "section.a").unwrap()
                < ids.iter().position(|id| *id == "section.b").unwrap()
        );
        // `start` has no dependency inside the group and sorts alphabetically among the ready
        // nodes (`section.__loop_gate` is ready too).
        assert_eq!(tree[0].id, "section");
        assert_eq!(tree[1].id, "start");
    }

    #[test]
    fn subset_keeps_the_root_path_and_dependency_walk() {
        let dag = dag_json();
        let metas = task_metas(&dag);
        let tree = build_tree(&dag, &metas, "hierarchical_alphabetical");
        let keep = subset_ids(
            &tree,
            &metas,
            "section.a",
            &GridQuery {
                include_upstream: true,
                include_downstream: true,
                ..GridQuery::default()
            },
        );
        assert!(keep.contains("start"));
        assert!(keep.contains("section.a"));
        assert!(keep.contains("section.b"));
        let subset = subset_tree(tree, &keep);
        assert_eq!(subset.len(), 2);
        let children = subset[0].children.as_ref().unwrap();
        assert!(children.iter().any(|node| node.id == "section.a"));
    }

    #[test]
    fn merge_keeps_the_latest_structure_and_adds_new_nodes() {
        let mut current = vec![GridNode {
            id: "group".into(),
            label: "group".into(),
            children: Some(vec![GridNode {
                id: "group.old".into(),
                label: "old".into(),
                children: None,
                is_mapped: None,
                is_loop: None,
                loop_max_iterations: None,
                loop_exit_task_id: None,
                loop_exit_criteria_doc: None,
                setup_teardown_type: None,
                doc_md: None,
            }]),
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }];
        let new = vec![GridNode {
            id: "group".into(),
            label: "other".into(),
            children: Some(vec![GridNode {
                id: "group.new".into(),
                label: "new".into(),
                children: None,
                is_mapped: None,
                is_loop: None,
                loop_max_iterations: None,
                loop_exit_task_id: None,
                loop_exit_criteria_doc: None,
                setup_teardown_type: None,
                doc_md: None,
            }]),
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }];
        merge_node_dicts(&mut current, new);
        let children = current[0].children.as_ref().unwrap();
        assert_eq!(
            children
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["group.old", "group.new"]
        );
        assert_eq!(current[0].label, "group");
    }

    #[test]
    fn cleandoc_strips_the_common_indent_and_blank_edges() {
        assert_eq!(cleandoc("\n  a\n    b\n"), "a\n  b");
        assert_eq!(cleandoc("   "), "");
    }

    #[test]
    fn aggregate_state_uses_the_upstream_priority() {
        let mut agg = GroupAgg::default();
        agg.add(Some("success"), None, None, None, false, None);
        agg.add(Some("failed"), None, None, None, false, None);
        assert_eq!(agg.state().as_deref(), Some("failed"));
        assert_eq!(agg.retry_at, None);
        assert_eq!(agg.child_states["success"], 1);
        let mut unstarted = GroupAgg::default();
        unstarted.add(None, None, None, None, false, None);
        assert_eq!(unstarted.state(), None);
        assert_eq!(unstarted.child_states["none"], 1);
        unstarted.add(Some("success"), None, None, None, false, None);
        assert_eq!(unstarted.state(), None);
    }

    #[test]
    fn ndjson_body_is_one_line_per_run() {
        let summaries = vec![
            GridTISummaries {
                run_id: "a".into(),
                dag_id: "d".into(),
                task_instances: vec![],
            },
            GridTISummaries {
                run_id: "b".into(),
                dag_id: "d".into(),
                task_instances: vec![],
            },
        ];
        let body = ndjson_body(&summaries);
        assert_eq!(body.lines().count(), 2);
        assert!(body.ends_with('\n'));
    }

    fn node(id: &str, children: Option<Vec<GridNode>>) -> GridNode {
        GridNode {
            id: id.to_string(),
            label: id.to_string(),
            children,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }
    }

    fn instant(value: &str) -> Option<chrono::DateTime<Utc>> {
        chrono::DateTime::parse_from_rfc3339(value)
            .ok()
            .map(|value| value.with_timezone(&Utc))
    }

    #[test]
    fn the_topological_sweep_emits_ready_siblings_before_rescanning() {
        // Declared (sorted) order: awaiting_input, deferred, group, success, up_for_retry.
        let mut nodes = vec![
            node("state_awaiting_input", None),
            node("state_deferred", None),
            node("group_a", Some(vec![node("group_a.first", None)])),
            node("state_success", None),
            node("state_up_for_retry", None),
        ];
        let mut dependencies: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for id in [
            "state_awaiting_input",
            "state_deferred",
            "group_a",
            "state_up_for_retry",
        ] {
            dependencies.insert(id.to_string(), vec!["state_success".to_string()]);
        }
        sort_nodes(&mut nodes, &dependencies, "topological");
        let ids: Vec<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "state_success",
                "state_up_for_retry",
                "group_a",
                "state_awaiting_input",
                "state_deferred",
            ]
        );
    }

    #[test]
    fn a_group_summary_counts_only_its_own_children() {
        let tree = vec![
            node("state_success", None),
            node(
                "group_a",
                Some(vec![
                    node("group_a.group_first", None),
                    node("group_a.group_second", None),
                ]),
            ),
        ];
        let mut aggs: BTreeMap<String, GroupAgg> = BTreeMap::new();
        aggs.entry("state_success".to_string()).or_default().add(
            Some("success"),
            instant("2026-01-15T11:55:05Z"),
            instant("2026-01-15T11:55:15Z"),
            Some(1),
            false,
            None,
        );
        aggs.entry("group_a.group_first".to_string())
            .or_default()
            .add(
                Some("success"),
                instant("2026-01-15T11:56:30Z"),
                instant("2026-01-15T11:56:40Z"),
                Some(1),
                false,
                None,
            );
        aggs.entry("group_a.group_second".to_string())
            .or_default()
            .add(Some("scheduled"), None, None, Some(1), false, None);
        let metas = BTreeMap::new();
        let mut collected = Vec::new();
        let mut groups = HashSet::new();
        let mut yielded = HashSet::new();
        collect_summaries(
            &tree,
            &aggs,
            &metas,
            &mut collected,
            &mut groups,
            &mut yielded,
        );
        let group = collected
            .iter()
            .find(|(is_group, summary)| *is_group && summary.task_id == "group_a")
            .map(|(_, summary)| summary)
            .expect("group summary");
        let counts = group.child_states.clone().unwrap_or_default();
        assert_eq!(counts.get("success"), Some(&1));
        assert_eq!(counts.get("scheduled"), Some(&1));
        assert_eq!(
            group.min_start_date.as_deref(),
            Some("2026-01-15T11:56:30Z")
        );
    }

    #[test]
    fn summary_filters_parse_all_bounds_and_reject_invalid_datetimes() {
        let filters = TiSummaryFilters::parse_pairs(
            [
                ("run_ids", "run_1"),
                ("start_date_gte", "2024-12-01T00:00:00Z"),
                ("start_date_gt", "2024-12-01T00:00:01Z"),
                ("start_date_lte", "2024-12-31T00:00:00Z"),
                ("start_date_lt", "2024-12-31T00:00:01Z"),
                ("end_date_gte", "2024-12-02T00:00:00Z"),
                ("end_date_gt", "2024-12-02T00:00:01Z"),
                ("end_date_lte", "2025-01-01T00:00:00Z"),
                ("end_date_lt", "2025-01-01T00:00:01Z"),
                ("end_date_lte", "2024-12-30T00:00:00Z"),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string())),
        )
        .unwrap();
        assert!(filters.is_active());
        assert_eq!(filters.start_date.gte, instant("2024-12-01T00:00:00Z"));
        assert_eq!(filters.start_date.gt, instant("2024-12-01T00:00:01Z"));
        assert_eq!(filters.start_date.lte, instant("2024-12-31T00:00:00Z"));
        assert_eq!(filters.start_date.lt, instant("2024-12-31T00:00:01Z"));
        assert_eq!(filters.end_date.gte, instant("2024-12-02T00:00:00Z"));
        assert_eq!(filters.end_date.gt, instant("2024-12-02T00:00:01Z"));
        // Later duplicates win.
        assert_eq!(filters.end_date.lte, instant("2024-12-30T00:00:00Z"));
        assert_eq!(filters.end_date.lt, instant("2025-01-01T00:00:01Z"));

        let error = TiSummaryFilters::parse_pairs([(
            "start_date_gte".to_string(),
            "not-a-date".to_string(),
        )])
        .unwrap_err();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("start_date_gte"));
    }

    #[test]
    fn summary_sql_keeps_the_unfiltered_working_set_read() {
        let (sql, binds) = ti_summaries_sql("dag", "run", &TiSummaryFilters::default());
        assert!(sql.contains("ti.working_set"));
        assert!(!sql.contains("up_for_retry"));
        assert!(!sql.contains("attempt_rank"));
        assert!(sql.contains("order by ti.task_id"));
        assert!(
            sql.contains("exists (select 1 from task_instance_note n where n.ti_id = ti.id and n.content is not null) as has_note")
        );
        assert_eq!(
            binds,
            vec![Bind::Text("dag".to_string()), Bind::Text("run".to_string())]
        );
    }

    #[test]
    fn summary_sql_filters_all_attempts_with_nullable_bounds_and_latest_try_window() {
        let filters = TiSummaryFilters {
            start_date: DateTimeRangeFilter {
                gte: instant("2024-12-01T00:00:00Z"),
                ..DateTimeRangeFilter::default()
            },
            end_date: DateTimeRangeFilter {
                lte: instant("2024-12-02T00:00:00Z"),
                ..DateTimeRangeFilter::default()
            },
        };
        let (sql, binds) = ti_summaries_sql("dag", "run", &filters);
        assert!(!sql.contains("ti.working_set"));
        assert!(sql.contains("(ti.state <> 'up_for_retry' or ti.state is null)"));
        assert!(sql.contains("(ti.start_date >= $3 or ti.start_date is null)"));
        assert!(sql.contains("(ti.end_date <= $4 or (ti.end_date is null and now() <= $5))"));
        assert!(sql.contains("min(ti.start_date) over (partition by ti.task_id, ti.region_id, ti.region_index) as start_date"));
        assert!(sql.contains("max(ti.end_date) over (partition by ti.task_id, ti.region_id, ti.region_index) as end_date"));
        assert!(sql.contains("row_number() over (partition by ti.task_id, ti.region_id, ti.region_index order by ti.try_number desc) as attempt_rank"));
        assert!(sql.contains("where attempts.attempt_rank = 1 order by attempts.task_id"));
        assert_eq!(binds.len(), 5);
        assert_eq!(
            binds[2],
            Bind::Timestamp(instant("2024-12-01T00:00:00Z").unwrap())
        );
        assert_eq!(
            binds[3],
            Bind::Timestamp(instant("2024-12-02T00:00:00Z").unwrap())
        );
        assert_eq!(
            binds[4],
            Bind::Timestamp(instant("2024-12-02T00:00:00Z").unwrap())
        );
    }
}
