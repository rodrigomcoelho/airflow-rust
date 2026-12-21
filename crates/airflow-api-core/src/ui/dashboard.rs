//! Native dashboard reads: `/ui/dashboard/{dag_stats,historical_metrics_data}` plus the health,
//! import-error, deadline, asset-event and pending-HITL data the dashboard page uses.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `core_api/routes/ui/dashboard.py:81-190` (`historical_metrics`, `dag_stats`)
//! - `core_api/routes/ui/deadlines.py:67-165` (global deadlines through `dag_id=~`)
//! - `core_api/routes/public/plugins.py:86-98` (plugin import errors)
//! - `core_api/routes/public/assets.py:298-345` and `common/db/assets.py` (asset events)
//! - `core_api/routes/public/hitl.py:373-470` (pending HITL count)
//!
//! Every query accepts the caller's readable-Dag scope. `None` is the global `can_read` on
//! `DAGs` (the reference's admin/root); `Some(set)` restricts each join to those Dags, like
//! `ReadableDagsFilterDep`. The server function resolves the scope from FAB before calling here.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::postgres::Postgres;
use sqlx::{PgPool, QueryBuilder, Row};

use airflow_ui_api::dto::dashboard::{
    AssetEventCollection, DashboardDagStats, Deadline, DeadlineCollection, HealthResponse,
    HistoricalMetricData, HitlPending, ImportErrorCollection, PluginImportErrorCollection,
};

use crate::error::ApiError;

/// `EXACT_COUNT_LIMIT` (`common/db/common.py:44`).
const EXACT_COUNT_LIMIT: i64 = 50_000;
/// Default and maximum page sizes (`parameters/base.py:47,116-117`).
const DEFAULT_PAGE_SIZE: i64 = 50;
const MAX_PAGE_SIZE: i64 = 100;

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))
}

/// `_round_down` (`dashboard.py:57-60`): two significant digits, never upwards.
pub fn round_down(value: i64) -> i64 {
    let digits = value
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |power| power + 1);
    if digits <= 2 {
        return value;
    }
    let factor = 10_i64.pow(digits - 2);
    value / factor * factor
}

fn readable_filter(
    builder: &mut QueryBuilder<Postgres>,
    column: &str,
    readable: Option<&HashSet<String>>,
) {
    if let Some(ids) = readable {
        builder
            .push(" and ")
            .push(column)
            .push(" = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
}

/// The payload-less state counts and whether they are lower bounds.
async fn compute_state_counts(
    mut builder: QueryBuilder<Postgres>,
    null_label: Option<&str>,
) -> Result<(BTreeMap<String, i64>, bool), ApiError> {
    let pool = pool().await?;
    let rows = builder.build().fetch_all(pool).await?;
    let mut counts = BTreeMap::new();
    let mut total = 0_i64;
    for row in &rows {
        let state: Option<String> = row.try_get("state")?;
        let count: i64 = row.try_get("cnt")?;
        total += count;
        let label = match state {
            Some(state) => state,
            None => match null_label {
                Some(label) => label.to_string(),
                None => continue,
            },
        };
        *counts.entry(label).or_insert(0) += count;
    }
    let lower_bounds = total > EXACT_COUNT_LIMIT;
    if lower_bounds {
        for count in counts.values_mut() {
            *count = round_down(*count);
        }
    }
    Ok((counts, lower_bounds))
}

/// `GET /ui/dashboard/dag_stats` (`dashboard.py:157-190`).
pub async fn dag_stats(readable: Option<&HashSet<String>>) -> Result<DashboardDagStats, ApiError> {
    let pool = pool().await?;
    let mut counts = QueryBuilder::new(
        "select coalesce(sum(case when not d.is_paused and not d.is_draining then 1 else 0 end), 0) \
                as active, \
                coalesce(sum(case when (select dr.state from dag_run dr \
                                       where dr.dag_id = d.dag_id and dr.logical_date is not null \
                                       order by dr.logical_date desc limit 1) = 'failed' \
                                  then 1 else 0 end), 0) as failed \
           from dag d where not d.is_stale",
    );
    readable_filter(&mut counts, "d.dag_id", readable);
    let row = counts.build().fetch_one(pool).await?;
    let active: i64 = row.try_get("active")?;
    let failed: i64 = row.try_get("failed")?;

    let mut active_counts = QueryBuilder::new(
        "select dr.state as state, count(distinct dr.dag_id) as cnt \
           from dag_run dr join dag d on d.dag_id = dr.dag_id \
          where not d.is_stale and dr.state in ('running', 'queued')",
    );
    readable_filter(&mut active_counts, "dr.dag_id", readable);
    active_counts.push(" group by dr.state");
    let rows = active_counts.build().fetch_all(pool).await?;
    let mut running = 0;
    let mut queued = 0;
    for row in &rows {
        let state: String = row.try_get("state")?;
        let count: i64 = row.try_get("cnt")?;
        match state.as_str() {
            "running" => running = count,
            "queued" => queued = count,
            _ => {}
        }
    }
    Ok(DashboardDagStats {
        active_dag_count: active,
        failed_dag_count: failed,
        running_dag_count: running,
        queued_dag_count: queued,
    })
}

/// The task states the reference zero-fills (`TaskInstanceState` declaration order).
const TASK_STATES: [&str; 13] = [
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
/// The DAG run states the reference zero-fills (`DagRunState`).
const DAG_RUN_STATES: [&str; 4] = ["queued", "running", "success", "failed"];

/// `GET /ui/dashboard/historical_metrics_data` (`dashboard.py:81-155`).
pub async fn historical_metrics(
    start_date: DateTime<Utc>,
    end_date: Option<DateTime<Utc>>,
    readable: Option<&HashSet<String>>,
) -> Result<HistoricalMetricData, ApiError> {
    let end = end_date.unwrap_or_else(Utc::now);

    let mut dag_runs = QueryBuilder::new(
        "select state, count(*) as cnt from (select dr.state as state from dag_run dr \
          where dr.run_after >= ",
    );
    dag_runs
        .push_bind(start_date)
        .push(" and dr.run_after <= ")
        .push_bind(end);
    readable_filter(&mut dag_runs, "dr.dag_id", readable);
    dag_runs
        .push(" order by dr.id limit ")
        .push_bind(EXACT_COUNT_LIMIT + 1)
        .push(") w group by state");
    let (dag_run_counts, dag_runs_lower) = compute_state_counts(dag_runs, None).await?;

    let mut task_instances = QueryBuilder::new(
        "select state, count(*) as cnt from (select ti.state as state \
           from task_instance ti join dag_run dr \
             on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where dr.run_after >= ",
    );
    task_instances
        .push_bind(start_date)
        .push(" and dr.run_after <= ")
        .push_bind(end);
    readable_filter(&mut task_instances, "dr.dag_id", readable);
    task_instances
        .push(" order by ti.id limit ")
        .push_bind(EXACT_COUNT_LIMIT + 1)
        .push(") w group by state");
    let (ti_counts, ti_lower) = compute_state_counts(task_instances, Some("no_status")).await?;

    let mut dag_run_states = BTreeMap::new();
    for state in DAG_RUN_STATES {
        dag_run_states.insert(state.to_string(), *dag_run_counts.get(state).unwrap_or(&0));
    }
    let mut task_instance_states = BTreeMap::new();
    task_instance_states.insert(
        "no_status".to_string(),
        *ti_counts.get("no_status").unwrap_or(&0),
    );
    for state in TASK_STATES {
        task_instance_states.insert(state.to_string(), *ti_counts.get(state).unwrap_or(&0));
    }
    // Any future state the native enum does not list still counts, exactly like the reference's
    // `{**zeros, **observed}` merge.
    for (state, count) in ti_counts {
        task_instance_states.entry(state).or_insert(count);
    }
    for (state, count) in dag_run_counts {
        dag_run_states.entry(state).or_insert(count);
    }

    Ok(HistoricalMetricData {
        dag_run_states,
        task_instance_states,
        dag_run_counts_are_lower_bounds: dag_runs_lower,
        task_instance_counts_are_lower_bounds: ti_lower,
    })
}

/// `GET /api/v2/monitor/health`, in process.
pub async fn health() -> Result<HealthResponse, ApiError> {
    let body = airflow_db::health(airflow_db::pool().await).await.to_json();
    serde_json::from_str(&body).map_err(|err| ApiError::Internal(err.to_string()))
}

/// `GET /api/v2/importErrors` with the same filters, through the domain implementation.
///
/// `scope` narrows the rows and the total to what the caller may read.
pub async fn import_errors(
    query: &str,
    scope: airflow_ops::ReadScope<'_>,
) -> Result<ImportErrorCollection, ApiError> {
    let params = airflow_ops::parse_import_error_params(query).map_err(import_error_query_error)?;
    let collection = airflow_ops::import_errors(&params, scope)
        .await
        .map_err(ApiError::Internal)?;
    serde_json::from_value(
        serde_json::to_value(collection).map_err(|err| ApiError::Internal(err.to_string()))?,
    )
    .map_err(|err| ApiError::Internal(err.to_string()))
}

/// Maps the shared query parser error to the FastAPI status and body the REST route answers.
fn import_error_query_error(error: airflow_ops::QueryError) -> ApiError {
    match error {
        airflow_ops::QueryError::Disallowed(name) => ApiError::BadRequest(format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        )),
        airflow_ops::QueryError::TooMany(values) => {
            let provided = values
                .iter()
                .map(|value| format!("'{value}'"))
                .collect::<Vec<_>>()
                .join(", ");
            ApiError::BadRequest(format!(
                "Ordering with more than 10 parameters is not allowed. Provided: [{provided}]"
            ))
        }
        airflow_ops::QueryError::BadRequest(message) => ApiError::BadRequest(message),
        airflow_ops::QueryError::Missing(field) => ApiError::Response {
            status: 422,
            message: format!("Field required: {field}"),
        },
        airflow_ops::QueryError::Invalid {
            field,
            input,
            message,
            kind,
            ..
        } => ApiError::Invalid {
            field: field.to_string(),
            input,
            message,
            kind,
        },
    }
}

/// `GET /api/v2/plugins/importErrors` through the metadata child.
pub async fn plugin_import_errors() -> Result<PluginImportErrorCollection, ApiError> {
    if !airflow_dags::metadata_native() {
        return Err(ApiError::Internal(
            "the plugin metadata child is not configured".to_string(),
        ));
    }
    let body = airflow_dags::fetch_metadata("plugins/importErrors", None, None)
        .await
        .map_err(ApiError::Internal)?;
    serde_json::from_str(&body).map_err(|err| ApiError::Internal(err.to_string()))
}

/// The deadline query the dashboard sends: `dag_id=~`, `dag_run_id=~`, `missed`, the
/// `deadline_time_*` range, `limit`, `offset` and `order_by`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeadlineQuery {
    pub missed: Option<bool>,
    pub deadline_time_gte: Option<DateTime<Utc>>,
    pub deadline_time_gt: Option<DateTime<Utc>>,
    pub deadline_time_lte: Option<DateTime<Utc>>,
    pub deadline_time_lt: Option<DateTime<Utc>>,
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(String, bool)>,
    pub teams: Vec<String>,
}

impl DeadlineQuery {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = airflow_ui_api::query::QueryParams::parse(query);
        let datetime = |name: &str| -> Result<Option<DateTime<Utc>>, ApiError> {
            let Some(value) = params.get_raw(name) else {
                return Ok(None);
            };
            parse_datetime(value)
                .map(Some)
                .ok_or_else(|| ApiError::Invalid {
                    field: name.to_string(),
                    input: value.to_string(),
                    message: "Input should be a valid datetime".to_string(),
                    kind: "datetime_parsing",
                })
        };
        let limit = parse_page_size("limit", params.get_raw("limit"), DEFAULT_PAGE_SIZE)?;
        let offset = parse_page_size("offset", params.get_raw("offset"), 0)?;
        let order = params
            .get_all_raw("order_by")
            .into_iter()
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| match value.strip_prefix('-') {
                Some(name) => (name.to_string(), true),
                None => (value.to_string(), false),
            })
            .collect::<Vec<_>>();
        for (name, _) in &order {
            if !matches!(
                name.as_str(),
                "id" | "deadline_time" | "created_at" | "last_updated_at" | "missed"
            ) {
                return Err(ApiError::BadRequest(format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                )));
            }
        }
        Ok(Self {
            missed: params
                .get_raw("missed")
                .map(|value| {
                    airflow_ui_api::query::parse_bool(value).ok_or_else(|| ApiError::Invalid {
                        field: "missed".to_string(),
                        input: value.to_string(),
                        message: "Input should be a valid boolean".to_string(),
                        kind: "bool_parsing",
                    })
                })
                .transpose()?,
            deadline_time_gte: datetime("deadline_time_gte")?,
            deadline_time_gt: datetime("deadline_time_gt")?,
            deadline_time_lte: datetime("deadline_time_lte")?,
            deadline_time_lt: datetime("deadline_time_lt")?,
            limit,
            offset,
            order,
            teams: params
                .get_all_raw("teams")
                .into_iter()
                .map(str::to_string)
                .collect(),
        })
    }
}

fn parse_page_size(field: &str, value: Option<&str>, default: i64) -> Result<i64, ApiError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let parsed = value.parse::<i64>().map_err(|_| ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
    })?;
    if parsed < 0 {
        return Err(ApiError::Invalid {
            field: field.to_string(),
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        });
    }
    Ok(parsed.min(MAX_PAGE_SIZE))
}

fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .map(|value| value.and_utc())
        })
}

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines` with `dag_id=dag_run_id=~`.
pub async fn deadlines(
    query: &DeadlineQuery,
    readable: Option<&HashSet<String>>,
) -> Result<DeadlineCollection, ApiError> {
    let pool = pool().await?;
    let mut count = QueryBuilder::new(
        "select count(*) from deadline dl join dag_run dr on dr.id = dl.dagrun_id where true",
    );
    push_deadline_filters(&mut count, query, readable);
    let total_entries = count.build_query_scalar::<i64>().fetch_one(pool).await?;

    let order = if query.order.is_empty() {
        vec![("deadline_time".to_string(), false)]
    } else {
        query.order.clone()
    };
    let order_sql = order
        .iter()
        .map(|(name, descending)| {
            let column = match name.as_str() {
                "id" => "dl.id",
                "created_at" => "dl.created_at",
                "last_updated_at" => "dl.last_updated_at",
                "missed" => "dl.missed",
                _ => "dl.deadline_time",
            };
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut list = QueryBuilder::new(
        "select dl.id::text as id, dl.deadline_time, dl.missed, dl.created_at, \
                dr.dag_id, dr.run_id, dl.deadline_alert_id::text as alert_id, da.name as alert_name, \
                dl.callback_id::text as callback_id, c.type as callback_type, c.state as callback_state, \
                c.data->>'path' as callback_path, bt.team_name as team_name \
           from deadline dl \
           join dag_run dr on dr.id = dl.dagrun_id \
           join callback c on c.id = dl.callback_id \
           left join deadline_alert da on da.id = dl.deadline_alert_id \
           left join dag d on d.dag_id = dr.dag_id \
           left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
          where true",
    );
    push_deadline_filters(&mut list, query, readable);
    list.push(" order by ")
        .push(order_sql)
        .push(" limit ")
        .push_bind(query.limit)
        .push(" offset ")
        .push_bind(query.offset);
    let rows = list.build().fetch_all(pool).await?;
    let mut deadlines = Vec::with_capacity(rows.len());
    for row in &rows {
        deadlines.push(Deadline {
            id: row.try_get("id")?,
            deadline_time: isoformat(row.try_get("deadline_time")?),
            missed: row.try_get("missed")?,
            created_at: isoformat(row.try_get("created_at")?),
            dag_id: row.try_get("dag_id")?,
            dag_run_id: row.try_get("run_id")?,
            alert_id: row.try_get("alert_id")?,
            alert_name: row.try_get("alert_name")?,
            team_name: if airflow_config::multi_team() {
                row.try_get("team_name")?
            } else {
                None
            },
            callback_id: row.try_get("callback_id")?,
            callback_type: row.try_get("callback_type")?,
            callback_state: row.try_get("callback_state")?,
            callback_path: row.try_get("callback_path")?,
        });
    }
    Ok(DeadlineCollection {
        deadlines,
        total_entries,
    })
}

fn push_deadline_filters(
    builder: &mut QueryBuilder<Postgres>,
    query: &DeadlineQuery,
    readable: Option<&HashSet<String>>,
) {
    if let Some(missed) = query.missed {
        builder.push(" and dl.missed = ").push_bind(missed);
    }
    for (comparison, value) in [
        (">=", query.deadline_time_gte),
        (">", query.deadline_time_gt),
        ("<=", query.deadline_time_lte),
        ("<", query.deadline_time_lt),
    ] {
        if let Some(value) = value {
            builder
                .push(" and dl.deadline_time ")
                .push(comparison)
                .push(" ")
                .push_bind(value);
        }
    }
    readable_filter(builder, "dr.dag_id", readable);
    if !query.teams.is_empty() {
        builder
            .push(
                " and dr.dag_id in (select d.dag_id from dag d join dag_bundle_team t \
                   on t.dag_bundle_name = d.bundle_name where t.team_name = any(",
            )
            .push_bind(query.teams.clone())
            .push("))");
    }
}

fn isoformat(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// `/api/v2/assets/events` through the native asset-event implementation.
pub async fn asset_events(
    query: &str,
    readable: Option<&HashSet<String>>,
) -> Result<AssetEventCollection, ApiError> {
    let params = airflow_assets::upstream_events::parse(query)
        .map_err(|error| ApiError::BadRequest(error.body))?;
    let pool = pool().await?;
    let collection = airflow_assets::upstream_events::asset_events(pool, &params, readable)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    serde_json::from_value(
        serde_json::to_value(collection).map_err(|err| ApiError::Internal(err.to_string()))?,
    )
    .map_err(|err| ApiError::Internal(err.to_string()))
}

/// The count of HITL details still waiting for a response with `dag_id=dag_run_id=~`.
pub async fn pending_hitl_count(
    readable: Option<&HashSet<String>>,
) -> Result<HitlPending, ApiError> {
    let pool = pool().await?;
    let mut query = QueryBuilder::new(
        "select count(*) from hitl_detail h \
           join task_instance ti on ti.id = h.ti_id \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
          where ti.state in ('deferred', 'awaiting_input') \
            and h.responded_at is null",
    );
    readable_filter(&mut query, "ti.dag_id", readable);
    let total_entries = query.build_query_scalar::<i64>().fetch_one(pool).await?;
    Ok(HitlPending { total_entries })
}

#[cfg(test)]
mod tests {
    #[test]
    fn import_error_filters_preserve_the_pydantic_422() {
        let error = import_error_query_error(
            airflow_ops::parse_import_error_params("limit=-1").expect_err("invalid"),
        );
        assert_eq!(error.status(), 422);
        assert!(
            error.body().contains(r#""loc":["query","limit"]"#),
            "{}",
            error.body()
        );
    }

    use super::*;

    #[test]
    fn rounding_matches_decimal_precision_two_floor() {
        assert_eq!(round_down(0), 0);
        assert_eq!(round_down(7), 7);
        assert_eq!(round_down(99), 99);
        assert_eq!(round_down(100), 100);
        assert_eq!(round_down(1234), 1200);
        assert_eq!(round_down(50_001), 50_000);
        assert_eq!(round_down(999_999), 990_000);
    }

    #[test]
    fn deadline_query_reads_the_dashboard_pairs() {
        let query = DeadlineQuery::parse(
            "limit=5&order_by=deadline_time&missed=false&deadline_time_gt=2026-01-15T12%3A00%3A00.000Z",
        )
        .unwrap();
        assert_eq!(query.limit, 5);
        assert_eq!(query.missed, Some(false));
        assert_eq!(query.order, vec![("deadline_time".to_string(), false)]);
        assert_eq!(
            query.deadline_time_gt.unwrap().to_rfc3339(),
            "2026-01-15T12:00:00+00:00"
        );
    }

    #[test]
    fn deadline_query_reads_the_teams_filter() {
        let query = DeadlineQuery::parse("teams=team_a&teams=team_b").unwrap();
        assert_eq!(query.teams, ["team_a", "team_b"]);
        assert!(DeadlineQuery::parse("").unwrap().teams.is_empty());
    }

    #[test]
    fn deadline_query_rejects_unknown_sorting() {
        let error = DeadlineQuery::parse("order_by=owners").unwrap_err();
        assert_eq!(error.status(), 400);
    }

    #[test]
    fn zero_filled_state_maps_keep_the_reference_vocabulary() {
        // The zero-fill lists are asserted as constants: a typo would silently hide a row from
        // the dashboard bars.
        assert_eq!(DAG_RUN_STATES, ["queued", "running", "success", "failed"]);
        assert_eq!(
            TASK_STATES,
            [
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
                "awaiting_input"
            ]
        );
    }
}
